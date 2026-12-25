//! D-2: a handler that panics ends its consumer's thread. The consumer's sequence stays where it
//! was and keeps gating the ring, so once the ring is full `publish` never returns.
//!
//! `Producer::publish`: "Publishes an event to the ring buffer: claims the next slot, lets
//! `update` write it, and publishes it."

mod common;

use common::{Event, LONG, Log, cpu_time, soon, this_thread};
use kovan_queue::disruptor::{Disruptor, EventHandler, YieldingWaitStrategy};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;

const EVENTS: u64 = 100;

/// Panics at the event numbered so.
struct PanicsAt(u64);

impl EventHandler<Event> for PanicsAt {
    fn on_event(&self, event: &Event, _sequence: u64, _end_of_batch: bool) {
        assert_ne!(event.v, self.0, "the handler's own failure");
    }
}

/// Publishes [`EVENTS`] events to a ring of four slots with two handlers, of which the second
/// panics at event `at`. How many calls of `publish` returned, how did the publisher end (`None`:
/// it did not, else whether a `publish` or the drop panicked), and how many events did the first
/// handler get?
fn publish_all(at: u64) -> (u64, Option<bool>, usize) {
    let log = Log::default();
    let mut disruptor = Disruptor::builder(|| Event { v: 0 })
        .buffer_size(4)
        .wait_strategy(YieldingWaitStrategy)
        .build();
    disruptor.handle_events_with(log.clone());
    disruptor.handle_events_with(PanicsAt(at));
    let mut producer = disruptor.start();

    let returned = Arc::new(AtomicU64::new(0));
    let counted = returned.clone();
    let (tell, told) = mpsc::channel();
    let publisher = thread::spawn(move || {
        tell.send(this_thread()).unwrap();
        for v in 1..=EVENTS {
            producer.publish(|event| event.v = v);
            counted.fetch_add(1, Ordering::SeqCst);
        }
        drop(producer);
    });
    let id = told.recv().unwrap();
    let panicked = soon(|| publisher.is_finished()).then(|| publisher.join().is_err());
    if panicked.is_none() {
        // It is not asleep and not starved: it asks for the dead consumer's sequence.
        let (before, count) = (cpu_time(&id), returned.load(Ordering::SeqCst));
        thread::sleep(LONG);
        println!(
            "in the next {LONG:?} the publisher used {:?} of processor time and {} calls returned",
            cpu_time(&id) - before,
            returned.load(Ordering::SeqCst) - count
        );
    }
    (returned.load(Ordering::SeqCst), panicked, log.seen().len())
}

/// Either every call returns, or one says by a panic that a consumer is gone.
#[test]
fn publish_returns_after_a_handler_panicked() {
    let (returned, panicked, handled) = publish_all(3);
    println!("{returned} of {EVENTS} publishes returned, the other handler got {handled} events");
    assert!(
        panicked.is_some(),
        "publish did not return after a handler panicked"
    );
}

/// The ring has room for every event, so that nothing waits. No document says who is told of a
/// handler's panic; this asks whether anybody is.
#[test]
fn a_handler_panic_is_reported_by_publish_or_the_drop() {
    let log = Log::default();
    let mut disruptor = Disruptor::builder(|| Event { v: 0 })
        .buffer_size(8)
        .wait_strategy(YieldingWaitStrategy)
        .build();
    disruptor.handle_events_with(log.clone());
    disruptor.handle_events_with(PanicsAt(1));
    let mut producer = disruptor.start();
    let told = catch_unwind(AssertUnwindSafe(move || {
        (1..=3).for_each(|v| producer.publish(|event| event.v = v));
        drop(producer);
    }))
    .is_err();
    println!("the other handler got {} of 3 events", log.seen().len());
    assert!(
        told,
        "a handler panicked, and neither publish nor the drop said so"
    );
}

#[test]
fn control_publish_returns_when_no_handler_panics() {
    assert_eq!(
        publish_all(EVENTS + 1),
        (EVENTS, Some(false), EVENTS as usize)
    );
}
