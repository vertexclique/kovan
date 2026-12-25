//! A handler that panics stops the pipeline. Its consumer reads nothing
//! more, so a `publish` that finds the ring full panics: it waited for that
//! consumer for good. And the drop of a producer made by `Disruptor::start`
//! passes the handler's panic on: it said nothing.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_queue::disruptor::{Disruptor, EventHandler};
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

const DEADLINE: Duration = Duration::from_secs(60);

/// What a publish into a full ring says once a handler has panicked.
const STOPPED: &str = "an event handler of this disruptor panicked and its ring buffer is full";

struct Event {
    value: u64,
}

/// Counts the events it gets.
struct Seen(Arc<AtomicU64>);

impl EventHandler<Event> for Seen {
    fn on_event(&self, _event: &Event, _sequence: u64, _end_of_batch: bool) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Panics at the event of one value.
struct PanicsAt(u64);

impl EventHandler<Event> for PanicsAt {
    fn on_event(&self, event: &Event, _sequence: u64, _end_of_batch: bool) {
        if event.value == self.0 {
            panic!("the handler failed at {}", self.0);
        }
    }
}

/// A ring of `size` slots with a handler that counts and one that panics at
/// the event of value `at`.
fn disruptor(multi: bool, size: usize, seen: &Arc<AtomicU64>, at: u64) -> Disruptor<Event> {
    let builder = Disruptor::builder(|| Event { value: 0 }).buffer_size(size);
    let builder = if multi {
        builder.multi_producer()
    } else {
        builder.single_producer()
    };
    let mut disruptor = builder.build();
    disruptor.handle_events_with(Seen(Arc::clone(seen)));
    disruptor.handle_events_with(PanicsAt(at));
    disruptor
}

/// A panic's message.
fn message(panic: Box<dyn Any + Send>) -> String {
    match panic.downcast::<String>() {
        Ok(text) => *text,
        Err(panic) => panic
            .downcast_ref::<&str>()
            .map(|text| text.to_string())
            .unwrap_or_default(),
    }
}

/// Runs `scenario` on a thread of its own. `None`: it did not come back
/// within `DEADLINE`, which is what a wait without an end looks like.
fn within_the_deadline<R: Send + 'static>(
    scenario: impl FnOnce() -> R + Send + 'static,
) -> Option<R> {
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = done_tx.send(scenario());
    });
    done_rx.recv_timeout(DEADLINE).ok()
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn a_publish_into_a_full_ring_panics_once_a_handler_has_panicked() {
    for multi in [false, true] {
        let answer = within_the_deadline(move || {
            let seen = Arc::new(AtomicU64::new(0));
            let mut consumers: Vec<JoinHandle<()>> = Vec::new();
            let mut producer =
                disruptor(multi, 4, &seen, 3).start_with(|run| consumers.push(thread::spawn(run)));
            let mut published = 0u64;
            let stopped = panic::catch_unwind(AssertUnwindSafe(|| {
                for value in 0..100 {
                    producer.publish(|e| e.value = value);
                    published += 1;
                }
            }));
            // Alerts the consumers; a producer of `start_with` joins none.
            drop(producer);
            let ends: Vec<Result<(), String>> = consumers
                .into_iter()
                .map(|consumer| consumer.join().map_err(message))
                .collect();
            (
                stopped.map_err(message),
                published,
                seen.load(Ordering::SeqCst),
                ends,
            )
        });
        let (stopped, published, seen, ends) =
            answer.expect("publish waited for a handler that had panicked");
        assert_eq!(stopped, Err(STOPPED.to_string()), "multi producer {multi}");
        // The handler that panicked had handed back at most the events before
        // the one it failed at, so at most 3 + 4 were published, and the event
        // it failed at was.
        assert!((4..=7).contains(&published), "published {published}");
        // The other handler got every one of them before it stopped.
        assert_eq!(seen, published, "multi producer {multi}");
        assert_eq!(
            ends,
            [Ok(()), Err("the handler failed at 3".to_string())],
            "multi producer {multi}: how the two consumers ended"
        );
    }
}

#[test]
#[cfg_attr(miri, ignore)] // threads and spin waits
fn a_handler_that_panics_stops_no_publish_while_the_ring_has_room() {
    let answer = within_the_deadline(|| {
        let seen = Arc::new(AtomicU64::new(0));
        let mut consumers: Vec<JoinHandle<()>> = Vec::new();
        let mut producer =
            disruptor(false, 8, &seen, 1).start_with(|run| consumers.push(thread::spawn(run)));
        for value in 0..3 {
            producer.publish(|e| e.value = value);
        }
        // With `start_with` the drop passes nothing on: the panic left the
        // closure the program spawned.
        drop(producer);
        let panicked = consumers
            .into_iter()
            .filter_map(|consumer| consumer.join().err())
            .map(message)
            .collect::<Vec<_>>();
        (seen.load(Ordering::SeqCst), panicked)
    });
    assert_eq!(
        answer,
        Some((3, vec!["the handler failed at 1".to_string()]))
    );
}

/// `Disruptor::start`, which only the build with `std` has: its producer
/// joins the consumers, and has their panics to pass on.
#[cfg(any(feature = "std", not(feature = "no-std")))]
mod started {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore)] // threads and spin waits
    fn the_drop_of_a_producer_passes_a_handlers_panic_on() {
        let answer = within_the_deadline(|| {
            let seen = Arc::new(AtomicU64::new(0));
            let mut producer = disruptor(false, 8, &seen, 1).start();
            for value in 0..3 {
                producer.publish(|e| e.value = value);
            }
            let dropped = panic::catch_unwind(AssertUnwindSafe(|| drop(producer)));
            (dropped.map_err(message), seen.load(Ordering::SeqCst))
        });
        // The other handler is joined first, with every event handed to it.
        assert_eq!(
            answer,
            Some((Err("the handler failed at 1".to_string()), 3))
        );
    }

    #[test]
    #[cfg_attr(miri, ignore)] // threads and spin waits
    fn the_drop_of_a_producer_says_nothing_when_no_handler_panicked() {
        let answer = within_the_deadline(|| {
            let seen = Arc::new(AtomicU64::new(0));
            // No event of this value is published.
            let mut producer = disruptor(false, 8, &seen, u64::MAX).start();
            for value in 0..3 {
                producer.publish(|e| e.value = value);
            }
            let dropped = panic::catch_unwind(AssertUnwindSafe(|| drop(producer)));
            (dropped.map_err(message), seen.load(Ordering::SeqCst))
        });
        assert_eq!(answer, Some((Ok(()), 3)));
    }

    /// A producer dropped by the unwinding of its own `publish` joins its
    /// consumers and lets that panic go on: a second panic from the drop
    /// would end the program, and with it this test.
    #[test]
    #[cfg_attr(miri, ignore)] // threads and spin waits
    fn a_producer_dropped_while_its_thread_unwinds_does_not_panic_again() {
        for multi in [false, true] {
            let answer = within_the_deadline(move || {
                let seen = Arc::new(AtomicU64::new(0));
                let mut producer = disruptor(multi, 4, &seen, 3).start();
                let publisher = thread::spawn(move || {
                    for value in 0..100 {
                        producer.publish(|e| e.value = value);
                    }
                });
                publisher.join().map_err(message)
            });
            assert_eq!(
                answer,
                Some(Err(STOPPED.to_string())),
                "multi producer {multi}"
            );
        }
    }
}
