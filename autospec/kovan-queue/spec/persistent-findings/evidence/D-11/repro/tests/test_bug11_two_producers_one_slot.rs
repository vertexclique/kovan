//! D-11: with the many-producer sequencer and no gating sequence in the ring, a producer can
//! claim a slot that another producer has claimed one turn before and still writes. Both hold a
//! `&mut` to the same event.
//!
//! `RingBuffer::get_unchecked_mut`: "The caller must ensure that the sequence number is valid and
//! that they have exclusive access to the slot (e.g., via the Disruptor protocol)."
//! `Producer::publish`: "SAFETY: We have claimed the sequence, so we have exclusive access to
//! this slot."

mod common;

use common::{LONG, child, is_child};
use kovan_queue::disruptor::{
    BatchEventProcessor, EventHandler, MultiProducerSequencer, ProcessingSequenceBarrier,
    RingBuffer, Sequence, Sequencer, WaitStrategy, YieldingWaitStrategy,
};
use std::ptr::{read_volatile, write_volatile};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;

/// An event whose numbers are all equal when its publisher is done with it.
struct Wide([u64; 32]);

type Parts<T> = (
    Arc<dyn WaitStrategy>,
    Arc<dyn Sequencer>,
    Arc<RingBuffer<T>>,
);

/// A ring of two slots for many producers, with nothing in its gating list.
fn ring<T>(factory: impl Fn() -> T) -> Parts<T> {
    let strategy: Arc<dyn WaitStrategy> = Arc::new(YieldingWaitStrategy);
    let sequencer: Arc<dyn Sequencer> = Arc::new(MultiProducerSequencer::new(2, strategy.clone()));
    let ring = Arc::new(RingBuffer::new(factory, 2, sequencer.clone()));
    (strategy, sequencer, ring)
}

/// One producer claims the first slot and holds it. A second one claims two sequences: the last
/// of them is the same slot, one turn later. Does it get it before the first one published?
fn slot_is_given_twice(gate: Option<Arc<Sequence>>) -> bool {
    let (_, _, ring) = ring(|| Wide([0; 32]));
    ring.add_gating_sequences(gate.iter().cloned().collect());
    let held = ring.next();
    let (tell, claimed) = mpsc::channel();
    let other = ring.clone();
    let producer = thread::spawn(move || {
        other.publish(other.next());
        let sequence = other.next();
        tell.send(sequence).unwrap();
        other.publish(sequence);
    });
    let twice = claimed.recv_timeout(LONG);
    if let Ok(sequence) = twice {
        println!("sequences {held} and {sequence} are claimed at once, in a ring of 2 slots");
    }
    // A producer that waits goes on once the first event is published and handled.
    ring.publish(held);
    if let Some(gate) = gate {
        gate.set(held);
    }
    producer.join().unwrap();
    twice.is_ok()
}

#[test]
fn a_claim_waits_while_another_producer_holds_the_slot() {
    assert!(!slot_is_given_twice(None), "one slot, two owners");
}

#[test]
fn control_with_a_gating_sequence_the_claim_waits() {
    assert!(!slot_is_given_twice(Some(Arc::new(Sequence::new(-1)))));
}

/// Few enough under Miri, which reports the race itself.
const EVENTS: u64 = if cfg!(miri) { 20 } else { 1_000_000 };

/// Two producers at once, `EVENTS` events each, `update(event, producer)` for every one of them.
/// The sum of what `update` returned. With `handler` a consumer is registered in the ring.
fn two_producers<T: Send + Sync + 'static>(
    factory: impl Fn() -> T,
    handler: Option<Arc<dyn EventHandler<T>>>,
    update: impl Fn(&mut T, u64) -> u64 + Sync,
) -> u64 {
    let (strategy, sequencer, ring) = ring(factory);
    let consumer = handler.map(|handler| {
        let barrier = Arc::new(ProcessingSequenceBarrier::new(
            strategy,
            sequencer.clone(),
            sequencer,
        ));
        let processor = BatchEventProcessor::new(ring.clone(), barrier.clone(), handler);
        ring.add_gating_sequences(vec![processor.get_sequence()]);
        (barrier, thread::spawn(move || processor.run()))
    });
    let produce = |me| {
        let mut sum = 0;
        for _ in 0..EVENTS {
            let sequence = ring.next();
            // SAFETY: claimed and not published: the reason that `Producer::publish` gives.
            sum += update(unsafe { ring.get_unchecked_mut(sequence) }, me);
            ring.publish(sequence);
        }
        sum
    };
    let sum = thread::scope(|s| {
        let other = s.spawn(|| produce(2));
        produce(1) + other.join().unwrap()
    });
    if let Some((barrier, thread)) = consumer {
        barrier.alert();
        thread.join().unwrap();
    }
    sum
}

/// Writes the event, and answers 1 if it does not hold what was written when that is done.
fn write(event: &mut Wide, me: u64) -> u64 {
    // SAFETY: all through the reference.
    unsafe {
        event.0.iter_mut().for_each(|x| write_volatile(x, me));
        u64::from(event.0.iter().any(|x| read_volatile(x) != me))
    }
}

/// Counts the events that were not whole.
#[derive(Default)]
struct Whole(AtomicU64);

impl EventHandler<Wide> for Whole {
    fn on_event(&self, event: &Wide, _sequence: u64, _end_of_batch: bool) {
        let torn = event.0.iter().any(|&v| v != event.0[0]);
        self.0.fetch_add(u64::from(torn), Ordering::Relaxed);
    }
}

#[test]
fn two_producers_do_not_write_one_event_at_once() {
    let overwritten = two_producers(|| Wide([0; 32]), None, write);
    println!(
        "{overwritten} of {} events were overwritten by the other producer before their publish",
        2 * EVENTS
    );
    assert_eq!(overwritten, 0, "two producers wrote one event at once");
}

#[test]
fn control_with_a_consumer_every_event_has_one_writer() {
    let torn = Arc::new(Whole::default());
    let overwritten = two_producers(|| Wide([0; 32]), Some(torn.clone()), write);
    assert_eq!((overwritten, torn.0.load(Ordering::Relaxed)), (0, 0));
}

/// Puts a new event in the place of the old one, which is dropped.
fn replace(event: &mut Vec<u64>, me: u64) -> u64 {
    *event = vec![me; 4];
    0
}

#[test]
fn two_producers_of_events_that_own_memory() {
    if is_child() {
        two_producers(|| vec![0; 4], None, replace);
        return;
    }
    let output = child("two_producers_of_events_that_own_memory", "");
    let said = String::from_utf8_lossy(&output.stderr);
    println!("the process ended with {}: {}", output.status, said.trim());
    assert!(
        output.status.success(),
        "the two producers ended the process"
    );
}

/// Counts the events.
#[derive(Default)]
struct Count(AtomicU64);

impl EventHandler<Vec<u64>> for Count {
    fn on_event(&self, event: &Vec<u64>, _sequence: u64, _end_of_batch: bool) {
        self.0
            .fetch_add(u64::from(event.len() == 4), Ordering::Relaxed);
    }
}

#[test]
fn control_with_a_consumer_events_that_own_memory() {
    let count = Arc::new(Count::default());
    two_producers(|| vec![0; 4], Some(count.clone()), replace);
    assert_eq!(count.0.load(Ordering::Relaxed), 2 * EVENTS);
}
