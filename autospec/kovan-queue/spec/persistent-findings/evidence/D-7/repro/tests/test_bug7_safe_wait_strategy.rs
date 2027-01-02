//! D-7: with one producer the consumer trusts whatever the wait strategy answers, and reads the
//! slots up to it. `WaitStrategy` is a safe trait: a strategy written without `unsafe` that
//! answers one sequence too much makes a consumer read an event while the producer writes it.
//!
//! `BatchEventProcessor::run`: "SAFETY: The barrier guarantees that the sequence is available
//! for reading."
#![forbid(unsafe_code)]

use kovan_queue::disruptor::{
    AlertException, Disruptor, EventHandler, ProcessingSequenceBarrier, Sequencer, WaitStrategy,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// An event whose numbers are all equal when its publisher is done with it.
struct Wide([u64; 32]);

/// Counts the events that were not whole.
struct Whole(Arc<AtomicU64>);

impl EventHandler<Wide> for Whole {
    fn on_event(&self, event: &Wide, _sequence: u64, _end_of_batch: bool) {
        let copy = std::hint::black_box(event.0);
        if copy.iter().any(|&v| v != copy[0]) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Spins until the cursor is `short` before the sequence asked for, and answers as if it were
/// there. With `short` 0 this is what the busy-spin strategy does.
struct Spin {
    short: i64,
}

impl WaitStrategy for Spin {
    fn wait_for(
        &self,
        sequence: i64,
        _cursor: &Arc<dyn Sequencer>,
        dependent: &Arc<dyn Sequencer>,
        barrier: &ProcessingSequenceBarrier,
    ) -> Result<i64, AlertException> {
        loop {
            let alerted = barrier.is_alerted();
            let available = dependent.get_cursor();
            if available >= sequence {
                return Ok(available);
            }
            if alerted {
                return Err(AlertException);
            }
            if available + self.short >= sequence {
                return Ok(sequence);
            }
            std::hint::spin_loop();
        }
    }

    fn signal_all_when_blocking(&self) {}
}

fn torn(short: i64, events: u64) -> u64 {
    let torn = Arc::new(AtomicU64::new(0));
    let mut disruptor = Disruptor::builder(|| Wide([0; 32]))
        .buffer_size(4)
        .wait_strategy(Spin { short })
        .build();
    disruptor.handle_events_with(Whole(torn.clone()));
    let mut producer = disruptor.start();
    for v in 1..=events {
        producer.publish(|event| {
            event
                .0
                .iter_mut()
                .for_each(|x| *x = std::hint::black_box(v))
        });
    }
    drop(producer);
    torn.load(Ordering::Relaxed)
}

/// Few enough under Miri, which reports the race itself.
const EVENTS: u64 = if cfg!(miri) { 20 } else { 2_000_000 };

#[test]
fn a_strategy_in_safe_code_cannot_show_a_handler_half_an_event() {
    let torn = torn(1, EVENTS);
    println!("{torn} of {EVENTS} events were read while they were written");
    assert_eq!(torn, 0, "a handler read an event while it was written");
}

#[test]
fn control_a_strategy_that_answers_right_shows_whole_events() {
    assert_eq!(torn(0, EVENTS), 0);
}
