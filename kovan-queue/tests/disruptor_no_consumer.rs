//! A ring of the many-producer sequencer that no consumer gates: a claim
//! waits for the publish of its slot's turn before.
//!
//! The gate asks how far the consumers are, and with none every claim
//! passed: two producers a turn of the ring apart were handed one slot, and
//! both wrote it.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_queue::disruptor::{BusySpinWaitStrategy, MultiProducerSequencer, Sequencer};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const DEADLINE: Duration = Duration::from_secs(60);
/// How long the test looks for what must not happen.
const WINDOW: Duration = Duration::from_millis(100);

fn within(time: Duration, done: impl Fn() -> bool) -> bool {
    let end = Instant::now() + time;
    while !done() {
        if Instant::now() > end {
            return false;
        }
        thread::yield_now();
    }
    true
}

#[test]
#[cfg_attr(miri, ignore)] // threads and a yielding wait
fn a_claim_without_consumers_waits_for_its_slots_last_turn() {
    const SLOTS: i64 = 2;
    let sequencer = Arc::new(MultiProducerSequencer::new(
        SLOTS as usize,
        Arc::new(BusySpinWaitStrategy),
    ));
    let (first_turn, second_turn) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );

    // The first turn of the ring waits for nothing. Sequence 0 stays
    // claimed: its producer is still writing.
    let other = thread::spawn({
        let (sequencer, first_turn, second_turn) =
            (sequencer.clone(), first_turn.clone(), second_turn.clone());
        move || {
            assert_eq!(sequencer.next(), 0);
            assert_eq!(sequencer.next(), 1);
            sequencer.publish(1);
            first_turn.store(true, Ordering::SeqCst);
            // The slot of sequence 0 again.
            assert_eq!(sequencer.next(), SLOTS);
            second_turn.store(true, Ordering::SeqCst);
            sequencer.publish(SLOTS);
        }
    });
    assert!(
        within(DEADLINE, || first_turn.load(Ordering::SeqCst)),
        "a claim in the ring's first turn waited"
    );
    let early = within(WINDOW, || second_turn.load(Ordering::SeqCst));
    sequencer.publish(0);
    assert!(within(DEADLINE, || other.is_finished()));
    other.join().unwrap();
    assert!(
        !early,
        "a slot was claimed again while its last turn was still written"
    );
    // The turn after: both slots are published, so neither claim waits.
    assert_eq!(sequencer.next(), SLOTS + 1);
}
