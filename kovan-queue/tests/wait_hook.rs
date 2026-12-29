//! Without `std`, the disruptor's waits run the function named after
//! `yield:`. This program names its own, which does the step the waiting
//! thread is waiting for: a wait that does not call it never ends.

#![cfg(all(feature = "no-std", not(feature = "std")))]

use kovan::Local;
use kovan_queue::disruptor::{
    BlockingWaitStrategy, BusySpinWaitStrategy, MultiProducerSequencer, ProcessingSequenceBarrier,
    Sequence, Sequencer, SingleProducerSequencer, WaitStrategy, YieldingWaitStrategy,
};
use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

std::thread_local! {
    static LOCAL: Local = const { Local::new() };
    /// Its destructor is the thread's exit.
    static EXIT: Exit = const { Exit };
    static WAITS: Cell<usize> = const { Cell::new(0) };
    static ON_WAIT: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
}

struct Exit;

impl Drop for Exit {
    fn drop(&mut self) {
        Local::exit();
    }
}

fn wait() {
    let _ = WAITS.try_with(|n| n.set(n.get() + 1));
    let _ = ON_WAIT.try_with(|step| {
        if let Some(step) = &*step.borrow() {
            step();
        }
    });
}

kovan::local!(
    // SAFETY: a thread-local is its thread's alone, the same at every call,
    // and has no destructor, so it is valid to the thread's last call.
    unsafe {
        let _ = EXIT.try_with(|_| ());
        LOCAL.with(|local| &raw const *local)
    },
    yield: wait
);

/// Runs `test` on a thread of its own, which must end within a minute.
fn within_a_minute(test: impl FnOnce() + Send + 'static) {
    let (done_tx, done_rx) = mpsc::channel();
    thread::spawn(move || {
        test();
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(Duration::from_secs(60))
        .expect("the test thread did not finish: a wait never ran the yield function");
}

/// Sets what this thread's next waits do, and answers its count of waits.
fn on_wait(step: impl Fn() + 'static) -> usize {
    ON_WAIT.with(|s| *s.borrow_mut() = Some(Box::new(step)));
    WAITS.with(Cell::get)
}

fn full_ring_next_waits(sequencer: &dyn Sequencer) {
    let gate = Arc::new(Sequence::new(-1));
    sequencer.add_gating_sequences(vec![Arc::clone(&gate)]);
    assert_eq!(sequencer.next(), 0);
    assert_eq!(sequencer.next(), 1);
    let before = on_wait(move || gate.set(0));
    assert_eq!(sequencer.next(), 2);
    assert_eq!(WAITS.with(Cell::get) - before, 1);
}

#[test]
fn a_full_rings_next_runs_the_yield_function() {
    within_a_minute(|| {
        let strategy = Arc::new(BusySpinWaitStrategy);
        full_ring_next_waits(&SingleProducerSequencer::new(2, strategy.clone()));
        full_ring_next_waits(&MultiProducerSequencer::new(2, strategy));
    });
}

/// Waits for event 0, which the wait itself publishes.
fn consumer_waits(strategy: Arc<dyn WaitStrategy>) {
    let sequencer: Arc<dyn Sequencer> =
        Arc::new(SingleProducerSequencer::new(2, Arc::clone(&strategy)));
    let barrier =
        ProcessingSequenceBarrier::new(strategy, Arc::clone(&sequencer), Arc::clone(&sequencer));
    let before = on_wait(move || sequencer.publish(0));
    assert_eq!(barrier.wait_for(0).ok(), Some(0));
    assert_eq!(WAITS.with(Cell::get) - before, 1);
}

#[test]
fn a_blocking_wait_runs_the_yield_function() {
    within_a_minute(|| consumer_waits(Arc::new(BlockingWaitStrategy::new())));
}

#[test]
fn a_yielding_wait_runs_the_yield_function() {
    within_a_minute(|| consumer_waits(Arc::new(YieldingWaitStrategy)));
}

/// Waits for event 0 of the many-producer sequencer while it is claimed and
/// not published: the wait itself publishes it. The claim is in the cursor,
/// so the strategy answers and the barrier has nothing to hand on.
fn consumer_waits_for_a_claimed_event(strategy: Arc<dyn WaitStrategy>) {
    let sequencer: Arc<dyn Sequencer> =
        Arc::new(MultiProducerSequencer::new(2, Arc::clone(&strategy)));
    let barrier =
        ProcessingSequenceBarrier::new(strategy, Arc::clone(&sequencer), Arc::clone(&sequencer));
    assert_eq!(sequencer.next(), 0);
    let before = on_wait(move || sequencer.publish(0));
    assert_eq!(barrier.wait_for(0).ok(), Some(-1));
    assert_eq!(WAITS.with(Cell::get) - before, 1);
    assert_eq!(barrier.wait_for(0).ok(), Some(0));
}

#[test]
fn a_blocking_wait_for_a_claimed_event_runs_the_yield_function() {
    within_a_minute(|| consumer_waits_for_a_claimed_event(Arc::new(BlockingWaitStrategy::new())));
}

#[test]
fn a_yielding_wait_for_a_claimed_event_runs_the_yield_function() {
    within_a_minute(|| consumer_waits_for_a_claimed_event(Arc::new(YieldingWaitStrategy)));
}

#[test]
fn a_claim_without_consumers_runs_the_yield_function_until_the_last_turn_is_published() {
    within_a_minute(|| {
        let sequencer = Arc::new(MultiProducerSequencer::new(
            2,
            Arc::new(BusySpinWaitStrategy),
        ));
        assert_eq!(sequencer.next(), 0);
        assert_eq!(sequencer.next(), 1);
        let publisher = Arc::clone(&sequencer);
        let before = on_wait(move || publisher.publish(0));
        assert_eq!(sequencer.next(), 2);
        assert_eq!(WAITS.with(Cell::get) - before, 1);
        // The hook holds the sequencer: drop it.
        ON_WAIT.with(|s| *s.borrow_mut() = None);
    });
}

#[test]
fn an_alert_ends_a_blocking_wait() {
    within_a_minute(|| {
        let strategy: Arc<dyn WaitStrategy> = Arc::new(BlockingWaitStrategy::new());
        let sequencer: Arc<dyn Sequencer> =
            Arc::new(SingleProducerSequencer::new(2, Arc::clone(&strategy)));
        let barrier = Arc::new(ProcessingSequenceBarrier::new(
            strategy,
            Arc::clone(&sequencer),
            sequencer,
        ));
        let alerted = Arc::clone(&barrier);
        let before = on_wait(move || alerted.alert());
        assert!(barrier.wait_for(0).is_err());
        assert_eq!(WAITS.with(Cell::get) - before, 1);
        // The hook holds the barrier: drop it.
        ON_WAIT.with(|s| *s.borrow_mut() = None);
    });
}
