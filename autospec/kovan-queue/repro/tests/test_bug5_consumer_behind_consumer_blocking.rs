//! D-5: `BlockingWaitStrategy` sleeps until the barrier's dependent sequencer moves on, but only
//! a publish and an alert wake it. If the dependent sequencer is another consumer's progress,
//! that consumer's step wakes nobody: the consumer behind it sleeps on with its event ready. If
//! the ring is full by then, no publish comes any more, and the pipeline stands still for good.
//!
//! `ProcessingSequenceBarrier`: "Coordination barrier for tracking dependencies."
//! `ProcessingSequenceBarrier::wait_for`: "Waits for the given sequence to be available."

mod common;

use common::{Event, LONG, Log, Progress, soon};
use kovan_queue::disruptor::{
    BatchEventProcessor, BlockingWaitStrategy, EventHandler, ProcessingSequenceBarrier, RingBuffer,
    Sequencer, SingleProducerSequencer, WaitStrategy, YieldingWaitStrategy,
};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Takes `work` for an event, then logs it.
struct Works {
    work: Duration,
    log: Log,
}

impl EventHandler<Event> for Works {
    fn on_event(&self, event: &Event, sequence: u64, end_of_batch: bool) {
        if !self.work.is_zero() {
            thread::sleep(self.work);
        }
        self.log.on_event(event, sequence, end_of_batch);
    }
}

/// Two consumers of one ring, the second behind the first.
struct Pipeline {
    ring: Arc<RingBuffer<Event>>,
    /// How far the first consumer got.
    front: Arc<Progress>,
    /// What the second consumer handled.
    log: Log,
    barriers: [Arc<ProcessingSequenceBarrier>; 2],
    threads: [JoinHandle<()>; 2],
}

impl Pipeline {
    /// A ring of `size` slots; the first consumer's handler takes `work` for an event.
    fn start(strategy: &Arc<dyn WaitStrategy>, size: usize, work: Duration) -> Self {
        let sequencer: Arc<dyn Sequencer> =
            Arc::new(SingleProducerSequencer::new(size, strategy.clone()));
        let ring = Arc::new(RingBuffer::new(|| Event { v: 0 }, size, sequencer.clone()));
        let consumer = |dependent: Arc<dyn Sequencer>, work| {
            let barrier = Arc::new(ProcessingSequenceBarrier::new(
                strategy.clone(),
                dependent,
                sequencer.clone(),
            ));
            let log = Log::default();
            let handler = Works {
                work,
                log: log.clone(),
            };
            let consumer =
                BatchEventProcessor::new(ring.clone(), barrier.clone(), Arc::new(handler));
            (barrier, log, consumer)
        };
        let (front_barrier, _, first) = consumer(sequencer.clone(), work);
        let front = Arc::new(Progress(first.get_sequence()));
        let (behind_barrier, log, second) = consumer(front.clone(), Duration::ZERO);
        ring.add_gating_sequences(vec![second.get_sequence()]);
        Self {
            ring,
            front,
            log,
            barriers: [front_barrier, behind_barrier],
            threads: [
                thread::spawn(move || first.run()),
                thread::spawn(move || second.run()),
            ],
        }
    }

    fn end(self) {
        self.barriers.iter().for_each(|b| b.alert());
        self.threads.into_iter().for_each(|t| t.join().unwrap());
    }
}

/// An event that is ready is handled within microseconds.
const PATIENCE: Duration = Duration::from_millis(300);

/// Publishes each event when both consumers are done with the one before. How many of `events`
/// did the second consumer leave unhandled for [`PATIENCE`] after the first was done with them,
/// and handle as soon as anybody signalled?
fn slept_over(strategy: Arc<dyn WaitStrategy>, work: Duration, events: usize) -> usize {
    let p = Pipeline::start(&strategy, 8, work);
    let mut slept = 0;
    for n in 1..=events {
        thread::sleep(Duration::from_millis(5)); // both wait for the event
        let sequence = p.ring.next();
        p.ring.publish(sequence);
        assert!(
            soon(|| p.front.get_cursor() == sequence),
            "the consumer in front stopped"
        );
        let done = Instant::now();
        while p.log.seen().len() < n && done.elapsed() < PATIENCE {
            thread::sleep(Duration::from_micros(100));
        }
        if p.log.seen().len() < n {
            slept += 1;
            strategy.signal_all_when_blocking();
            assert!(
                soon(|| p.log.seen().len() == n),
                "a signal did not wake it either"
            );
        }
    }
    p.end();
    slept
}

/// Publishes `events` as fast as a ring of four slots takes them. How many were handled when
/// the pipeline stood still for [`LONG`], or in the end?
fn handled_of(strategy: Arc<dyn WaitStrategy>, events: usize) -> usize {
    let p = Pipeline::start(&strategy, 4, Duration::from_millis(1));
    let ring = p.ring.clone();
    let publisher = thread::spawn(move || (0..events).for_each(|_| ring.publish(ring.next())));
    let stands_still = || {
        let before = p.log.seen().len();
        before < events && !soon(|| p.log.seen().len() > before)
    };
    while p.log.seen().len() < events && !stands_still() {}
    let handled = p.log.seen().len();
    if handled < events {
        println!(
            "handled {handled} of {events} events, then none in {LONG:?}; done by the consumer in front: {}",
            p.front.get_cursor() + 1
        );
        // The events are there: signals by hand are all it takes to finish.
        while !publisher.is_finished() || p.log.seen().len() < events {
            strategy.signal_all_when_blocking();
            thread::sleep(Duration::from_micros(100));
        }
    }
    publisher.join().unwrap();
    p.end();
    handled
}

#[test]
fn a_consumer_behind_a_working_one_handles_each_event_blocking() {
    let strategy = Arc::new(BlockingWaitStrategy::new());
    let slept = slept_over(strategy, Duration::from_millis(1), 10);
    println!("slept over {slept} of 10 events behind a handler that takes 1 ms");
    assert_eq!(slept, 0, "it slept though its event was ready");
}

#[test]
fn a_consumer_behind_a_quick_one_handles_each_event_blocking() {
    let slept = slept_over(Arc::new(BlockingWaitStrategy::new()), Duration::ZERO, 50);
    println!("slept over {slept} of 50 events behind a handler that returns at once");
    assert_eq!(slept, 0, "it slept though its event was ready");
}

#[test]
fn a_pipeline_with_a_full_ring_goes_on_blocking() {
    let handled = handled_of(Arc::new(BlockingWaitStrategy::new()), 100);
    assert_eq!(handled, 100, "the pipeline stood still with its ring full");
}

#[test]
fn control_a_consumer_behind_another_one_handles_each_event_yielding() {
    for work in [Duration::from_millis(1), Duration::ZERO] {
        assert_eq!(slept_over(Arc::new(YieldingWaitStrategy), work, 10), 0);
    }
}

#[test]
fn control_a_pipeline_with_a_full_ring_goes_on_yielding() {
    assert_eq!(handled_of(Arc::new(YieldingWaitStrategy), 100), 100);
}
