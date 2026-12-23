//! `ArrayQueue`, `SegQueue` and the disruptor.
//!
//! What is checked, and where kovan-queue says so:
//!
//! - `ArrayQueue::new`: "The capacity will be rounded up to the next power of two". It is a
//!   first-in first-out queue of that many values: a push into a full queue hands its value
//!   back, a pop from an empty one answers `None`, `is_empty` and `is_full` say which it is.
//! - `SegQueue` is "an unbounded, lock-free, linearizable FIFO queue"; `len` and `is_empty`
//!   are exact "with no operation in progress"; `try_pop` answers `Empty` for an empty queue
//!   (`Busy` needs a push in progress).
//! - Both own the values in them: one still inside when the queue drops is dropped once.
//! - On several threads every value pushed comes out exactly once, and "one producer's values
//!   always come out in the order it pushed them" (`SegQueue`).
//! - Disruptor: every handler is handed every event published, in order, under consecutive
//!   sequence numbers, before the producer's drop returns, with every wait strategy and any
//!   ring size (`tests/disruptor_shutdown.rs` states it for a fixed run).

use ephyra::prelude::*;
use kovan_pbt_ephyra::{DEADLINE, Ledger, Tracked, serial, together};
use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::disruptor::{
    BlockingWaitStrategy, BusySpinWaitStrategy, Disruptor, EventHandler, YieldingWaitStrategy,
};
use kovan_queue::seg_queue::{SegQueue, TryPopError};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

fn value(tracked: &Tracked) -> (u64, u64) {
    (tracked.id(), tracked.tag())
}

#[derive(Debug, Clone, Arbitrary)]
enum Turn {
    Push,
    Pop,
    /// A pop that answers why it found nothing (`SegQueue::try_pop`).
    TryPop,
    PushMany(#[ephyra(gen = gens::int(1usize..=80))] usize),
    PopMany(#[ephyra(gen = gens::int(1usize..=80))] usize),
}

impl Turn {
    /// The single pushes or pops the turn stands for.
    fn steps(&self) -> (bool, usize) {
        match *self {
            Turn::Push => (true, 1),
            Turn::Pop | Turn::TryPop => (false, 1),
            Turn::PushMany(count) => (true, count),
            Turn::PopMany(count) => (false, count),
        }
    }
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn an_array_queue_is_a_bounded_fifo_of_the_next_power_of_two(
    #[ephyra(gen = gens::int(0usize..=33))] asked: usize,
    #[ephyra(gen = gens::vec(any::<Turn>()).len(0..=64))] turns: Vec<Turn>,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let queue = ArrayQueue::new(asked);
    let capacity = asked.max(1).next_power_of_two();
    assert_eq!(queue.capacity(), capacity, "the capacity of new({asked})");
    let mut model: VecDeque<(u64, u64)> = VecDeque::new();
    let mut tags = 0u64;

    for (at, turn) in turns.iter().enumerate() {
        let (push, count) = turn.steps();
        for _ in 0..count {
            if push {
                tags += 1;
                let new = ledger.make(tags);
                let pushed = value(&new);
                match queue.push(new) {
                    Ok(()) => {
                        assert!(
                            model.len() < capacity,
                            "step {at}: a push into a full queue"
                        );
                        model.push_back(pushed);
                    }
                    Err(back) => {
                        assert_eq!(model.len(), capacity, "step {at}: a refused push");
                        assert_eq!(value(&back), pushed, "step {at}: another value came back");
                    }
                }
            } else {
                let popped = queue.pop();
                assert_eq!(
                    popped.as_ref().map(value),
                    model.pop_front(),
                    "step {at}: {turn:?}"
                );
            }
            assert_eq!(queue.is_empty(), model.is_empty(), "step {at}: is_empty");
            assert_eq!(
                queue.is_full(),
                model.len() == capacity,
                "step {at}: is_full"
            );
        }
    }

    // What is still inside is dropped with the queue.
    drop(queue);
    ledger.settle(0, "after the queue dropped");
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn a_seg_queue_is_an_unbounded_fifo(
    #[ephyra(gen = gens::vec(any::<Turn>()).len(0..=64))] turns: Vec<Turn>,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let queue = SegQueue::new();
    let mut model: VecDeque<(u64, u64)> = VecDeque::new();
    let mut tags = 0u64;

    for (at, turn) in turns.iter().enumerate() {
        let (push, count) = turn.steps();
        for _ in 0..count {
            if push {
                tags += 1;
                let new = ledger.make(tags);
                model.push_back(value(&new));
                queue.push(new);
            } else if matches!(turn, Turn::TryPop) {
                let popped = queue.try_pop();
                assert_eq!(
                    popped.as_ref().map(value).map_err(|why| *why),
                    model.pop_front().ok_or(TryPopError::Empty),
                    "step {at}: {turn:?}"
                );
            } else {
                let popped = queue.pop();
                assert_eq!(
                    popped.as_ref().map(value),
                    model.pop_front(),
                    "step {at}: {turn:?}"
                );
            }
            assert_eq!(queue.len(), model.len(), "step {at}: len");
            assert_eq!(queue.is_empty(), model.is_empty(), "step {at}: is_empty");
        }
    }

    drop(queue);
    ledger.settle(0, "after the queue dropped");
}

#[derive(Debug, Clone, Arbitrary)]
struct Traffic {
    #[ephyra(gen = gens::int(1usize..=3))]
    producers: usize,
    #[ephyra(gen = gens::int(1usize..=3))]
    consumers: usize,
    #[ephyra(gen = gens::int(0u64..=300))]
    each: u64,
}

/// Producers push `each` values apiece, tagged with the producer and the value's number,
/// while consumers pop until all of them came out. Fails unless every value came out once
/// and each consumer got every producer's values in the order they were pushed.
fn every_value_pushed_comes_out_once_in_its_producers_order<Q: Sync>(
    traffic: &Traffic,
    ledger: &Arc<Ledger>,
    queue: &Q,
    push: impl Fn(&Q, Tracked) + Sync,
    pop: impl Fn(&Q) -> Option<Tracked> + Sync,
) {
    let total = traffic.producers * traffic.each as usize;
    let taken = AtomicUsize::new(0);
    let roles: Vec<Option<u64>> = (0..traffic.producers as u64)
        .map(Some)
        .chain((0..traffic.consumers).map(|_| None))
        .collect();

    let popped = together(roles, |_, producer| {
        let mut got = Vec::new();
        match producer {
            Some(producer) => {
                for number in 0..traffic.each {
                    push(queue, ledger.make((producer << 32) | number));
                }
            }
            None => {
                let deadline = Instant::now() + DEADLINE;
                while taken.load(Ordering::SeqCst) < total {
                    match pop(queue) {
                        Some(value) => {
                            taken.fetch_add(1, Ordering::SeqCst);
                            got.push(value.tag());
                        }
                        None => {
                            assert!(
                                Instant::now() < deadline,
                                "{} of {total} values pushed never came out",
                                total - taken.load(Ordering::SeqCst)
                            );
                            thread::yield_now();
                        }
                    }
                }
            }
        }
        got
    });

    for (consumer, got) in popped.iter().enumerate() {
        let mut next = vec![0u64; traffic.producers];
        for tag in got {
            let (producer, number) = ((tag >> 32) as usize, tag & 0xffff_ffff);
            assert!(
                number >= next[producer],
                "consumer {consumer} got value {number} of producer {producer} after value {}",
                next[producer]
            );
            next[producer] = number + 1;
        }
    }
    let mut all: Vec<u64> = popped.into_iter().flatten().collect();
    all.sort_unstable();
    let pushed: Vec<u64> = (0..traffic.producers as u64)
        .flat_map(|producer| (0..traffic.each).map(move |number| (producer << 32) | number))
        .collect();
    assert_eq!(
        all, pushed,
        "the values that came out are not the values pushed"
    );
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn every_value_pushed_to_a_seg_queue_comes_out_once_in_its_producers_order(traffic: Traffic) {
    let _serial = serial();
    let ledger = Ledger::new();
    let queue: SegQueue<Tracked> = SegQueue::new();
    every_value_pushed_comes_out_once_in_its_producers_order(
        &traffic,
        &ledger,
        &queue,
        |queue, value| queue.push(value),
        |queue| queue.pop(),
    );
    assert!(queue.is_empty(), "a drained queue is not empty");
    drop(queue);
    ledger.settle(0, "after the queue dropped");
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn every_value_pushed_to_an_array_queue_comes_out_once_in_its_producers_order(
    traffic: Traffic,
    #[ephyra(gen = gens::int(1usize..=8))] capacity: usize,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let queue: ArrayQueue<Tracked> = ArrayQueue::new(capacity);
    every_value_pushed_comes_out_once_in_its_producers_order(
        &traffic,
        &ledger,
        &queue,
        |queue, value| {
            // A full queue hands the value back: the producer offers it again, until the
            // consumers took one or left for good.
            let mut offered = value;
            let mut deadline = None;
            while let Err(back) = queue.push(offered) {
                let deadline = *deadline.get_or_insert_with(|| Instant::now() + DEADLINE);
                assert!(
                    Instant::now() < deadline,
                    "a full queue of {capacity} never took the value offered to it"
                );
                offered = back;
                thread::yield_now();
            }
        },
        |queue| queue.pop(),
    );
    assert!(queue.is_empty(), "a drained queue is not empty");
    drop(queue);
    ledger.settle(0, "after the queue dropped");
}

struct Event {
    data: u64,
}

/// A handler that writes down what it is handed.
struct Recorder(Arc<Mutex<Vec<(u64, u64)>>>);

impl EventHandler<Event> for Recorder {
    fn on_event(&self, event: &Event, sequence: u64, _end_of_batch: bool) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((sequence, event.data));
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum Wait {
    BusySpin,
    Yielding,
    Blocking,
}

#[derive(Debug, Clone, Arbitrary)]
struct Pipeline {
    #[ephyra(gen = gens::int(1usize..=40))]
    ring: usize,
    multi_producer: bool,
    wait: Wait,
    #[ephyra(gen = gens::int(1usize..=3))]
    handlers: usize,
    #[ephyra(gen = gens::vec(gens::int(0u64..=u64::MAX)).len(0..=200))]
    events: Vec<u64>,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 200)]
fn every_handler_of_a_disruptor_is_handed_every_event_in_order(pipeline: Pipeline) {
    let _serial = serial();
    let builder = Disruptor::<Event>::builder(|| Event { data: 0 }).buffer_size(pipeline.ring);
    let builder = match pipeline.wait {
        Wait::BusySpin => builder.wait_strategy(BusySpinWaitStrategy),
        Wait::Yielding => builder.wait_strategy(YieldingWaitStrategy),
        Wait::Blocking => builder.wait_strategy(BlockingWaitStrategy::new()),
    };
    let builder = if pipeline.multi_producer {
        builder.multi_producer()
    } else {
        builder.single_producer()
    };
    let mut disruptor = builder.build();
    let handed: Vec<_> = (0..pipeline.handlers)
        .map(|_| Arc::new(Mutex::new(Vec::new())))
        .collect();
    for record in &handed {
        disruptor.handle_events_with(Recorder(Arc::clone(record)));
    }

    let mut producer = disruptor.start();
    for data in &pipeline.events {
        producer.publish(|event| event.data = *data);
    }
    // The drop alerts the consumers and joins them: all they were owed is handed by then.
    drop(producer);

    let published: Vec<(u64, u64)> = (0u64..).zip(pipeline.events.iter().copied()).collect();
    for (handler, record) in handed.iter().enumerate() {
        let record = record
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(
            *record, published,
            "handler {handler} of {}",
            pipeline.handlers
        );
    }
}
