//! `ArrayQueue` and `SegQueue`.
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
//! - A short history of pushes and pops made by threads that start together is linearizable:
//!   some order of the calls that keeps real time gives every answer, a "full" and a "none"
//!   included, and leaves in the queue what is popped from it afterwards.

use ephyra::prelude::*;
use kovan_pbt_ephyra::lin::{Clock, Line, Sequential, linearizable, printed};
use kovan_pbt_ephyra::{DEADLINE, Ledger, Tracked, serial, together};
use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::seg_queue::{SegQueue, TryPopError};
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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

/// A push of the value, or a pop.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Call {
    Push(u64),
    Pop,
}

/// What a call answered: a push went in or met a full queue, a pop took a value or found none.
#[derive(Debug, PartialEq)]
enum Answer {
    Pushed,
    Full,
    Popped(Option<u64>),
}

/// A first-in first-out queue of `capacity` values at most (`None`: of any number), one call
/// at a time.
#[derive(Clone, PartialEq, Eq, Hash)]
struct Fifo {
    values: VecDeque<u64>,
    capacity: Option<usize>,
}

impl Sequential for Fifo {
    type Call = Call;
    type Answer = Answer;

    fn apply(&mut self, call: &Call) -> Answer {
        match *call {
            Call::Push(_) if Some(self.values.len()) == self.capacity => Answer::Full,
            Call::Push(value) => {
                self.values.push_back(value);
                Answer::Pushed
            }
            Call::Pop => Answer::Popped(self.values.pop_front()),
        }
    }
}

/// A few calls on each of two or three threads, on a queue that had some calls before. The
/// calls before put the ends of a `SegQueue` near the end of a segment (32 cells), and those
/// of an `ArrayQueue` anywhere in its ring. With the pops that empty the queue afterwards a
/// history stays within what the search takes (63 calls).
#[derive(Debug, Clone, Arbitrary)]
struct Short {
    /// The pushes made before the threads start.
    #[ephyra(gen = gens::int(0u64..=36))]
    ahead: u64,
    /// The pops made after those pushes, no more than them.
    #[ephyra(gen = gens::int(0u64..=36))]
    gone: u64,
    /// Per thread, its calls: `true` a push of a value of its own, `false` a pop.
    #[ephyra(gen = gens::vec(gens::vec(gens::bool()).len(1..=4)).len(2..=3))]
    threads: Vec<Vec<bool>>,
}

/// Makes the calls before, then the threads' calls with the threads started together, then
/// pops until the queue answers "none". Fails unless some order of the calls that keeps real
/// time gives every answer.
fn a_short_history_is_linearizable(
    short: Short,
    mut model: Fifo,
    call: impl Fn(&Call) -> Answer + Sync,
) {
    let before = (0..short.ahead)
        .map(Call::Push)
        .chain((0..short.gone.min(short.ahead)).map(|_| Call::Pop));
    for made in before {
        assert_eq!(
            call(&made),
            model.apply(&made),
            "before the threads: {made:?}"
        );
    }
    let pushes = short.threads.iter().flatten().filter(|push| **push).count();
    let (clock, line) = (Clock::default(), Line::new(short.threads.len()));
    let mut history: Vec<_> = together(short.threads, |thread, calls| {
        line.start();
        calls
            .into_iter()
            .enumerate()
            .map(|(at, push)| {
                let made = if push {
                    Call::Push(((thread as u64 + 1) << 8) | at as u64)
                } else {
                    Call::Pop
                };
                clock.record(made, &call)
            })
            .collect::<Vec<_>>()
    })
    .into_iter()
    .flatten()
    .collect();
    // One pop more than the queue can hold: the last one finds none.
    for _ in 0..=model.values.len() + pushes {
        let pop = clock.record(Call::Pop, &call);
        let none = pop.answer == Answer::Popped(None);
        history.push(pop);
        if none {
            break;
        }
    }
    assert!(linearizable(&model, &history), "{}", printed(&history));
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 2000)]
fn a_short_history_of_a_seg_queue_is_linearizable(short: Short) {
    let _serial = serial();
    let queue: SegQueue<u64> = SegQueue::new();
    let empty = Fifo {
        values: VecDeque::new(),
        capacity: None,
    };
    a_short_history_is_linearizable(short, empty, |call| match *call {
        Call::Push(value) => {
            queue.push(value);
            Answer::Pushed
        }
        Call::Pop => Answer::Popped(queue.pop()),
    });
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 2000)]
fn a_short_history_of_an_array_queue_is_linearizable(
    short: Short,
    #[ephyra(gen = gens::int(0u32..=2))] power: u32,
) {
    let _serial = serial();
    let capacity = 1usize << power;
    let queue: ArrayQueue<u64> = ArrayQueue::new(capacity);
    let empty = Fifo {
        values: VecDeque::new(),
        capacity: Some(capacity),
    };
    a_short_history_is_linearizable(short, empty, |call| match *call {
        Call::Push(value) => match queue.push(value) {
            Ok(()) => Answer::Pushed,
            Err(_) => Answer::Full,
        },
        Call::Pop => Answer::Popped(queue.pop()),
    });
}
