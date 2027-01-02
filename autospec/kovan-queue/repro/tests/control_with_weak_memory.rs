//! No defect here: the operations that the models found right, small enough for Miri, which adds
//! what the models leave out. In them every load sees the last store; Miri also lets a load see an
//! older one wherever the code's orderings allow it. Every data race, and every use of a value
//! that is not there or freed, is an error. One seed is one schedule, so this is a sample:
//!
//! MIRIFLAGS="-Zmiri-ignore-leaks -Zmiri-preemption-rate=0.1 -Zmiri-many-seeds=0..100" \
//!   cargo +nightly miri test --test control_with_weak_memory
//!
//! `../miri.sh` does that, and shows that this file finds a weaker ordering.

mod common;

use common::Progress;
use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::disruptor::{
    BatchEventProcessor, BlockingWaitStrategy, BusySpinWaitStrategy, Disruptor, EventHandler,
    MultiProducerSequencer, ProcessingSequenceBarrier, RingBuffer, Sequencer,
    SingleProducerSequencer, WaitStrategy, YieldingWaitStrategy,
};
use kovan_queue::seg_queue::SegQueue;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

/// A value that owns memory: who pushed it, and its number there.
type Value = Box<(usize, usize)>;

const PUSHERS: usize = 2;
const EACH: usize = 3;

/// Two threads push `EACH` values each, two pop until all are there. Every value arrives once, and
/// a thread that pops sees those of one pusher in their order.
fn every_value_once_in_order(push: impl Fn(Value) + Sync, pop: impl Fn() -> Option<Value> + Sync) {
    let left = AtomicUsize::new(PUSHERS * EACH);
    let got: Vec<Vec<(usize, usize)>> = thread::scope(|s| {
        let (push, pop, left) = (&push, &pop, &left);
        for p in 0..PUSHERS {
            s.spawn(move || (0..EACH).for_each(|n| push(Box::new((p, n)))));
        }
        let popper = |_| {
            s.spawn(|| {
                let mut got = Vec::new();
                while left.load(Relaxed) > 0 {
                    let Some(value) = pop() else {
                        thread::yield_now();
                        continue;
                    };
                    left.fetch_sub(1, Relaxed);
                    got.push(*value);
                }
                got
            })
        };
        let poppers: Vec<_> = (0..2).map(popper).collect();
        poppers.into_iter().map(|t| t.join().unwrap()).collect()
    });
    for values in &got {
        for p in 0..PUSHERS {
            assert!(values.iter().filter(|v| v.0 == p).is_sorted(), "{got:?}");
        }
    }
    let mut all = got.concat();
    all.sort_unstable();
    let pushed = (0..PUSHERS).flat_map(|p| (0..EACH).map(move |n| (p, n)));
    assert!(all.iter().copied().eq(pushed), "{got:?}");
}

#[test]
fn array_queue_every_value_once_in_order() {
    for capacity in [1, 2, 4] {
        let q = ArrayQueue::new(capacity);
        let push = |mut value| {
            while let Err(back) = q.push(value) {
                value = back;
                thread::yield_now();
            }
        };
        every_value_once_in_order(push, || q.pop());
    }
}

/// `f` on a queue whose first segment (32 cells) is used up but for four.
fn at_the_end_of_a_segment<T>(f: impl FnOnce(&SegQueue<T>), fill: impl Fn() -> T) {
    let q = SegQueue::new();
    for _ in 0..28 {
        q.push(fill());
        assert!(q.pop().is_some());
    }
    f(&q);
}

#[test]
fn seg_queue_every_value_once_in_order() {
    let value = || Box::new((9, 9));
    at_the_end_of_a_segment(
        |q| every_value_once_in_order(|v| q.push(v), || q.pop()),
        value,
    );
    at_the_end_of_a_segment(
        |q| every_value_once_in_order(|v| q.push(v), || q.try_pop().ok()),
        value,
    );
}

/// Two queues and two threads: each changes one queue and then asks the other. Whoever came second
/// has to see what the other had done before, so not both may miss it.
fn not_both_miss<Q: Sync>(new: impl Fn() -> Q, change: fn(&Q), missed: fn(&Q) -> bool) {
    let (a, b, both) = (new(), new(), Barrier::new(2));
    let turn = |mine: &Q, other: &Q| {
        // A thread's first pin has a fence, which would do for the order that is asked about.
        drop(kovan::pin());
        both.wait();
        change(mine);
        missed(other)
    };
    let (first, second) = thread::scope(|s| {
        let first = s.spawn(|| turn(&a, &b));
        let second = turn(&b, &a);
        (first.join().unwrap(), second)
    });
    assert!(!(first && second), "both missed what the other had done");
}

#[test]
fn array_queue_an_answer_is_not_older_than_the_question() {
    let empty = || ArrayQueue::new(2);
    let full = || {
        let q = ArrayQueue::new(2);
        (0..2).for_each(|v| q.push(v).unwrap());
        q
    };
    let push = |q: &ArrayQueue<i32>| q.push(7).unwrap();
    let pop = |q: &ArrayQueue<i32>| assert!(q.pop().is_some());
    not_both_miss(empty, push, |q| q.pop().is_none());
    not_both_miss(empty, push, ArrayQueue::is_empty);
    not_both_miss(full, pop, |q| q.push(8).is_err());
    not_both_miss(full, pop, ArrayQueue::is_full);
}

#[test]
fn seg_queue_an_answer_is_not_older_than_the_question() {
    let push = |q: &SegQueue<i32>| q.push(7);
    not_both_miss(SegQueue::new, push, |q| q.pop().is_none());
    not_both_miss(SegQueue::new, push, SegQueue::is_empty);
    not_both_miss(SegQueue::new, push, |q| q.len() == 0);
}

/// An event that owns memory: three times the number its producer gave it.
type Event = Vec<usize>;

/// Keeps the numbers it was given, and looks that each event is whole.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<usize>>>);

impl EventHandler<Event> for Log {
    fn on_event(&self, event: &Event, _sequence: u64, _end_of_batch: bool) {
        assert!(event.len() == 3 && event.iter().all(|v| *v == event[0]));
        self.0.lock().unwrap().push(event[0]);
    }
}

impl Log {
    fn seen(&self) -> Vec<usize> {
        self.0.lock().unwrap().clone()
    }
}

fn facade(strategy: impl WaitStrategy + 'static) {
    let logs = [Log::default(), Log::default()];
    let mut d = Disruptor::builder(Event::new)
        .buffer_size(2)
        .wait_strategy(strategy)
        .build();
    for log in &logs {
        d.handle_events_with(log.clone());
    }
    let mut producer = d.start();
    (1..=5).for_each(|n| producer.publish(|event| *event = vec![n; 3]));
    drop(producer);
    for log in logs {
        assert_eq!(log.seen(), [1, 2, 3, 4, 5]);
    }
}

#[test]
fn disruptor_every_event_once_in_order() {
    facade(BusySpinWaitStrategy);
    facade(YieldingWaitStrategy);
    facade(BlockingWaitStrategy::new());
}

/// `producers` threads publish three events each through a raw ring of two slots with two
/// consumers, side by side or (`chain`) one behind the other. What each consumer got.
fn raw(producers: usize, chain: bool, strategy: Arc<dyn WaitStrategy>) -> [Vec<usize>; 2] {
    let sequencer: Arc<dyn Sequencer> = if producers > 1 {
        Arc::new(MultiProducerSequencer::new(2, strategy.clone()))
    } else {
        Arc::new(SingleProducerSequencer::new(2, strategy.clone()))
    };
    let ring = Arc::new(RingBuffer::new(Event::new, 2, sequencer.clone()));
    let consumer = |dependent: Arc<dyn Sequencer>| {
        let barrier =
            ProcessingSequenceBarrier::new(strategy.clone(), dependent, sequencer.clone());
        let (barrier, log) = (Arc::new(barrier), Log::default());
        let run = BatchEventProcessor::new(ring.clone(), barrier.clone(), Arc::new(log.clone()));
        (barrier, log, run)
    };
    let front = consumer(sequencer.clone());
    let progress = Arc::new(Progress(front.2.get_sequence()));
    let behind = consumer(if chain { progress } else { sequencer.clone() });
    // In a chain the last consumer gates alone, as nobody else is behind the one in front.
    let mut gating = vec![behind.2.get_sequence()];
    if !chain {
        gating.push(front.2.get_sequence());
    }
    ring.add_gating_sequences(gating);
    let consumers = [front, behind].map(|(barrier, log, run)| {
        let thread = thread::spawn(move || run.run());
        (barrier, log, thread)
    });
    thread::scope(|s| {
        for p in 1..=producers {
            let ring = &ring;
            s.spawn(move || {
                for n in 1..=3 {
                    let sequence = ring.next();
                    // SAFETY: claimed by this thread, and not published yet; consumers gate.
                    unsafe { *ring.get_unchecked_mut(sequence) = vec![p * 10 + n; 3] };
                    ring.publish(sequence);
                }
            });
        }
    });
    // Front to back, each once it has handled everything.
    consumers.map(|(barrier, log, thread)| {
        barrier.alert();
        thread.join().unwrap();
        log.seen()
    })
}

#[test]
fn raw_ring_every_event_once_in_order() {
    let yielding = || Arc::new(YieldingWaitStrategy);
    for [one, other] in [
        raw(2, false, yielding()),
        raw(2, false, Arc::new(BlockingWaitStrategy::new())),
        raw(2, true, yielding()),
    ] {
        assert_eq!(
            one, other,
            "both consumers get the same events in the same order"
        );
        for p in 1..=2 {
            assert!(one.iter().filter(|v| **v / 10 == p).is_sorted(), "{one:?}");
        }
        let mut all = one;
        all.sort_unstable();
        assert_eq!(all, [11, 12, 13, 21, 22, 23]);
    }
    assert_eq!(raw(1, true, yielding()), [[11, 12, 13], [11, 12, 13]]);
}
