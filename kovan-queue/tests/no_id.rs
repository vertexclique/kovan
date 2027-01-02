//! With every thread ID in use (65,536 of them) a `pin()` on a thread that
//! holds none panics. Dropping a queue there needs no pin, and an operation
//! that does pin panics before it takes anything, so the structure is as it
//! was and the value it was given is dropped. See kovan's
//! `tests/support/no_id.rs`.

#![cfg(not(miri))]

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/no_id.rs"]
mod no_id;

#[path = "support/start.rs"]
mod support;

use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::disruptor::{
    BusySpinWaitStrategy, Disruptor, EventHandler, MultiProducerSequencer, Sequence, Sequencer,
    SingleProducerSequencer,
};
use kovan_queue::seg_queue::{SegQueue, TryPopError};
use no_id::thread_exit::{self, Val, take_double_drops};
use no_id::{
    assert_no_id_left, assert_said_no_id, hand_out_every_id, in_a_process_of_its_own, is_child,
    with_no_id,
};
use std::sync::{Arc, Mutex};

/// Values of 32 per segment: more than one segment, so that the drop walks.
const VALUES: usize = 70;

/// A queue of `VALUES` values with its first 40 popped, so that a segment was
/// retired, and the ids of the rest. Run on a thread with an ID.
fn filled() -> (Arc<SegQueue<Val>>, Vec<u64>) {
    let queue = SegQueue::new();
    let mut ids = Vec::new();
    for _ in 0..VALUES {
        let value = Val::new();
        ids.push(value.id);
        queue.push(value);
    }
    for id in ids.drain(..40) {
        assert_eq!(queue.pop().map(|v| v.id), Some(id));
    }
    (Arc::new(queue), ids)
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_seg_queue_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    take_double_drops();
    let base = thread_exit::live();

    // Making, measuring and dropping a queue enter no section.
    with_no_id(|| {
        let queue = SegQueue::<Val>::new();
        assert_eq!(queue.len(), 0);
        assert!(queue.is_empty());
        assert!(queue.pop().is_none());
        assert_eq!(queue.try_pop().err(), Some(TryPopError::Empty));
    })
    .expect("an empty queue panicked on a thread with no ID");

    // What pins panics before it takes anything: the pushed value is dropped,
    // and the queue holds what it held.
    let (queue, ids) = holders[0].run(filled);
    let held = thread_exit::live();
    let q = queue.clone();
    assert_said_no_id(with_no_id(move || q.push(Val::new())), "a push");
    assert_eq!(thread_exit::live(), held, "the pushed value was leaked");
    let q = queue.clone();
    assert_said_no_id(with_no_id(move || drop(q.pop())), "a pop");
    let q = queue.clone();
    assert_said_no_id(with_no_id(move || drop(q.try_pop())), "a try_pop");
    assert_eq!(queue.len(), ids.len());
    assert_eq!(thread_exit::live(), held);

    let q = queue.clone();
    let out = holders[0].run(move || {
        let value = Val::new();
        let last = value.id;
        q.push(value);
        let out: Vec<u64> = std::iter::from_fn(|| q.pop()).map(|v| v.id).collect();
        (out, last)
    });
    let (mut expected, last) = (ids, out.1);
    expected.push(last);
    assert_eq!(out.0, expected, "a panicked operation changed the queue");

    // A drained head segment: `is_empty` pins to look for its successor.
    let drained = holders[0].run(|| {
        let queue = SegQueue::new();
        for _ in 0..33 {
            queue.push(Val::new());
        }
        for _ in 0..32 {
            assert!(queue.pop().is_some());
        }
        Arc::new(queue)
    });
    let q = drained.clone();
    assert_said_no_id(with_no_id(move || q.is_empty()), "an is_empty");
    let q = drained.clone();
    assert_eq!(holders[0].run(move || (q.is_empty(), q.len())), (false, 1));
    drop(holders[0].run(move || drained));

    let (queue, _) = holders[0].run(filled);
    with_no_id(move || drop(queue)).expect("the drop of a queue panicked");
    assert_eq!(thread_exit::live(), base, "the drop leaked a value");
    assert_eq!(take_double_drops(), 0);
}

#[test]
fn a_seg_queue_with_no_id_left() {
    in_a_process_of_its_own("case_a_seg_queue_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_an_array_queue_with_no_id_left() {
    if !is_child() {
        return;
    }
    let _holders = hand_out_every_id(1);
    assert_no_id_left();
    take_double_drops();
    let base = thread_exit::live();

    // The array queue never pins: every operation works.
    with_no_id(|| {
        let queue = ArrayQueue::new(8);
        for _ in 0..8 {
            assert!(queue.push(Val::new()).is_ok());
        }
        assert!(queue.is_full());
        assert!(queue.push(Val::new()).is_err());
        assert!(queue.pop().is_some());
        assert!(!queue.is_empty());
        assert_eq!(queue.capacity(), 8);
    })
    .expect("an array queue panicked on a thread with no ID");
    assert_eq!(thread_exit::live(), base, "the drop leaked a value");
    assert_eq!(take_double_drops(), 0);
}

#[test]
fn an_array_queue_with_no_id_left() {
    in_a_process_of_its_own("case_an_array_queue_with_no_id_left");
}

/// Records the `id` of every event it is handed.
struct Record(Arc<Mutex<Vec<u64>>>);

impl EventHandler<u64> for Record {
    fn on_event(&self, event: &u64, _sequence: u64, _end_of_batch: bool) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(*event);
    }
}

/// A publish and a claim on a thread with no ID, for one kind of producer.
fn a_producer_with_no_id_left(multi: bool) {
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    take_double_drops();
    let base = thread_exit::live();

    let seen = Arc::new(Mutex::new(Vec::new()));
    let handler = Record(seen.clone());
    // Building pins nothing; starting does (it adds the gating sequences).
    let mut disruptor = with_no_id(move || {
        let builder = Disruptor::builder(|| 0_u64).buffer_size(8);
        if multi {
            builder.multi_producer().build()
        } else {
            builder.build()
        }
    })
    .expect("a disruptor's build panicked");
    disruptor.handle_events_with(handler);

    // A start with no ID: the pin of the gating list comes before any
    // consumer is started, so none is left running without a producer.
    let unstarted = with_no_id(move || {
        let builder = Disruptor::builder(|| 0_u64).buffer_size(8);
        let mut unstarted = if multi {
            builder.multi_producer().build()
        } else {
            builder.build()
        };
        unstarted.handle_events_with(Record(Arc::new(Mutex::new(Vec::new()))));
        unstarted
    })
    .expect("a disruptor's build panicked");
    let spawned = Arc::new(Mutex::new(0_usize));
    let counted = spawned.clone();
    assert_said_no_id(
        with_no_id(move || {
            drop(unstarted.start_with(|_run| {
                *counted.lock().unwrap_or_else(|e| e.into_inner()) += 1;
            }))
        }),
        "a start",
    );
    assert_eq!(
        *spawned.lock().unwrap_or_else(|e| e.into_inner()),
        0,
        "a consumer was started by a start that failed"
    );

    let producer = holders[0].run(move || Arc::new(Mutex::new(support::start(disruptor))));
    let publish = |producer: &Arc<Mutex<support::Started<u64>>>, value: u64| {
        let producer = producer.clone();
        move || {
            producer
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .publish(|event| *event = value)
        }
    };
    holders[0].run(publish(&producer, 1));

    // The pin comes before the claim: the closure is dropped unrun.
    let captured = Val::new();
    let held = thread_exit::live() - 1;
    let p = producer.clone();
    assert_said_no_id(
        with_no_id(move || {
            p.lock()
                .unwrap_or_else(|e| e.into_inner())
                .publish(move |event| {
                    let value = captured;
                    *event = value.id;
                })
        }),
        "a publish",
    );
    assert_eq!(thread_exit::live(), held, "the closure was leaked");

    // A round of the ring and more: nothing was claimed and left unpublished.
    for value in 3..=20 {
        holders[0].run(publish(&producer, value));
    }
    // Dropping the producer ends the consumers and joins them: no pin.
    with_no_id(move || drop(producer)).expect("the drop of a producer panicked");
    let expected: Vec<u64> = std::iter::once(1).chain(3..=20).collect();
    assert_eq!(*seen.lock().unwrap_or_else(|e| e.into_inner()), expected);

    // The sequencer itself, and its gating list.
    let wait = Arc::new(BusySpinWaitStrategy);
    let sequencer: Arc<dyn Sequencer> = if multi {
        Arc::new(MultiProducerSequencer::new(8, wait))
    } else {
        Arc::new(SingleProducerSequencer::new(8, wait))
    };
    let s = sequencer.clone();
    assert_said_no_id(with_no_id(move || s.next()), "a next");
    let s = sequencer.clone();
    assert_eq!(holders[0].run(move || s.next()), 0, "a sequence was lost");
    let s = sequencer.clone();
    let gate = Arc::new(Sequence::new(-1));
    let added = gate.clone();
    assert_said_no_id(
        with_no_id(move || s.add_gating_sequences(vec![added])),
        "an add of a gating sequence",
    );
    assert_eq!(Arc::strong_count(&gate), 1, "the given list was leaked");
    with_no_id(move || drop(sequencer)).expect("the drop of a sequencer panicked");

    assert_eq!(thread_exit::live(), base);
    assert_eq!(take_double_drops(), 0);
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_single_producer_with_no_id_left() {
    if !is_child() {
        return;
    }
    a_producer_with_no_id_left(false);
}

#[test]
fn a_single_producer_with_no_id_left() {
    in_a_process_of_its_own("case_a_single_producer_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_multi_producer_with_no_id_left() {
    if !is_child() {
        return;
    }
    a_producer_with_no_id_left(true);
}

#[test]
fn a_multi_producer_with_no_id_left() {
    in_a_process_of_its_own("case_a_multi_producer_with_no_id_left");
}
