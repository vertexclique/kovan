//! With every thread ID in use (65,536 of them) a `pin()` on a thread that
//! holds none panics. Dropping a queue there needs no pin, and an operation
//! that does pin panics before it takes anything, so the structure is as it
//! was and the value it was given is dropped. See kovan's
//! `tests/support/no_id.rs`.

#![cfg(not(miri))]

#[cfg(not(feature = "std"))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/no_id.rs"]
mod no_id;

use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::seg_queue::{SegQueue, TryPopError};
use no_id::thread_exit::{self, Val, take_double_drops};
use no_id::{assert_no_id_left, hand_out_every_id, in_a_process_of_its_own, is_child, with_no_id};
use std::sync::Arc;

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
