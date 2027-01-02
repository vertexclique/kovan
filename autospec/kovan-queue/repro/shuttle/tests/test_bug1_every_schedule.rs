//! D-1 with the schedule in hand: shuttle runs the crate's own code (its `shuttle` feature, which
//! makes every load, store and exchange of the queues a step of the scheduler) through every
//! interleaving of one question with two calls of one other thread. No timing is involved, so
//! every run gives the same counts.
//!
//! `ArrayQueue::is_full`: "Returns true if the queue is full."

use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::seg_queue::SegQueue;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, Mutex};

/// Asks `question` of the queue that `new` makes while another thread runs `work` on it. In how
/// many schedules was each answer given?
fn every_schedule<Q, A>(new: fn() -> Q, work: fn(&Q), question: fn(&Q) -> A) -> BTreeMap<A, u32>
where
    Q: Send + Sync + 'static,
    A: Ord + Debug + Send + 'static,
{
    let answers = Arc::new(Mutex::new(BTreeMap::new()));
    let counted = answers.clone();
    shuttle::check_dfs(
        move || {
            let q = Arc::new(new());
            let other = q.clone();
            let worker = shuttle::thread::spawn(move || work(&other));
            let answer = question(&q);
            worker.join().unwrap();
            *counted.lock().unwrap().entry(answer).or_insert(0) += 1;
        },
        None,
    );
    // Shuttle's panic hook would call the last schedule the failing one.
    drop(std::panic::take_hook());
    let answers = std::mem::take(&mut *answers.lock().unwrap());
    println!("answers and the number of schedules that gave them: {answers:?}");
    answers
}

/// A queue of two slots with `N` values in it.
fn array<const N: usize>() -> ArrayQueue<u32> {
    let q = ArrayQueue::new(2);
    (0..N).for_each(|_| q.push(0).expect("there is room"));
    q
}

fn array_pop_push(q: &ArrayQueue<u32>) {
    q.pop().expect("a value is there");
    q.push(1).expect("there is room");
}

fn array_push_pop(q: &ArrayQueue<u32>) {
    q.push(1).expect("there is room");
    q.pop().expect("a value is there");
}

#[test]
fn every_schedule_is_full_of_a_queue_that_holds_one_element_of_two_at_most() {
    let answers = every_schedule(array::<1>, array_pop_push, ArrayQueue::is_full);
    assert!(
        !answers.contains_key(&true),
        "is_full answered yes for a queue that never was full: {answers:?}"
    );
}

#[test]
fn control_is_full_says_both_of_a_queue_that_is_full_at_some_moments() {
    // The queue is full at some moments: both answers are right, and both come.
    let answers = every_schedule(array::<1>, array_push_pop, ArrayQueue::is_full);
    assert!(answers.contains_key(&true) && answers.contains_key(&false));
}

#[test]
fn control_every_schedule_is_empty_of_a_queue_that_holds_one_element_at_least() {
    let answers = every_schedule(array::<1>, array_push_pop, ArrayQueue::is_empty);
    assert!(!answers.contains_key(&true), "{answers:?}");
}

fn segments() -> SegQueue<u32> {
    let q = SegQueue::new();
    q.push(0);
    q
}

#[test]
fn control_every_schedule_seg_queue_is_empty_of_a_queue_that_holds_one_element_at_least() {
    let answers = every_schedule(
        segments,
        |q| {
            q.push(1);
            q.pop().expect("a value is there");
        },
        SegQueue::is_empty,
    );
    assert!(!answers.contains_key(&true), "{answers:?}");
}

/// Not a defect: `SegQueue::len` is documented as "an approximation in concurrent scenarios". This
/// shows of what kind: it can be a length that the queue never had.
#[test]
fn every_schedule_seg_queue_len_of_a_queue_that_holds_one_element_at_most() {
    let answers = every_schedule(
        segments,
        |q| {
            q.pop().expect("a value is there");
            q.push(1);
        },
        SegQueue::len,
    );
    assert!(answers.contains_key(&1), "{answers:?}");
}
