//! D-1: `ArrayQueue::is_full` loads the head before the tail. While other threads push and
//! pop, both move in between, and the two can be a whole ring apart though the queue never was
//! full.
//!
//! `ArrayQueue::is_full`: "Returns true if the queue is full."

use kovan_queue::array_queue::ArrayQueue;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

const CALLS: u32 = 200_000_000;

/// Asks `question` of a queue of two slots while one other thread pushes and pops. That thread
/// is the only one that changes the queue, which holds `least` elements or one more at every
/// moment. How often was the answer yes?
fn yes_answers(least: usize, question: impl Fn(&ArrayQueue<u32>) -> bool) -> u32 {
    let q = ArrayQueue::new(2);
    (0..least).for_each(|_| q.push(0).expect("there is room"));
    let stop = AtomicBool::new(false);
    thread::scope(|s| {
        s.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                q.push(1).expect("the queue holds one element at most");
                q.pop()
                    .expect("the element just pushed, or the one before it");
            }
        });
        let yes = (0..CALLS).filter(|_| question(&q)).count();
        stop.store(true, Ordering::Relaxed);
        yes as u32
    })
}

#[test]
fn is_full_says_no_for_a_queue_that_holds_one_element_of_two_at_most() {
    let wrong = yes_answers(0, ArrayQueue::is_full);
    println!("is_full answered yes {wrong} times in {CALLS} calls");
    assert_eq!(
        wrong, 0,
        "is_full answered yes for a queue that never was full"
    );
}

#[test]
fn control_is_empty_says_no_for_a_queue_that_holds_one_element_at_least() {
    assert_eq!(yes_answers(1, ArrayQueue::is_empty), 0);
}

#[test]
fn control_is_full_says_yes_for_a_full_queue_and_no_for_one_with_room() {
    let q = ArrayQueue::new(2);
    assert!(!q.is_full());
    q.push(1).unwrap();
    assert!(!q.is_full());
    q.push(2).unwrap();
    assert!(q.is_full());
}
