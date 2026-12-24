//! D-10: the drop of a `SegQueue` pins, though nothing else can reach the queue any more. On a
//! thread that gets no thread ID the drop panics, and the values left in the queue are never
//! dropped.

mod common;

use common::{MAX_IDS, is_no_id, keep_ids, message};
use kovan_queue::seg_queue::SegQueue;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_queue_dropped_on_a_thread_without_an_id_drops_its_values() {
    let dropped = Arc::new(AtomicUsize::new(0));
    let queue = |n| {
        let q = SegQueue::new();
        (0..n).for_each(|_| q.push(Counted(dropped.clone())));
        q
    };
    // Control: with an ID the values are dropped with the queue.
    let q = queue(3);
    thread::spawn(move || drop(q)).join().unwrap();
    assert_eq!(dropped.swap(0, Ordering::SeqCst), 3);

    let q = queue(3);
    keep_ids(MAX_IDS - 1);
    let result = thread::spawn(move || catch_unwind(AssertUnwindSafe(move || drop(q))))
        .join()
        .unwrap();
    let count = dropped.load(Ordering::SeqCst);
    let message = result.err().map(message).unwrap_or_default();
    println!("the drop panicked: {message:?}; {count} of 3 values were dropped");
    assert!(
        message.is_empty() || is_no_id(&message),
        "another panic: {message}"
    );
    assert_eq!(count, 3, "the values left in the queue were not dropped");
}
