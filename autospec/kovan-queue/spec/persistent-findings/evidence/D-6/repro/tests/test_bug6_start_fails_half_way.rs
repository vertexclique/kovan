//! D-6: `Disruptor::start` starts one thread a handler. If it panics after the first of them
//! (the system refuses a thread, or no thread ID is left for the list of gating sequences), the
//! threads it started wait for good: nobody holds their barriers any more.
//!
//! `Disruptor::start`: "When the returned `Producer` is dropped, it alerts all consumer barriers
//! and joins the threads, ensuring a clean shutdown."

mod common;

use common::{Event, Log, MAX_IDS, child, is_child, is_no_id, keep_ids, message, soon, threads};
use kovan_queue::disruptor::{BlockingWaitStrategy, Disruptor, Producer};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::thread;

fn start(handlers: usize) -> Producer<Event> {
    let mut disruptor = Disruptor::builder(|| Event { v: 0 })
        .buffer_size(8)
        .wait_strategy(BlockingWaitStrategy::new())
        .build();
    for _ in 0..handlers {
        disruptor.handle_events_with(Log::default());
    }
    disruptor.start()
}

/// Starts a disruptor with more handlers than the process can have threads (`ulimit -v`).
#[test]
fn a_start_that_is_refused_a_thread_leaves_no_consumer_behind() {
    if is_child() {
        let before = threads();
        let panic = catch_unwind(AssertUnwindSafe(|| start(4096)));
        let message = message(panic.err().expect("the system refused no thread"));
        let ended = soon(|| threads() == before);
        println!("start: {message}");
        println!("consumers left: {}; ended: {ended}", threads() - before);
        std::process::exit(0);
    }
    let out = child(
        "a_start_that_is_refused_a_thread_leaves_no_consumer_behind",
        "ulimit -v 400000;",
    );
    let text = String::from_utf8_lossy(&out.stdout);
    print!("{text}");
    assert!(
        text.contains("failed to spawn thread"),
        "another failure: {text} {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        text.contains("ended: true"),
        "consumers run on after a start that failed"
    );
}

#[test]
fn a_start_without_a_thread_id_leaves_no_consumer_behind() {
    if !is_child() {
        // In a process of its own: it hands out every thread ID.
        let out = child("a_start_without_a_thread_id_leaves_no_consumer_behind", "");
        let text = String::from_utf8_lossy(&out.stdout);
        print!("{text}");
        assert!(text.contains("start: kovan"), "another failure: {text}");
        assert!(
            text.contains("ended: true"),
            "consumers run on after a start that failed"
        );
        return;
    }
    keep_ids(MAX_IDS);
    let (before, message) = thread::spawn(|| {
        let before = threads();
        let panic = catch_unwind(AssertUnwindSafe(|| start(2)));
        (before - 1, message(panic.err().expect("an ID was left")))
    })
    .join()
    .unwrap();
    assert!(is_no_id(&message), "another panic: {message}");
    let ended = soon(|| threads() <= before);
    println!("start: {message}");
    println!(
        "consumers left: {}; ended: {ended}",
        threads().saturating_sub(before)
    );
    std::process::exit(0);
}

#[test]
fn control_the_drop_of_the_producer_ends_every_consumer() {
    if !is_child() {
        // In a process of its own: it counts the threads.
        let out = child("control_the_drop_of_the_producer_ends_every_consumer", "");
        assert!(out.status.success(), "{out:?}");
        return;
    }
    let before = threads();
    let producer = start(16);
    assert_eq!(threads(), before + 16);
    drop(producer);
    assert!(soon(|| threads() == before));
}
