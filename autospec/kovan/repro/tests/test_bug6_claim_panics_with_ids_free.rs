//! D-6 through the public API, with no change to kovan: once every thread ID has been
//! handed out, a claim can panic while IDs are free.
//!
//! Two IDs are free and at most two threads use kovan at any moment, so every pin has an
//! ID to take. `alloc_tid` makes one pass over the released IDs and tries only the bits
//! its own loads saw: a claim that saw one released ID, and loses it to a thread that
//! started after the other ID was released, panics with that other ID free. The window is
//! the few instructions between a load and a `fetch_and`, so this is a stress test: it
//! pins from short-lived threads for `SECONDS` and fails at the first panic. Run it on one
//! CPU (`taskset -c 0`), where a thread is descheduled inside the window often enough.
//! `gated/` has the same interleaving made on purpose.

mod common;

use common::{Holders, MAX_IDS, keep_ids, message};
use kovan::pin;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// How long the test looks for the panic.
const SECONDS: u64 = 120;

#[test]
fn with_two_ids_free_two_threads_at_a_time_each_get_one() {
    let _serial = common::serial();
    // Every ID is handed out, and the two lowest are free again.
    let holders = Holders::hold(2);
    keep_ids(MAX_IDS - 2);
    holders.release();
    let found = Arc::new(AtomicBool::new(false));
    let pins = Arc::new(AtomicU64::new(0));
    let deadline = Instant::now() + Duration::from_secs(SECONDS);
    // Two loops, each with one thread that uses kovan at a time: the thread pins, ends
    // (its exit releases its ID), and is joined before the next one starts.
    let loops: Vec<_> = (0..2)
        .map(|_| {
            let (found, pins) = (found.clone(), pins.clone());
            thread::spawn(move || {
                while !found.load(Ordering::Relaxed) && Instant::now() < deadline {
                    let outcome = thread::spawn(|| catch_unwind(AssertUnwindSafe(|| drop(pin()))))
                        .join()
                        .expect("a pinning thread");
                    pins.fetch_add(1, Ordering::Relaxed);
                    if let Err(panic) = outcome {
                        found.store(true, Ordering::Relaxed);
                        return Some(message(panic));
                    }
                }
                None
            })
        })
        .collect();
    let panics: Vec<String> = loops
        .into_iter()
        .filter_map(|l| l.join().expect("a loop"))
        .collect();
    let pins = pins.load(Ordering::Relaxed);
    assert!(
        panics.is_empty(),
        "two IDs were free for two threads at a time, and after {pins} pins one panicked: {}",
        panics[0]
    );
    println!("{pins} pins in {SECONDS} s, none panicked");
}
