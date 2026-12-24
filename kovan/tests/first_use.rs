//! The first use of kovan by many threads at once, each on a small stack.
//!
//! The global table and each page of slot groups are built in their allocations, so the
//! thread that has to make the table or a page at its first `pin()` holds neither on its
//! stack: a first use goes about 5 KB deep in a debug build and under 1 KB in a release
//! build (x86-64 Linux). Built as values and moved into their boxes, the two took 203 KB of
//! the stack in a debug build and 33 KB in a release build, and a thread with less ran off
//! its stack at its first `pin()`.
//!
//! This file holds one test, so the process's first use is this test's, and the IDs its
//! threads hold at once are every ID handed out: they fill two pages of slot groups and
//! start a third, each page made by whichever of the threads got there first.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/local.rs"]
mod local;

use kovan::{Atom, flush, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

/// Each thread's whole stack.
const STACK: usize = 32 * 1024;

/// Threads that hold an ID at once.
const THREADS: usize = 300;

/// Rounds of threads: the first makes the table and the pages, the second takes the IDs the
/// first gave back.
const ROUNDS: usize = 2;

#[test]
#[cfg_attr(miri, ignore)] // multi-threaded: hits the intentional mixed-size DCAS, outside Miri's model
fn first_pins_at_once_on_small_stacks() {
    let shared = Arc::new(Atom::new(0_usize));
    let ran = Arc::new(AtomicUsize::new(0));
    for round in 0..ROUNDS {
        let start = Arc::new(Barrier::new(THREADS));
        let held = Arc::new(Barrier::new(THREADS));
        let threads: Vec<_> = (0..THREADS)
            .map(|i| {
                let (shared, ran) = (shared.clone(), ran.clone());
                let (start, held) = (start.clone(), held.clone());
                thread::Builder::new()
                    .stack_size(STACK)
                    .spawn(move || {
                        // Every thread's first pin at once.
                        start.wait();
                        let guard = pin();
                        let seen = shared.load_clone();
                        // The value replaced is retired under this thread's ID.
                        shared.store(i + 1);
                        // Every thread holds its ID and its guard here: THREADS IDs are
                        // out at once. Nothing before this wait can fail, so no thread
                        // is left waiting for one that ended early.
                        held.wait();
                        drop(guard);
                        flush();
                        assert!(seen <= THREADS, "a value no thread stored: {seen}");
                        ran.fetch_add(1, Ordering::Relaxed);
                    })
                    .expect("the thread started")
            })
            .collect();
        for thread in threads {
            thread.join().expect("the thread ran to its end");
        }
        assert_eq!(ran.load(Ordering::Relaxed), (round + 1) * THREADS);
        assert!((1..=THREADS).contains(&shared.load_clone()));
    }
    flush();
}
