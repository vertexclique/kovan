//! A [`kovan::Local`] a thread for the tests of a build without `std`, kept
//! in thread-locals of the standard library, which the test programs have.
//! It plays the part of a kernel's per-task storage: the tests then run the
//! std-free paths of kovan (the state found through `kovan::local!`, the
//! exit as a call) on real threads.
//!
//! Included by every test program with
//! `#[cfg(all(feature = "no-std", not(feature = "std")))] #[path = "support/local.rs"] mod local;`.

// The other kovan crates include this file too, and have no `single-thread` feature.
#![allow(unexpected_cfgs)]

extern crate std;

#[cfg(feature = "single-thread")]
compile_error!("these tests start threads: with `single-thread` run only `--test single_thread`");

use kovan::Local;

std::thread_local! {
    /// No destructor: the state answers during every thread-local
    /// destructor of its thread, as kovan's own handle does with `std`.
    static LOCAL: Local = const { Local::new() };
    /// Its destructor is the thread's exit.
    static EXIT: Exit = const { Exit };
    /// This thread's waits: see [`yields`].
    static YIELDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How often this thread ran the function named after `yield:`, for a test
/// that checks that a wait of a kovan crate reaches it.
#[allow(dead_code)]
pub fn yields() -> usize {
    YIELDS.with(std::cell::Cell::get)
}

// Not reached where kovan has `std` and the crate that includes this file has not.
#[allow(dead_code)]
fn wait() {
    // An error means a wait during the thread's exit, which nothing counts.
    let _ = YIELDS.try_with(|n| n.set(n.get() + 1));
    std::thread::yield_now();
}

struct Exit;

impl Drop for Exit {
    fn drop(&mut self) {
        Local::exit();
    }
}

kovan::local!(
    // SAFETY: a thread-local is its thread's alone, the same at every call,
    // and has no destructor, so it is valid to the thread's last call.
    unsafe {
        // Registers the exit at the thread's first kovan call; an error
        // means that it ran already.
        let _ = EXIT.try_with(|_| ());
        LOCAL.with(|local| &raw const *local)
    },
    yield: wait
);
