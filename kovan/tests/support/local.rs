//! A [`kovan::Local`] a thread for the tests of a build without `std`, kept
//! in thread-locals of the standard library, which the test programs have.
//! It plays the part of a kernel's per-task storage: the tests then run the
//! std-free paths of kovan (the state found through `kovan::local!`, the
//! exit as a call) on real threads.
//!
//! Included by every test program with
//! `#[cfg(not(feature = "std"))] #[path = "support/local.rs"] mod local;`.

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
    yield: std::thread::yield_now
);
