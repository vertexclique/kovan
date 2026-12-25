//! With `std` kovan keeps a thread's state itself: a program's
//! `kovan::local!` line is checked and names nothing, `Local::exit` does
//! nothing (the exit runs when the thread ends), and `kovan::yield_now` is
//! the operating system's yield. So one program builds with and without
//! `std`.

#![cfg(any(feature = "std", not(feature = "no-std")))]

use kovan::{Local, RetiredNode, flush, pin, retire};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

static STATE: Local = Local::new();
static YIELDS: AtomicUsize = AtomicUsize::new(0);

fn counted_yield() {
    YIELDS.fetch_add(1, Ordering::SeqCst);
}

// SAFETY: with `std` the line names nothing. One `Local` for every thread
// would be wrong without `std`.
kovan::local!(unsafe &STATE, yield: counted_yield);

#[repr(C)]
struct Node {
    retired: RetiredNode,
    drops: Arc<AtomicUsize>,
}

impl Drop for Node {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn the_line_names_nothing_and_an_exit_does_nothing() {
    let drops = Arc::new(AtomicUsize::new(0));
    let seen = drops.clone();
    thread::spawn(move || {
        drop(pin());
        let node = Box::into_raw(Box::new(Node {
            retired: RetiredNode::new(),
            drops: seen.clone(),
        }));
        // SAFETY: never shared, a `RetiredNode` first, retired once.
        unsafe { retire(node) };

        Local::exit();
        assert_eq!(
            seen.load(Ordering::SeqCst),
            0,
            "the call ran an exit: the batch was submitted"
        );
        kovan::yield_now();
        assert_eq!(YIELDS.load(Ordering::SeqCst), 0, "the line's function ran");

        // The thread is as it was: it goes on, and a flush frees the value.
        drop(pin());
        flush();
        assert_eq!(seen.load(Ordering::SeqCst), 1);
    })
    .join()
    .unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}
