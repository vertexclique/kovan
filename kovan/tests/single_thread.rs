//! A program without `std` that has one thread turns `single-thread` on:
//! kovan keeps the only thread's state itself and needs no `kovan::local!`
//! line (one that is there names nothing), a wait is a spin hint, and
//! `Local::exit` is the thread's exit.
//!
//! No test harness: the harness starts a thread a test, and this program has
//! one. Run with
//! `cargo test -p kovan --no-default-features --features single-thread --test single_thread`.
//! The feature turns `no-std` on. With `std` on as well it has no effect, and
//! the same run passes on the thread-local state.

use kovan::{Atom, Atomic, Local, RetiredNode, Shared, flush, pin, retire};
use std::sync::atomic::{AtomicUsize, Ordering};

static DROPS: AtomicUsize = AtomicUsize::new(0);
static UNUSED: Local = Local::new();

fn never_called() {
    unreachable!("with `single-thread` a wait is a spin hint");
}

// SAFETY: with `single-thread` the line names nothing.
kovan::local!(unsafe &UNUSED, yield: never_called);

#[repr(C)]
struct Node {
    retired: RetiredNode,
    value: usize,
}

impl Node {
    fn boxed(value: usize) -> *mut Self {
        Box::into_raw(Box::new(Self {
            retired: RetiredNode::new(),
            value,
        }))
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        DROPS.fetch_add(1, Ordering::SeqCst);
    }
}

fn drops() -> usize {
    DROPS.load(Ordering::SeqCst)
}

fn main() {
    // A load is protected, and a swapped value is freed after its retire.
    let shared = Atomic::new(Node::boxed(0));
    for value in 1..=1000 {
        let guard = pin();
        let before = shared.load(Ordering::Acquire, &guard);
        // SAFETY: loaded under `guard`.
        assert_eq!(unsafe { before.deref() }.value, value - 1);
        let old = shared.swap(
            // SAFETY: a fresh allocation, owned by the atomic from here.
            unsafe { Shared::from_raw(Node::boxed(value)) },
            Ordering::AcqRel,
            &guard,
        );
        assert_eq!(old.as_raw(), before.as_raw());
        let old = old.as_raw();
        drop(guard);
        // SAFETY: unlinked by the swap, retired once.
        unsafe { retire(old) };
    }
    flush();
    assert_eq!(drops(), 1000, "a flush frees what the only thread retired");

    // The high-level cell works the same way.
    let cell = Atom::new(1_u64);
    for value in 2..=100_u64 {
        cell.store(value);
    }
    assert_eq!(*cell.load(), 100);

    // A wait returns: it is a spin hint, not the line's function.
    kovan::yield_now();

    // The exit frees what is left, and the thread goes on after it.
    let guard = pin();
    let last = shared
        .swap(
            // SAFETY: a fresh allocation, owned by the atomic from here.
            unsafe { Shared::from_raw(Node::boxed(1001)) },
            Ordering::AcqRel,
            &guard,
        )
        .as_raw();
    drop(guard);
    // SAFETY: unlinked by the swap, retired once.
    unsafe { retire(last) };
    assert_eq!(drops(), 1000);
    Local::exit();
    // With `std` the exit waits for the thread's end, and a flush frees.
    if cfg!(any(feature = "std", not(feature = "no-std"))) {
        flush();
    }
    assert_eq!(drops(), 1001, "the exit frees the batch");

    let guard = pin();
    let node = shared.load(Ordering::Acquire, &guard);
    // SAFETY: loaded under `guard`.
    assert_eq!(unsafe { node.deref() }.value, 1001);
    let raw = node.as_raw();
    drop(guard);
    // SAFETY: the only reference left, never retired.
    drop(unsafe { Box::from_raw(raw) });
    assert_eq!(drops(), 1002);

    println!("single_thread: ok");
}
