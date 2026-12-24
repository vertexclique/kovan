//! A guard taken before its thread's exit and kept where it outlives that
//! exit (a thread-local destroyed after kovan's own, see
//! `support/thread_exit.rs`): what it loaded stays allocated, what it loads
//! there is protected, a pin beside it shares its section, and the section
//! ends at the thread's last drop. Seen through the public API alone.

#![cfg(not(miri))] // threads and thread-local destructors after the exit

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/local.rs"]
mod local;

#[path = "support/thread_exit.rs"]
mod thread_exit;

use kovan::{Atomic, RetiredNode, Shared, flush, pin, retire};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use thread_exit::{after_exit_keeping, lock};

/// A value kovan reclaims, whose drop is counted outside its memory.
#[repr(C)]
struct Node {
    retired: RetiredNode,
    drops: Arc<AtomicUsize>,
}

impl Node {
    fn boxed(drops: &Arc<AtomicUsize>) -> *mut Self {
        Box::into_raw(Box::new(Self {
            retired: RetiredNode::new(),
            drops: drops.clone(),
        }))
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn counter() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

fn count(drops: &Arc<AtomicUsize>) -> usize {
    drops.load(Ordering::SeqCst)
}

/// A shared pointer to one value, and the count of that value's drops.
fn cell() -> (Arc<Atomic<Node>>, Arc<AtomicUsize>) {
    let drops = counter();
    (Arc::new(Atomic::new(Node::boxed(&drops))), drops)
}

/// On a thread of its own: puts `new` where `atomic` points, retires what it
/// replaced and flushes. When this returns the replaced value is freed
/// unless a reservation holds it.
fn replace_retire_flush(atomic: &Arc<Atomic<Node>>, new: *mut Node) {
    let atomic = atomic.clone();
    let new = new as usize;
    thread::spawn(move || {
        let guard = pin();
        // SAFETY: null, or a live box of a `Node`.
        let new = unsafe { Shared::from_raw(new as *mut Node) };
        let old = atomic.swap(new, Ordering::SeqCst, &guard);
        // SAFETY: unlinked by the swap, a `RetiredNode` first, retired once.
        unsafe { retire(old.as_raw()) };
        drop(guard);
        flush();
    })
    .join()
    .expect("the thread that retires panicked");
}

/// Frees the value `atomic` still points to.
fn empty(atomic: &Arc<Atomic<Node>>) {
    replace_retire_flush(atomic, std::ptr::null_mut());
}

/// D-2: a guard kept past the exit loads there, another thread replaces and
/// retires the value, and the value stays allocated until the guard drops.
///
/// Before the fix the exit ended the guard's section, and the load after it
/// published an epoch in a slot no retire looks at.
#[test]
fn a_guard_kept_past_the_exit_holds_the_value_it_loads_there() {
    let _l = lock();
    let (atomic, drops) = cell();
    let (a, d) = (atomic.clone(), drops.clone());
    let (under_guard, after_drop) = after_exit_keeping(
        || Some(pin()),
        move |kept| {
            let guard = kept.expect("the guard was kept");
            let _shared = a.load(Ordering::SeqCst, &guard);
            replace_retire_flush(&a, Node::boxed(&counter()));
            let under_guard = count(&d);
            drop(guard);
            (under_guard, count(&d))
        },
    );
    assert_eq!(
        under_guard, 0,
        "the value was freed while the guard that loaded it was live"
    );
    assert_eq!(after_drop, 1, "the value outlived the section that held it");
    empty(&atomic);
}

/// What a guard loaded before the exit stays allocated after it: the thread
/// exits between the load and the retire by another thread.
#[test]
fn a_value_loaded_before_the_exit_stays_allocated_after_it() {
    let _l = lock();
    let (atomic, drops) = cell();
    let (before, a, d) = (atomic.clone(), atomic.clone(), drops.clone());
    let (under_guard, after_drop) = after_exit_keeping(
        move || {
            let guard = pin();
            let _shared = before.load(Ordering::SeqCst, &guard);
            Some(guard)
        },
        move |kept| {
            replace_retire_flush(&a, Node::boxed(&counter()));
            let under_guard = count(&d);
            drop(kept);
            (under_guard, count(&d))
        },
    );
    assert_eq!(
        under_guard, 0,
        "the value was freed while the guard that loaded it was live"
    );
    assert_eq!(after_drop, 1, "the value outlived the section that held it");
    empty(&atomic);
}

/// D-3: a pin after the exit beside a guard from before it; the older guard
/// drops first, and the newer one still holds what it loaded. And the other
/// order.
///
/// Before the fix the pin after the exit opened a section of its own and the
/// older guard's drop ended it.
#[test]
fn a_pin_after_the_exit_outlives_the_drop_of_a_guard_from_before_it() {
    let _l = lock();
    for older_first in [true, false] {
        let (atomic, drops) = cell();
        let (a, d) = (atomic.clone(), drops.clone());
        let (one_left, after_both) = after_exit_keeping(
            || Some(pin()),
            move |kept| {
                let older = kept.expect("the guard was kept");
                let newer = pin();
                let _shared = a.load(Ordering::SeqCst, &newer);
                let (first, last) = if older_first {
                    (older, newer)
                } else {
                    (newer, older)
                };
                drop(first);
                replace_retire_flush(&a, Node::boxed(&counter()));
                let one_left = count(&d);
                drop(last);
                (one_left, count(&d))
            },
        );
        assert_eq!(
            one_left, 0,
            "the value was freed while a guard of its section was live (older first: {older_first})"
        );
        assert_eq!(
            after_both, 1,
            "the value outlived its section (older first: {older_first})"
        );
        empty(&atomic);
    }
}

/// The exit submits what the thread retired though a guard of it is still
/// live: a value born after the section's epoch, which that section does not
/// hold, is freed at the exit, and one born before it when the guard drops.
#[test]
fn the_exit_submits_what_a_thread_with_a_live_guard_retired() {
    let _l = lock();
    let (old, new) = (counter(), counter());
    let (o, n) = (old.clone(), new.clone());
    let (o2, n2) = (old.clone(), new.clone());
    let (at_exit, after_drop) = after_exit_keeping(
        move || {
            let guard = pin();
            // Born at the section's epoch: the section holds it. This first
            // retire of the thread moves the epoch on, and the flush submits
            // it, into the thread's own slot.
            // SAFETY: never shared, a `RetiredNode` first, retired once.
            unsafe { retire(Node::boxed(&o)) };
            flush();
            // Born after the section's epoch, and left in the thread's batch.
            // SAFETY: as above.
            unsafe { retire(Node::boxed(&n)) };
            Some(guard)
        },
        move |kept| {
            let at_exit = (count(&o2), count(&n2));
            drop(kept);
            (at_exit, (count(&o2), count(&n2)))
        },
    );
    assert_eq!(
        at_exit,
        (0, 1),
        "after the exit, with the guard live (freed: born before, born after the section's epoch)"
    );
    assert_eq!(after_drop, (1, 1), "after the guard dropped");
}

/// A value whose destructor pins and never drops its guard.
#[repr(C)]
struct ForgetsAGuard {
    retired: RetiredNode,
}

impl Drop for ForgetsAGuard {
    fn drop(&mut self) {
        std::mem::forget(pin());
    }
}

/// A thread that takes a thread ID and holds it until the returned sender
/// drops.
fn hold_an_id() -> (mpsc::Sender<()>, thread::JoinHandle<()>) {
    let (end, ended) = mpsc::channel::<()>();
    let (took, taken) = mpsc::channel::<()>();
    let holder = thread::spawn(move || {
        drop(pin());
        took.send(()).expect("the test is gone");
        let _ = ended.recv();
    });
    taken.recv().expect("the holder took no ID");
    (end, holder)
}

/// A destructor the thread's exit runs pins and never drops its guard: the
/// section and the thread's ID stay, so a pin in a later thread-local
/// destructor, nested under that guard, protects what it loads.
///
/// Before the fix the exit gave the ID back with the count of guards at 1:
/// another thread took the ID, and the later pin, taken for a nested one,
/// entered no slot at all.
#[test]
fn a_guard_a_destructor_of_the_exit_never_dropped_keeps_the_threads_id() {
    let _l = lock();
    let (atomic, drops) = cell();
    let (a, d) = (atomic.clone(), drops.clone());
    let under_guard = after_exit_keeping(
        || {
            drop(pin());
            let value = Box::into_raw(Box::new(ForgetsAGuard {
                retired: RetiredNode::new(),
            }));
            // SAFETY: never shared, a `RetiredNode` first, retired once. The
            // thread's exit frees it.
            unsafe { retire(value) };
            None
        },
        move |_| {
            // Takes the ID the exit gave back, where it did.
            let (end, holder) = hold_an_id();
            let guard = pin();
            let _shared = a.load(Ordering::SeqCst, &guard);
            replace_retire_flush(&a, Node::boxed(&counter()));
            let under_guard = count(&d);
            drop(guard);
            drop(end);
            holder.join().expect("the holder panicked");
            under_guard
        },
    );
    assert_eq!(
        under_guard, 0,
        "the value was freed while the guard that loaded it was live"
    );
    empty(&atomic);
}

/// A guard that is never dropped keeps its section for good, and that
/// section holds only what was born by its epoch: values other threads make
/// and retire later are freed as ever.
#[test]
fn a_guard_never_dropped_holds_nothing_born_after_its_epoch() {
    let _l = lock();
    thread::spawn(|| std::mem::forget(pin()))
        .join()
        .expect("the thread that forgets its guard panicked");
    // The epoch moves on: a thread's first retire advances it. The value
    // retired for that was born by the forgotten section's epoch.
    thread::spawn(|| {
        // SAFETY: never shared, a `RetiredNode` first, retired once.
        unsafe { retire(Node::boxed(&counter())) };
        flush();
    })
    .join()
    .expect("the thread that moves the epoch panicked");

    let later = counter();
    let l = later.clone();
    thread::spawn(move || {
        let atomic = Arc::new(Atomic::new(Node::boxed(&l)));
        empty(&atomic);
    })
    .join()
    .expect("the thread that makes a later value panicked");
    assert_eq!(
        count(&later),
        1,
        "a value born after a forgotten guard's epoch was held by its section"
    );
}
