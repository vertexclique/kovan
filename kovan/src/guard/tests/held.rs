//! A guard taken before its thread's exit and kept where it outlives that
//! exit (a thread-local destroyed after kovan's own): the exit leaves the
//! guard's section in place (`Handle::cleanup`, `ExitHeld`), with its slot
//! active and its thread ID taken, submits what the thread retired, and the
//! drop of the thread's last guard runs the exit.
//!
//! Each test keeps the guard in a thread-local set before the thread's first
//! pin, whose destructor runs after kovan's own, then checks from inside it.

use super::{
    Counted, DEADLINE, exit_ended, exit_over, join_within, lock, slot_inactive, with_handle,
};
use crate::guard::{Guard, flush, pin, retire};
use crate::retired::RetiredNode;
use std::boxed::Box;
use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

/// This thread's section as the handle and its slot hold it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Section {
    tid: Option<usize>,
    /// The era the slot publishes, 0 with no ID.
    era: u64,
    /// The slot's list word is not the inactive marker.
    active: bool,
    pins: usize,
    late: bool,
    batch: usize,
}

fn section() -> Section {
    with_handle(|handle| {
        let tid = handle.tid.get();
        Section {
            tid,
            era: tid.map_or(0, |tid| {
                crate::slot::global().thread_slots(tid).epoch[0].load_lo()
            }),
            active: tid.is_some_and(|tid| !slot_inactive(tid)),
            pins: handle.pin_count.get(),
            late: handle.late.get(),
            batch: handle.batch_count.get(),
        }
    })
}

/// On a fresh thread: runs `before` (the thread's first use of kovan), keeps
/// the guard it returns past the thread's exit, and runs `body` with that
/// guard in a thread-local destructor that runs after kovan's own. Returns
/// what `body` returns.
fn after_exit_keeping<R: Send + 'static>(
    before: impl FnOnce() -> Guard + Send + 'static,
    body: impl FnOnce(Guard) -> R + Send + 'static,
) -> R {
    struct Late {
        kept: Option<Guard>,
        body: Option<Box<dyn FnOnce(Guard)>>,
    }
    impl Drop for Late {
        fn drop(&mut self) {
            if let (Some(body), Some(kept)) = (self.body.take(), self.kept.take()) {
                body(kept);
            }
        }
    }
    thread_local! {
        static LATE: RefCell<Option<Late>> = const { RefCell::new(None) };
    }
    let (tx, rx) = mpsc::channel();
    let t = thread::spawn(move || {
        LATE.with(|late| {
            *late.borrow_mut() = Some(Late {
                kept: None,
                body: Some(Box::new(move |kept| {
                    assert!(
                        with_handle(|handle| handle.exited.get()),
                        "the destructor ran before the thread's exit: the case is not reached"
                    );
                    let _ = tx.send(body(kept));
                })),
            })
        });
        // The exit is registered here, after `LATE`'s destructor, so it runs
        // first.
        let kept = before();
        LATE.with(|late| late.borrow_mut().as_mut().expect("set above").kept = Some(kept));
    });
    join_within(t, "a thread whose guard outlives its exit");
    rx.recv_timeout(DEADLINE)
        .expect("the destructor that holds the guard reported nothing")
}

/// The exit of a thread whose guard is still live leaves the section as it
/// is: the same ID, the slot active at the era it published, the count of
/// guards kept. The guard's drop then ends the section and gives the ID
/// back.
///
/// Before the fix the exit ended the section (the slot left, the ID
/// released, the count put to 0), and the guard reserved nothing from then
/// on.
#[test]
#[cfg_attr(miri, ignore)] // multi-threaded: hits the intentional mixed-size DCAS, outside Miri's model
fn the_exit_leaves_the_section_of_a_live_guard_in_place() {
    let _l = lock();
    let (before_tx, before_rx) = mpsc::channel();
    let (held, over_while_held, after, over_after) = after_exit_keeping(
        move || {
            let guard = pin();
            before_tx.send(section()).expect("the test is gone");
            guard
        },
        |guard| {
            let held = section();
            let over_while_held = exit_over();
            drop(guard);
            (held, over_while_held, section(), exit_ended())
        },
    );
    let before = before_rx.recv_timeout(DEADLINE).expect("no first pin");
    assert!(
        before.active && before.pins == 1 && !before.late,
        "{before:?}"
    );
    assert_eq!(
        held,
        Section {
            late: true,
            ..before
        },
        "the exit changed the section of a guard that was still live"
    );
    assert!(
        !over_while_held,
        "the exit counted as over while a guard of the thread was live"
    );
    assert_eq!(
        after,
        Section {
            tid: None,
            era: 0,
            active: false,
            pins: 0,
            late: false,
            batch: 0,
        },
        "the drop of the last guard did not end the section and give its ID back"
    );
    assert!(over_after, "the exit was not over after the last guard");
}

/// A pin beside a guard that outlived the exit is nested in that guard's
/// section, whichever of the two drops first: the section ends at the last
/// drop.
///
/// Before the fix the later pin opened a section of its own after the exit,
/// and the drop of the older guard ended it under the newer one.
#[test]
#[cfg_attr(miri, ignore)] // multi-threaded: hits the intentional mixed-size DCAS, outside Miri's model
fn a_pin_beside_a_guard_that_outlived_the_exit_shares_its_section() {
    let _l = lock();
    for older_first in [true, false] {
        let (held, nested, one_left, after) = after_exit_keeping(pin, move |older| {
            let held = section();
            let newer = pin();
            let nested = section();
            let (first, last) = if older_first {
                (older, newer)
            } else {
                (newer, older)
            };
            drop(first);
            let one_left = section();
            drop(last);
            (held, nested, one_left, section())
        });
        assert!(held.active && held.late && held.pins == 1, "{held:?}");
        assert_eq!(
            nested,
            Section { pins: 2, ..held },
            "a pin beside the kept guard did not nest in its section (older first: {older_first})"
        );
        assert_eq!(
            one_left, held,
            "the first of the two drops ended the section (older first: {older_first})"
        );
        assert!(
            after.tid.is_none() && !after.late && after.pins == 0,
            "the last drop left the section: {after:?} (older first: {older_first})"
        );
    }
}

/// The exit submits what the thread retired though a guard of it is live:
/// no later drop may ever come, and the values would stay in a batch nobody
/// submits.
#[test]
#[cfg_attr(miri, ignore)] // multi-threaded: hits the intentional mixed-size DCAS, outside Miri's model
fn the_exit_submits_the_batch_of_a_thread_whose_guard_is_live() {
    let _l = lock();
    let live = Arc::new(AtomicUsize::new(0));
    let l = Arc::clone(&live);
    let (before_tx, before_rx) = mpsc::channel();
    let (held, after) = after_exit_keeping(
        move || {
            let guard = pin();
            Counted::retire_one(&l);
            Counted::retire_one(&l);
            before_tx.send(section()).expect("the test is gone");
            guard
        },
        |guard| {
            let held = section();
            drop(guard);
            (held, section())
        },
    );
    let before = before_rx.recv_timeout(DEADLINE).expect("no first pin");
    assert_eq!(before.batch, 2, "the two retires are in no batch");
    assert_eq!(
        held.batch, 0,
        "the exit left the thread's batch unsubmitted"
    );
    assert!(after.tid.is_none(), "the section did not end: {after:?}");
    assert_eq!(
        live.load(Ordering::SeqCst),
        0,
        "what the thread retired was not freed once its section ended"
    );
}

thread_local! {
    /// A guard a destructor reaches: put there by one, or taken by one.
    static STASH: RefCell<Option<Guard>> = const { RefCell::new(None) };
}

/// A value whose destructor pins and keeps the guard in `STASH`.
#[repr(C)]
struct KeepsAGuard {
    retired: RetiredNode,
}

impl Drop for KeepsAGuard {
    fn drop(&mut self) {
        STASH.with(|stash| *stash.borrow_mut() = Some(pin()));
    }
}

/// A value whose destructor drops the guard in `STASH` and says what the
/// thread's section is right after.
#[repr(C)]
struct DropsTheGuard {
    retired: RetiredNode,
    saw: Arc<Mutex<Option<Section>>>,
}

impl Drop for DropsTheGuard {
    fn drop(&mut self) {
        drop(STASH.with(|stash| stash.borrow_mut().take()));
        *self.saw.lock().unwrap_or_else(|e| e.into_inner()) = Some(section());
    }
}

/// On a fresh thread whose `STASH` outlives everything else: runs `before`
/// (the thread's first use of kovan), and `body` in a thread-local
/// destructor after kovan's exit, with `STASH` still there. Returns what
/// `body` returns.
fn after_exit_with_a_stash<R: Send + 'static>(
    before: impl FnOnce() + Send + 'static,
    body: impl FnOnce() -> R + Send + 'static,
) -> R {
    struct Late(Option<Box<dyn FnOnce()>>);
    impl Drop for Late {
        fn drop(&mut self) {
            if let Some(body) = self.0.take() {
                body();
            }
        }
    }
    thread_local! {
        static LATE: RefCell<Option<Late>> = const { RefCell::new(None) };
    }
    let (tx, rx) = mpsc::channel();
    let t = thread::spawn(move || {
        // Registered first, so destroyed last: after `LATE`, which is
        // destroyed after kovan's exit.
        STASH.with(|_| {});
        LATE.with(|late| {
            *late.borrow_mut() = Some(Late(Some(Box::new(move || {
                assert!(
                    with_handle(|handle| handle.exited.get()),
                    "the destructor ran before the thread's exit: the case is not reached"
                );
                let _ = tx.send(body());
            }))))
        });
        before();
    });
    join_within(t, "a thread whose stash outlives its exit");
    rx.recv_timeout(DEADLINE)
        .expect("the destructor after the exit reported nothing")
}

/// Runs `body` on a fresh thread whose handle owes its exit to a guard kept
/// in `STASH`, and returns what it returns. With `std` the guard is of a
/// section taken after the thread's exit. Without it no section comes after
/// an exit (the handle starts over), and the guard is one that was live when
/// the thread called its exit.
fn with_an_exit_owed_to_the_stash<R: Send + 'static>(
    body: impl FnOnce() -> R + Send + 'static,
) -> R {
    let stash = || STASH.with(|stash| *stash.borrow_mut() = Some(pin()));
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    return after_exit_with_a_stash(
        || drop(pin()),
        move || {
            stash();
            body()
        },
    );
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    return join_within(
        thread::spawn(move || {
            stash();
            crate::Local::exit();
            body()
        }),
        "a thread whose guard holds its exit up",
    );
}

/// A destructor the exit runs pins and keeps its guard: the exit gives no
/// ID back under it. The section stays as that pin made it, and the drop
/// of the guard runs the exit.
///
/// Before the fix the exit gave the ID back with the guard live and its
/// count at 1, so every later pin of the thread was taken for a nested one.
#[test]
#[cfg_attr(miri, ignore)] // multi-threaded: hits the intentional mixed-size DCAS, outside Miri's model
fn a_guard_a_destructor_of_the_exit_keeps_holds_its_section() {
    let _l = lock();
    let (kept, after, over) = after_exit_with_a_stash(
        || {
            drop(pin());
            let value = Box::into_raw(Box::new(KeepsAGuard {
                retired: RetiredNode::new(),
            }));
            // SAFETY: never shared, a `RetiredNode` first, retired once.
            unsafe { retire(value) };
        },
        || {
            let kept = section();
            drop(STASH.with(|stash| stash.borrow_mut().take()));
            (kept, section(), exit_ended())
        },
    );
    assert!(
        kept.tid.is_some() && kept.active && kept.pins == 1 && kept.late,
        "the exit did not keep the section of the guard its destructor holds: {kept:?}"
    );
    assert!(
        after.tid.is_none() && after.pins == 0 && !after.late && over,
        "the drop of the kept guard did not run the exit: {after:?}"
    );
}

/// A destructor that drops the thread's last guard inside a flush, on a
/// handle that owes its exit: the flush goes on with the thread's ID, and
/// the exit runs when the flush is done.
///
/// Before the fix the exit ran inside the destructor and gave the ID back
/// under the flush that was still running with it.
#[test]
#[cfg_attr(miri, ignore)] // multi-threaded: hits the intentional mixed-size DCAS, outside Miri's model
fn a_last_guard_dropped_inside_a_flush_leaves_the_exit_to_its_end() {
    let _l = lock();
    let saw = Arc::new(Mutex::new(None));
    let s = Arc::clone(&saw);
    // The section that holds the exit up has its guard where a destructor
    // reaches it.
    let (held, after) = with_an_exit_owed_to_the_stash(move || {
        let held = section();
        // The thread's first retire moves the epoch on, and its flush
        // puts it in the section's own slot. The value made after that
        // is born after the section's era, no slot holds it, and the
        // second flush frees it at once.
        let live = Arc::new(AtomicUsize::new(0));
        Counted::retire_one(&live);
        flush();
        let value = Box::into_raw(Box::new(DropsTheGuard {
            retired: RetiredNode::new(),
            saw: s,
        }));
        // SAFETY: never shared, a `RetiredNode` first, retired once.
        unsafe { retire(value) };
        flush();
        (held, section())
    });
    let inside = saw
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .expect("the flush did not free the value whose destructor drops the guard");
    assert!(held.late && held.pins == 1, "{held:?}");
    assert!(
        !inside.active && inside.pins == 0,
        "the destructor's drop did not leave the slot: {inside:?}"
    );
    assert_eq!(
        (inside.tid, inside.late),
        (held.tid, true),
        "the exit ran inside the flush, under the frames that use the thread's ID"
    );
    assert!(
        after.tid.is_none() && !after.late && after.pins == 0,
        "the flush did not run the owed exit at its end: {after:?}"
    );
}

/// The same inside a retire: the 64th retire submits a batch no slot
/// holds, frees it, and one of its destructors drops the thread's last
/// guard. The retire runs the owed exit when it is done.
#[test]
#[cfg_attr(miri, ignore)] // multi-threaded: hits the intentional mixed-size DCAS, outside Miri's model
fn a_last_guard_dropped_inside_a_retire_leaves_the_exit_to_its_end() {
    let _l = lock();
    let saw = Arc::new(Mutex::new(None));
    let s = Arc::clone(&saw);
    let live = Arc::new(AtomicUsize::new(0));
    let l = Arc::clone(&live);
    let (held, after) = with_an_exit_owed_to_the_stash(move || {
        let held = section();
        // As above: the epoch moves on, so what is made from here is
        // born after the section's era.
        Counted::retire_one(&l);
        flush();
        let value = Box::into_raw(Box::new(DropsTheGuard {
            retired: RetiredNode::new(),
            saw: s,
        }));
        // SAFETY: never shared, a `RetiredNode` first, retired once.
        unsafe { retire(value) };
        for _ in 1..crate::slot::RETIRE_FREQ {
            Counted::retire_one(&l);
        }
        (held, section())
    });
    let inside = saw
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .expect("the 64th retire did not free the value whose destructor drops the guard");
    assert!(held.late && held.pins == 1, "{held:?}");
    assert_eq!(
        (inside.tid, inside.late, inside.pins),
        (held.tid, true, 0),
        "the exit ran inside the retire, under the frames that use the thread's ID"
    );
    assert!(
        after.tid.is_none() && !after.late && after.pins == 0 && after.batch == 0,
        "the retire did not run the owed exit at its end: {after:?}"
    );
    assert_eq!(
        live.load(Ordering::SeqCst),
        0,
        "what the section retired was not freed by its exit"
    );
}
