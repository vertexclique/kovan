//! Without `std` a thread's exit is a call the thread makes (`Local::exit`):
//! it gives the thread's ID back and frees what the thread retired, leaves a
//! live guard's section in place, and is left alone inside a reclamation.
//! Once it has ended the handle is as a new one: the `Local` may serve the
//! next thread.
//!
//! Each test runs on a fresh thread, whose own exit (the thread-local of
//! `tests/support/local.rs`) gives back what the test left.

use super::{Counted, lock, slot_inactive, with_handle};
use crate::guard::{Local, flush, pin, retire};
use crate::retired::RetiredNode;
use std::boxed::Box;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

/// What this thread's handle holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct State {
    tid: Option<usize>,
    pins: usize,
    late: bool,
    exited: bool,
    batch: usize,
    claims: usize,
}

fn state() -> State {
    with_handle(|handle| State {
        tid: handle.tid.get(),
        pins: handle.pin_count.get(),
        late: handle.late.get(),
        exited: handle.exited.get(),
        batch: handle.batch_count.get(),
        claims: handle.claims.get(),
    })
}

/// Runs `body` on a fresh thread, with the tests serialized.
fn on_thread(body: impl FnOnce() + Send + 'static) {
    let _serial = lock();
    thread::spawn(body).join().unwrap();
}

fn live() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

#[test]
fn an_exit_gives_the_id_back_and_frees_what_the_thread_retired() {
    on_thread(|| {
        let live = live();
        drop(pin());
        let tid = state().tid.expect("a pin claims an ID");
        Counted::retire_one(&live);
        assert_eq!(live.load(Ordering::SeqCst), 1, "one retire fills no batch");
        assert_eq!(state().batch, 1);

        Local::exit();

        assert_eq!(live.load(Ordering::SeqCst), 0, "the exit frees the batch");
        assert_eq!(
            state(),
            State {
                tid: None,
                pins: 0,
                late: false,
                exited: false,
                batch: 0,
                claims: 1
            }
        );
        assert!(slot_inactive(tid));
    });
}

/// A `Local` after its exit is as a new one: the next pin claims an ID and
/// keeps it, a retire joins the thread's batch, and the next exit gives both
/// back. Left as after an exit (as a `std` thread's handle is while its
/// thread-locals are destroyed), a task given this `Local` would claim an ID
/// at every pin and submit every retire alone.
#[test]
fn a_local_starts_over_after_its_exit() {
    on_thread(|| {
        let live = live();
        drop(pin());
        Local::exit();

        drop(pin());
        let again = state();
        let tid = again
            .tid
            .expect("a pin after the exit claims an ID and keeps it");
        assert_eq!(
            again,
            State {
                tid: Some(tid),
                pins: 0,
                late: false,
                exited: false,
                batch: 0,
                claims: 2
            }
        );
        drop(pin());
        assert_eq!(state(), again, "a second pin claimed again");

        Counted::retire_one(&live);
        assert_eq!(live.load(Ordering::SeqCst), 1, "one retire fills no batch");
        assert_eq!(state().batch, 1);

        Local::exit();

        assert_eq!(live.load(Ordering::SeqCst), 0, "the exit frees the batch");
        assert_eq!(
            state(),
            State {
                tid: None,
                pins: 0,
                late: false,
                exited: false,
                batch: 0,
                claims: 2
            }
        );
        assert!(slot_inactive(tid));
    });
}

#[test]
fn a_guard_live_at_the_exit_keeps_its_section() {
    on_thread(|| {
        let guard = pin();
        let tid = state().tid.expect("a pin claims an ID");

        Local::exit();

        let held = state();
        assert_eq!(held.tid, Some(tid), "the ID stays with the live section");
        assert!(held.late && held.exited && held.pins == 1);
        assert!(!slot_inactive(tid), "the section's slot stays active");

        drop(guard);

        let over = state();
        assert!(over.tid.is_none() && !over.late && !over.exited && over.pins == 0);
        assert!(slot_inactive(tid));
    });
}

#[test]
fn an_exit_with_nothing_to_give_back_changes_nothing() {
    on_thread(|| {
        // Before the thread's first kovan call.
        Local::exit();
        let new = State {
            tid: None,
            pins: 0,
            late: false,
            exited: false,
            batch: 0,
            claims: 0,
        };
        assert_eq!(state(), new);

        // After an exit.
        drop(pin());
        Local::exit();
        let after_first = state();
        Local::exit();
        assert_eq!(state(), after_first);
    });
}

/// While a live guard holds the exit up, a second call does nothing: a retire
/// under that guard waits for the guard's drop, where the exit ends.
#[test]
fn a_second_exit_under_the_guard_that_holds_the_first_up_does_nothing() {
    on_thread(|| {
        let live = live();
        let guard = pin();
        Local::exit();
        Counted::retire_one(&live);
        let under = state();
        assert!(under.late && under.exited && under.batch == 1, "{under:?}");

        Local::exit();

        assert_eq!(state(), under);
        assert_eq!(live.load(Ordering::SeqCst), 1);
        drop(guard);
        assert_eq!(live.load(Ordering::SeqCst), 0);
        let over = state();
        assert!(over.tid.is_none() && !over.late && !over.exited, "{over:?}");
    });
}

/// A value whose destructor calls `Local::exit`, and records what the
/// handle held before and after the call.
#[repr(C)]
struct Exits {
    retired: RetiredNode,
    seen: Arc<std::sync::Mutex<Vec<(State, State)>>>,
}

impl Drop for Exits {
    fn drop(&mut self) {
        let before = state();
        Local::exit();
        self.seen.lock().unwrap().push((before, state()));
    }
}

fn retire_exits(seen: &Arc<std::sync::Mutex<Vec<(State, State)>>>) {
    let node = Box::into_raw(Box::new(Exits {
        retired: RetiredNode::new(),
        seen: Arc::clone(seen),
    }));
    // SAFETY: never shared, a `RetiredNode` first, retired once.
    unsafe { retire(node) };
}

#[test]
fn an_exit_called_while_kovan_frees_a_value_does_nothing() {
    on_thread(|| {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        drop(pin());
        let tid = state().tid;
        retire_exits(&seen);

        flush();

        let seen = seen.lock().unwrap();
        let (before, after) = seen.first().expect("the flush frees the value");
        assert_eq!(before, after, "the call changed the handle");
        assert!(!after.exited);
        assert_eq!(state().tid, tid, "the thread keeps its ID");
        assert!(!state().exited);

        // The thread's own call still runs the exit.
        Local::exit();
        assert!(state().tid.is_none() && state().batch == 0);
        assert!(tid.is_some_and(slot_inactive));
    });
}

#[test]
fn an_exit_called_by_a_destructor_of_the_exit_does_nothing() {
    on_thread(|| {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        drop(pin());
        let tid = state().tid.expect("a pin claims an ID");
        retire_exits(&seen);

        Local::exit();

        let seen = seen.lock().unwrap();
        let (before, after) = seen.first().expect("the exit frees the value");
        assert_eq!(before, after, "the call changed the handle");
        assert_eq!(after.tid, Some(tid), "the exit still holds its ID there");
        assert!(state().tid.is_none() && !state().late);
        assert!(slot_inactive(tid));
    });
}

/// The test support counts a thread's waits, which is what the other kovan
/// crates' tests read to see that their waits reach the function named
/// after `yield:`.
#[test]
fn the_test_support_counts_this_threads_waits() {
    on_thread(|| {
        assert_eq!(crate::test_local::yields(), 0);
        crate::yield_now();
        crate::yield_now();
        assert_eq!(crate::test_local::yields(), 2);
        thread::spawn(|| assert_eq!(crate::test_local::yields(), 0))
            .join()
            .expect("the other thread");
    });
}
