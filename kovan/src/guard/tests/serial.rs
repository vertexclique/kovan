//! The lock that puts the tests of this module one after the other, their
//! threads' exits included.
//!
//! The IDs free at the moment decide which thread gets which, and a retire
//! places its batch in the slots in the order of their IDs. A thread gives
//! its ID back at the end of its exit, and the exit of the thread a test
//! itself runs on comes after the test has returned and let the lock go. A
//! test that began then could be handed that ID in the middle of what it
//! arranges: a lower ID than the thread it started first holds. So the lock
//! is the mutex and then a wait until every ID handed out is back.

use super::{Hold, eventually, join_within, own_tid, pinned_thread, with_handle};
use crate::stall::Step;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;

static LOCK: Mutex<()> = Mutex::new(());

/// Once a wait for the IDs ran to its deadline, an ID is out for good (a
/// test that failed can leave one): the tests after it look once and do not
/// wait in turn.
static LEFT_OUT: AtomicBool = AtomicBool::new(false);

/// Held from a test's first line to its last.
pub(super) fn lock() -> MutexGuard<'static, ()> {
    after_the_exits_before(&LOCK)
}

/// Takes `lock` once the threads of the tests that held it before are
/// through their exits. A test whose wait finds an ID still out fails: what
/// it would arrange is not what would run.
fn after_the_exits_before(lock: &'static Mutex<()>) -> MutexGuard<'static, ()> {
    let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let back = if LEFT_OUT.load(Ordering::SeqCst) {
        every_other_id_is_back()
    } else {
        eventually(every_other_id_is_back)
    };
    if !back {
        LEFT_OUT.store(true, Ordering::SeqCst);
    }
    assert!(back, "a thread of an earlier test still holds its ID");
    guard
}

/// Whether every thread ID handed out is back, apart from the calling
/// thread's own: no other thread that took one is alive or in its exit.
fn every_other_id_is_back() -> bool {
    let own = with_handle(|h| h.tid.get());
    let global = crate::slot::global();
    (0..global.max_threads()).all(|tid| Some(tid) == own || global.tid_is_released(tid))
}

/// A test that takes its lock while a thread of the test before it is in
/// its exit, its ID out, starts once that ID is back.
#[test]
#[cfg_attr(miri, ignore)] // multi-threaded: hits the intentional mixed-size DCAS, outside Miri's model
fn a_test_starts_once_the_threads_before_it_gave_their_ids_back() {
    let _l = lock();

    // Held in its exit, after leaving its slot: its ID is out. Not the lowest
    // one: a thread that took its ID before it gives that one back.
    let (first_done, first) = pinned_thread();
    let leaving = Hold::new();
    let exiting = {
        let leaving = leaving.clone();
        thread::spawn(move || {
            let tid = own_tid();
            leaving.arm(Step::Left, tid);
        })
    };
    leaving.reached("the exiting thread");
    first_done.release();
    join_within(first, "the first thread");
    assert!(
        !every_other_id_is_back(),
        "the ID of a thread held in its exit counts as back"
    );

    // The test after it, on a lock of its own.
    static NEXT: Mutex<()> = Mutex::new(());
    let (taking, started) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let next = {
        let (taking, started) = (Arc::clone(&taking), Arc::clone(&started));
        thread::spawn(move || {
            taking.store(true, Ordering::SeqCst);
            let _l = after_the_exits_before(&NEXT);
            started.store(true, Ordering::SeqCst);
        })
    };
    assert!(eventually(|| taking.load(Ordering::SeqCst)));
    // Nothing else holds `NEXT`: a lock that did not wait is through within
    // a few of these.
    for _ in 0..1_000 {
        thread::yield_now();
    }
    assert!(
        !started.load(Ordering::SeqCst),
        "a test started while a thread before it held its ID"
    );

    leaving.release();
    join_within(exiting, "the exiting thread");
    join_within(next, "the test after it");
    assert!(started.load(Ordering::SeqCst));
    assert!(every_other_id_is_back());

    // The ID of the thread that asks is its own to keep: a test that pins on
    // the thread it runs on holds one until that thread's exit.
    own_tid();
    assert!(
        every_other_id_is_back(),
        "the asking thread's own ID counts as out"
    );
}
