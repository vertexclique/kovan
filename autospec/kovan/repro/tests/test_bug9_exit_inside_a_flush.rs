//! D-9: a thread pins after its exit and flushes, and a destructor that the flush runs drops
//! that guard, the thread's last. The drop ran the thread's exit there and then, so the
//! thread's ID was given back while its flush was still at work with it.
//!
//! With every other thread ID in use, a pin on another thread finds one exactly when the
//! flushing thread has given its own back. That state is all this shows: what the flush does
//! with the ID after it, helping another thread's load in the slots of that ID, was not
//! brought to a visible effect.

mod common;

use common::{Holders, MAX_IDS, Node, after_exit, keep_ids, serial};
use kovan::{Guard, RetiredNode, flush, pin, retire};
use std::panic::catch_unwind;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Once, mpsc};
use std::thread;

static ONE_ID_LEFT: Once = Once::new();

/// Hands out every thread ID but one, for the rest of the process.
fn leave_one_id() {
    ONE_ID_LEFT.call_once(|| {
        let holders = Holders::hold(1);
        keep_ids(MAX_IDS - 2);
        holders.advance_epoch();
        std::mem::forget(holders);
    });
}

/// Whether a pin on another thread finds a thread ID.
fn a_pin_elsewhere_finds_an_id() -> bool {
    thread::spawn(|| catch_unwind(|| drop(pin())).is_ok())
        .join()
        .expect("the pin's panic was not caught")
}

/// A value that owns a guard of the thread that frees it. Its destructor drops the guard and
/// then tells whether another thread finds an ID.
#[repr(C)]
struct OwnsAGuard {
    retired: RetiredNode,
    guard: Option<Guard>,
    saw: mpsc::Sender<bool>,
}

impl Drop for OwnsAGuard {
    fn drop(&mut self) {
        drop(self.guard.take());
        let _ = self.saw.send(a_pin_elsewhere_finds_an_id());
    }
}

/// Whether another thread gets the ID of a flush while the flush runs, once a destructor the
/// flush runs has dropped a guard of its thread: the last one, or one of two.
fn id_of_a_flush_goes_to_another_thread(last: bool) -> bool {
    leave_one_id();
    let inside = after_exit(
        || {
            drop(pin());
            None
        },
        move |_| {
            let other = (!last).then(pin);
            let guard = pin();
            // The epoch moves on, so the value made after this is born after the section's
            // reservation, which does not hold it: the second flush frees it, on this thread.
            // SAFETY: never shared, a `RetiredNode` first, retired once.
            unsafe { retire(Node::boxed(&Arc::new(AtomicBool::new(false)))) };
            flush();
            let (saw_tx, saw_rx) = mpsc::channel();
            let value = Box::into_raw(Box::new(OwnsAGuard {
                retired: RetiredNode::new(),
                guard: Some(guard),
                saw: saw_tx,
            }));
            // SAFETY: as above.
            unsafe { retire(value) };
            flush();
            let inside = saw_rx.try_recv().ok();
            drop(other);
            inside
        },
    );
    assert!(
        a_pin_elsewhere_finds_an_id(),
        "the thread did not give its ID back"
    );
    inside.expect("the flush did not free the value that owns the guard: the case was not reached")
}

#[test]
fn a_flush_keeps_its_thread_id_when_a_destructor_drops_the_last_guard() {
    let _serial = serial();
    assert!(
        !id_of_a_flush_goes_to_another_thread(true),
        "another thread got the ID of a flush that was still running"
    );
}

/// The control: the same with another guard of the thread live, so the destructor's drop ends
/// no section.
#[test]
fn control_with_another_guard_of_the_thread() {
    let _serial = serial();
    assert!(
        !id_of_a_flush_goes_to_another_thread(false),
        "another thread got the ID of a flush that was still running"
    );
}
