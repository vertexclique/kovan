//! D-8: a destructor that a thread's exit runs pins and never drops its guard. The exit gave
//! the thread's ID back all the same, and the pins the thread made after it, taken for nested
//! ones, reserved nothing.
//!
//! `kovan::Guard`: "While a Guard exists, the thread's reservation slot is active and
//! publishes an epoch, protecting any `Shared<'g, T>` pointer loaded during this critical
//! section."

mod common;

use common::{Holders, after_exit, cell, replace_retire_flush, serial};
use kovan::{RetiredNode, pin, retire};
use std::sync::atomic::Ordering;

/// A value whose destructor pins, and drops that guard or never does.
#[repr(C)]
struct Pins {
    retired: RetiredNode,
    forgets: bool,
}

impl Drop for Pins {
    fn drop(&mut self) {
        let guard = pin();
        if self.forgets {
            std::mem::forget(guard);
        }
    }
}

/// Whether the value a guard taken after the exit loaded is freed while that guard is live.
fn freed_under_a_guard_after_the_exit(forgets: bool) -> bool {
    let (atomic, freed) = cell();
    after_exit(
        move || {
            drop(pin());
            let value = Box::into_raw(Box::new(Pins {
                retired: RetiredNode::new(),
                forgets,
            }));
            // SAFETY: never shared, a `RetiredNode` first, retired once. The exit frees it.
            unsafe { retire(value) };
            None
        },
        move |_| {
            // Another thread takes the ID, if the exit gave it back.
            let holders = Holders::hold(1);
            let guard = pin();
            let _shared = atomic.load(Ordering::SeqCst, &guard);
            replace_retire_flush(&atomic);
            let freed_under_guard = freed.load(Ordering::SeqCst);
            drop(guard);
            holders.release();
            freed_under_guard
        },
    )
}

#[test]
fn a_pin_after_an_exit_whose_destructor_forgot_a_guard_holds_the_value_it_loaded() {
    let _serial = serial();
    assert!(
        !freed_under_a_guard_after_the_exit(true),
        "the value was freed while the guard that loaded it was live"
    );
}

/// The control: the same with a destructor that drops its guard.
#[test]
fn control_with_a_destructor_that_drops_its_guard() {
    let _serial = serial();
    assert!(
        !freed_under_a_guard_after_the_exit(false),
        "the value was freed while the guard that loaded it was live"
    );
}
