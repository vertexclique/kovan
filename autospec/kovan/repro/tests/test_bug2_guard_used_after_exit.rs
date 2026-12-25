//! D-2: a guard taken before the thread's exit and kept in a thread-local that is destroyed
//! after kovan's own still loaded there, and reserved nothing.
//!
//! `kovan::Guard`: "While a Guard exists, the thread's reservation slot is active and
//! publishes an epoch, protecting any `Shared<'g, T>` pointer loaded during this critical
//! section."

mod common;

use common::{after_exit, cell, replace_retire_flush};
use kovan::pin;
use std::sync::atomic::Ordering;

#[test]
fn a_guard_kept_past_the_exit_holds_the_value_it_loads() {
    let (atomic, freed) = cell();
    let freed_under_guard = after_exit(
        // The thread's first pin; its guard is kept past the exit.
        || Some(pin()),
        {
            let (atomic, freed) = (atomic.clone(), freed.clone());
            move |kept| {
                let guard = kept.expect("the guard was kept");
                let _shared = atomic.load(Ordering::SeqCst, &guard);
                replace_retire_flush(&atomic);
                let freed_under_guard = freed.load(Ordering::SeqCst);
                drop(guard);
                freed_under_guard
            }
        },
    );
    assert!(
        !freed_under_guard,
        "the value was freed while the guard that loaded it was live"
    );
}
