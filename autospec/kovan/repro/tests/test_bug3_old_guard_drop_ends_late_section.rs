//! D-3: the drop of a guard that outlived the thread's exit ended the critical section of
//! another guard, taken after the exit and still live.
//!
//! `kovan::Guard`: a pin after the thread's exit: "its guard protects what it loads as any
//! other does", and the section ends "when its last guard drops".

mod common;

use common::{after_exit, cell, replace_retire_flush};
use kovan::pin;
use std::sync::atomic::Ordering;

#[test]
fn a_section_after_the_exit_outlives_the_drop_of_a_guard_from_before_it() {
    let (atomic, freed) = cell();
    let freed_under_guard = after_exit(
        // The thread's first pin; its guard is kept past the exit.
        || Some(pin()),
        {
            let (atomic, freed) = (atomic.clone(), freed.clone());
            move |kept| {
                let late = pin();
                let _shared = atomic.load(Ordering::SeqCst, &late);
                // The guard from before the exit is dropped; `late` is still live.
                drop(kept.expect("the guard was kept"));
                replace_retire_flush(&atomic);
                let freed_under_guard = freed.load(Ordering::SeqCst);
                drop(late);
                freed_under_guard
            }
        },
    );
    assert!(
        !freed_under_guard,
        "the value was freed while the guard that loaded it was live"
    );
}
