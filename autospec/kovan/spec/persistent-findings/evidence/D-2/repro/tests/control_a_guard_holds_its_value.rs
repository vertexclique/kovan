//! Controls for the reproductions beside this file: the same steps on the paths kovan
//! documents hold the value, so a freed flag in a reproduction is the defect and not the
//! harness.

mod common;

use common::{Node, after_exit, cell, replace_retire_flush, serial};
use kovan::{flush, pin, retire};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn a_guard_holds_the_value_it_loaded_and_its_drop_frees_it() {
    let _serial = serial();
    let (atomic, freed) = cell();
    let guard = pin();
    let _shared = atomic.load(Ordering::SeqCst, &guard);
    replace_retire_flush(&atomic);
    assert!(
        !freed.load(Ordering::SeqCst),
        "the value was freed under the guard that loaded it"
    );
    drop(guard);
    assert!(
        freed.load(Ordering::SeqCst),
        "the value outlived the guard that held it"
    );
}

#[test]
fn a_pin_after_the_exit_holds_the_value_it_loaded() {
    let _serial = serial();
    let (atomic, freed) = cell();
    let freed_under_guard = after_exit(
        || {
            drop(pin());
            None
        },
        {
            let (atomic, freed) = (atomic.clone(), freed.clone());
            move |_| {
                let late = pin();
                let _shared = atomic.load(Ordering::SeqCst, &late);
                replace_retire_flush(&atomic);
                freed.load(Ordering::SeqCst)
            }
        },
    );
    assert!(
        !freed_under_guard,
        "the value was freed under the guard of a section after the exit"
    );
    assert!(
        freed.load(Ordering::SeqCst),
        "the value outlived the section"
    );
}

#[test]
fn a_flush_frees_what_a_thread_that_never_pinned_retired() {
    let _serial = serial();
    let freed = Arc::new(AtomicBool::new(false));
    let node = Node::boxed(&freed);
    // SAFETY: the value was never shared, has a `RetiredNode` first, is retired once.
    unsafe { retire(node) };
    flush();
    assert!(
        freed.load(Ordering::SeqCst),
        "flush returned and the thread still holds the value it retired"
    );
}
