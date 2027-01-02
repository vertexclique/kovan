//! Controls for the reproductions that hand out every thread ID (D-1, D-4): the same setting
//! with no caught panic. A guard holds the value it loaded and its drop frees it, and a flush
//! frees what the thread retired, so the IDs handed out for good hold nothing back there.

mod common;

use common::{Node, cell, hand_out_every_id, replace_retire_flush};
use kovan::{flush, pin, retire};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn with_every_id_handed_out_a_guard_and_a_flush_do_what_they_document() {
    let holders = hand_out_every_id(2);
    // Two IDs are free again: one for this thread, one for the thread that retires.
    holders.release();

    // A guard, on a thread whose first pin did not panic.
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

    // A flush, on a thread whose flushes did not panic.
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
