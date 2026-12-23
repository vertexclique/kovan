//! D-1: a thread whose first `pin()` panicked for want of a thread ID, and whose caller
//! caught the panic, gets guards that reserve nothing once IDs are free again.
//!
//! `kovan::Guard`: "While a Guard exists, the thread's reservation slot is active and
//! publishes an epoch, protecting any `Shared<'g, T>` pointer loaded during this critical
//! section."

mod common;

use common::{cell, hand_out_every_id, message, replace_retire_flush};
use kovan::pin;
use std::sync::atomic::Ordering;

#[test]
fn a_guard_taken_after_a_caught_id_panic_holds_the_value_it_loaded() {
    // Every ID is handed out; two come back when their threads exit.
    let holders = hand_out_every_id(2);
    let (atomic, freed) = cell();

    // This thread's first pin: no ID is left, and the caller catches the panic.
    let panic = std::panic::catch_unwind(|| drop(pin())).expect_err("an ID was left");
    let message = message(panic);
    assert!(
        message.contains("exceeded maximum thread count"),
        "another panic: {message}"
    );

    // Two IDs are free again: one for this thread, one for the thread that retires.
    holders.release();

    let guard = pin();
    let _shared = atomic.load(Ordering::SeqCst, &guard);
    replace_retire_flush(&atomic);
    let freed_under_guard = freed.load(Ordering::SeqCst);
    drop(guard);
    assert!(
        !freed_under_guard,
        "the value was freed while the guard that loaded it was live"
    );
}
