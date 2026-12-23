//! D-6: once every thread ID has been handed out, a claim panics while an ID is free.
//!
//! `alloc_tid` makes one pass over the released IDs and tries only the bits its own loads
//! saw (`kovan/src/slot.rs`). A claim that saw one released ID and loses it to another
//! thread never looks at an ID released after its load: with no ID left that was never
//! handed out, it panics, "exceeded maximum thread count", with an ID free.
//!
//! The claim is held between its load and its `fetch_and` by the stop that `patch.py`
//! adds to a private copy of the crate; nothing else of kovan is changed.

#[path = "../../tests/common/mod.rs"]
mod common;

use common::{DEADLINE, Holders, MAX_IDS, keep_ids, message};
use kovan::autospec_gate::STATE;
use kovan::pin;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Instant;

#[test]
fn a_claim_takes_the_id_that_is_free() {
    let _serial = common::serial();
    // Every ID is handed out: the two lowest to threads that give them back, the others
    // for good.
    let lower = Holders::hold(1);
    let higher = Holders::hold(1);
    keep_ids(MAX_IDS - 2);
    // The lower ID is free, the higher one is held.
    lower.release();
    // A thread claims an ID: it loads the word of released IDs, sees the lower one, and is
    // stopped before it takes it.
    STATE.store(1, Ordering::SeqCst);
    let claimer = thread::spawn(|| catch_unwind(AssertUnwindSafe(|| drop(pin()))));
    let deadline = Instant::now() + DEADLINE;
    while STATE.load(Ordering::SeqCst) != 2 {
        assert!(
            Instant::now() < deadline,
            "the claim did not reach its load"
        );
        thread::yield_now();
    }
    // The higher ID is released, and another thread takes the lower one.
    higher.release();
    let taker = Holders::hold(1);
    // The claim goes on, with the higher ID free.
    STATE.store(3, Ordering::SeqCst);
    let outcome = claimer.join().expect("the claimer's thread");
    // An ID is free: a thread that pins now gets it.
    let next = thread::spawn(|| catch_unwind(AssertUnwindSafe(|| drop(pin()))))
        .join()
        .expect("the next thread");
    taker.release();
    assert!(
        next.is_ok(),
        "no ID was free after all: the case was not reached"
    );
    if let Err(panic) = outcome {
        panic!(
            "a thread ID was free and the claim panicked: {}",
            message(panic)
        );
    }
}
