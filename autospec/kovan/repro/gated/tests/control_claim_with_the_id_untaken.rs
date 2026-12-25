//! Control of D-6: the same claim, stopped at the same place while the higher ID is
//! released, takes the ID it saw when no other thread takes it first. The stop alone
//! makes no claim panic.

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
fn a_stopped_claim_takes_the_id_it_saw() {
    let _serial = common::serial();
    let lower = Holders::hold(1);
    let higher = Holders::hold(1);
    keep_ids(MAX_IDS - 2);
    lower.release();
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
    higher.release();
    STATE.store(3, Ordering::SeqCst);
    let outcome = claimer.join().expect("the claimer's thread");
    if let Err(panic) = outcome {
        panic!("the claim panicked: {}", message(panic));
    }
}
