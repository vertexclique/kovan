//! STM-4: `atomically` called inside a closure runs a transaction of its own, at once, whatever
//! becomes of the outer one. When it stores to a variable the outer transaction reads, the
//! outer one finds it changed and starts again, which runs the inner one again: it never
//! commits, and the inner transaction's effect is applied once for each attempt.
//!
//! What a caller can expect: the documentation says nothing of a transaction inside a closure.
//! A call that cannot succeed should at least not repeat its effects for good.

mod common;

use common::{PATIENCE, within};
use kovan_stm::{Stm, TVar};

/// A helper that is right on its own: one more call, counted in a transaction.
fn count_call(stm: &Stm, calls: &TVar<u64>) {
    stm.atomically(|tx| {
        let n = tx.load(calls)?;
        tx.store(calls, n + 1)
    });
}

#[test]
fn a_transaction_that_calls_a_helper_with_a_transaction_commits() {
    let stm = Stm::new();
    let (calls, report) = (stm.tvar(0), stm.tvar(0));
    let done = within(PATIENCE, &stm, |tx| {
        let before = tx.load(&calls)?;
        count_call(&stm, &calls);
        tx.store(&report, before)
    });
    let counted = stm.atomically(|tx| tx.load(&calls));
    if let Err(stuck) = &done {
        println!(
            "the outer transaction gave up after {} attempts, nobody beside it; calls counted: {counted}",
            stuck.0
        );
    }
    assert_eq!(
        (done.is_ok(), counted == 1),
        (true, true),
        "(the outer transaction committed, one call was counted)"
    );
}
