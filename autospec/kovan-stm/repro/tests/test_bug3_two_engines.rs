//! STM-3: a variable's version is compared with the clock of whatever engine runs the
//! transaction, and two engines' clocks have nothing to do with each other. Nothing in the
//! types, at run time or in the documentation keeps a variable to one engine: `Stm::new` is
//! public beside the global `STM`, `TVar::new` takes no engine, and `Stm::tvar`, "managed by this
//! STM", returns the same type.
//!
//! What a caller can expect: `TVar` says "Concurrent access is safe and managed by the STM".

mod common;

use common::{PATIENCE, within};
use kovan_stm::{Stm, TVar};
use std::thread;

/// `other` runs on a thread of its own, from its start to its end, in the middle of the first
/// run of a closure that calls `pause`.
fn pause(first: &mut bool, other: impl FnOnce() + Send) {
    if std::mem::take(first) {
        thread::scope(|s| s.spawn(other).join()).expect("the other thread panicked");
    }
}

#[test]
fn a_transaction_that_runs_alone_commits() {
    let (ours, theirs) = (Stm::new(), Stm::new());
    let x = TVar::new(0);
    theirs.atomically(|tx| tx.store(&x, 1));
    // From here on nothing else runs.
    let read = within(PATIENCE, &ours, |tx| tx.load(&x));
    if let Err(stuck) = &read {
        println!("the only transaction gave up after {} attempts", stuck.0);
    }
    assert!(
        read.is_ok(),
        "a transaction with nobody beside it never commits"
    );
}

#[test]
fn a_store_is_not_lost() {
    let (ours, theirs) = (Stm::new(), Stm::new());
    let x = TVar::new(0);
    ours.atomically(|tx| tx.store(&x, 1));
    let mut first = true;
    ours.atomically(|tx| {
        let n = tx.load(&x)?;
        pause(&mut first, || theirs.atomically(|tx| tx.store(&x, 100)));
        tx.store(&x, n + 1)
    });
    let x = ours.atomically(|tx| tx.load(&x));
    // The store came first and was added to, or it came last.
    assert!(
        x == 101 || x == 100,
        "1, then +1 beside a store of 100: {x}"
    );
}

#[test]
fn a_transaction_reads_one_state() {
    let (ours, theirs) = (Stm::new(), Stm::new());
    let (a, b) = (TVar::new(0), TVar::new(0));
    // Our clock moves, with a variable nobody else uses.
    let own = TVar::new(0);
    ours.atomically(|tx| tx.store(&own, 1));
    let mut first = true;
    let seen = ours.atomically(|tx| {
        let one = tx.load(&a)?;
        pause(&mut first, || {
            theirs.atomically(|tx| {
                tx.store(&a, 1)?;
                tx.store(&b, 1)
            })
        });
        Ok((one, tx.load(&b)?))
    });
    assert!(
        seen == (0, 0) || seen == (1, 1),
        "two variables stored together, read by a transaction that committed: {seen:?}"
    );
}

/// The same with nothing running beside it: one thread, on which the other engine's
/// transaction runs from its start to its end between the two loads.
#[test]
fn a_transaction_reads_one_state_on_one_thread() {
    let (ours, theirs) = (Stm::new(), Stm::new());
    let (a, b, own) = (TVar::new(0), TVar::new(0), TVar::new(0));
    ours.atomically(|tx| tx.store(&own, 1));
    let mut first = true;
    let seen = ours.atomically(|tx| {
        let one = tx.load(&a)?;
        if std::mem::take(&mut first) {
            theirs.atomically(|tx| {
                tx.store(&a, 1)?;
                tx.store(&b, 1)
            });
        }
        Ok((one, tx.load(&b)?))
    });
    assert!(
        seen == (0, 0) || seen == (1, 1),
        "two variables stored together, read on the same thread by a transaction that committed: {seen:?}"
    );
}
