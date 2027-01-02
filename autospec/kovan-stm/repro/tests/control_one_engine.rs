//! Controls for STM-3: the schedules of `test_bug3_two_engines.rs` with one engine for every
//! transaction. Each gives a result that some order of the transactions explains.

mod common;

use common::{PATIENCE, within};
use kovan_stm::{Stm, TVar};
use std::thread;

fn pause(first: &mut bool, other: impl FnOnce() + Send) {
    if std::mem::take(first) {
        thread::scope(|s| s.spawn(other).join()).expect("the other thread panicked");
    }
}

#[test]
fn a_transaction_that_runs_alone_commits() {
    let stm = Stm::new();
    let x = TVar::new(0);
    stm.atomically(|tx| tx.store(&x, 1));
    let mut attempts = 0;
    let read = within(PATIENCE, &stm, |tx| {
        attempts += 1;
        tx.load(&x)
    });
    assert_eq!((read, attempts), (Ok(1), 1));
}

#[test]
fn a_store_is_not_lost() {
    let stm = Stm::new();
    let x = TVar::new(0);
    stm.atomically(|tx| tx.store(&x, 1));
    let mut first = true;
    stm.atomically(|tx| {
        let n = tx.load(&x)?;
        pause(&mut first, || stm.atomically(|tx| tx.store(&x, 100)));
        tx.store(&x, n + 1)
    });
    assert_eq!(stm.atomically(|tx| tx.load(&x)), 101);
}

#[test]
fn a_transaction_reads_one_state() {
    let stm = Stm::new();
    let (a, b, own) = (TVar::new(0), TVar::new(0), TVar::new(0));
    stm.atomically(|tx| tx.store(&own, 1));
    let mut first = true;
    let seen = stm.atomically(|tx| {
        let one = tx.load(&a)?;
        pause(&mut first, || {
            stm.atomically(|tx| {
                tx.store(&a, 1)?;
                tx.store(&b, 1)
            })
        });
        Ok((one, tx.load(&b)?))
    });
    assert_eq!(seen, (1, 1));
}

#[test]
fn a_transaction_reads_one_state_on_one_thread() {
    let stm = Stm::new();
    let (a, b, own) = (TVar::new(0), TVar::new(0), TVar::new(0));
    stm.atomically(|tx| tx.store(&own, 1));
    let mut first = true;
    let seen = stm.atomically(|tx| {
        let one = tx.load(&a)?;
        if std::mem::take(&mut first) {
            stm.atomically(|tx| {
                tx.store(&a, 1)?;
                tx.store(&b, 1)
            });
        }
        Ok((one, tx.load(&b)?))
    });
    assert_eq!(seen, (1, 1));
}
