//! A commit checks every variable its transaction read: one it also writes under that
//! variable's lock, the others in a walk of the read set, which a transaction that wrote
//! all it read skips. A variable another commit wrote since runs the transaction again.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_stm::{Stm, TVar};
use std::thread;

/// Runs `other` on a thread of its own, from its start to its end, in the first run of the
/// closure that calls this.
fn pause(first: &mut bool, other: impl FnOnce() + Send) {
    if std::mem::take(first) {
        thread::scope(|s| s.spawn(other).join()).expect("the other thread panicked");
    }
}

#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_variable_read_and_not_written_is_checked() {
    let stm = Stm::new();
    let (x, y) = (TVar::new(0), TVar::new(0));
    let (mut first, mut runs) = (true, 0);
    stm.atomically(|tx| {
        runs += 1;
        let n = tx.load(&x)?;
        pause(&mut first, || stm.atomically(|tx| tx.store(&x, 1)));
        tx.store(&y, n + 10)
    });
    assert_eq!(
        runs, 2,
        "the commit kept a read another commit had replaced"
    );
    assert_eq!(stm.atomically(|tx| tx.load(&y)), 11);
}

/// One read is also written and one is not: the walk still looks at the second.
#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_variable_read_beside_one_read_and_written_is_checked() {
    let stm = Stm::new();
    let (x, y) = (TVar::new(1), TVar::new(0));
    let (mut first, mut runs) = (true, 0);
    stm.atomically(|tx| {
        runs += 1;
        let (a, b) = (tx.load(&x)?, tx.load(&y)?);
        pause(&mut first, || stm.atomically(|tx| tx.store(&y, 5)));
        tx.store(&x, a + b)
    });
    assert_eq!(
        runs, 2,
        "the commit kept a read another commit had replaced"
    );
    assert_eq!(stm.atomically(|tx| tx.load(&x)), 6);
}

/// Every read is also written, so the walk is skipped: the lock step alone finds the
/// variable another commit wrote, and with nothing written beside it the commit runs once.
#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_transaction_that_wrote_all_it_read_is_checked_under_its_locks() {
    let stm = Stm::new();
    let (x, y) = (TVar::new(0), TVar::new(0));
    let mut runs = 0;
    stm.atomically(|tx| {
        runs += 1;
        let (a, b) = (tx.load(&x)?, tx.load(&y)?);
        tx.store(&x, a + 1)?;
        tx.store(&y, b + 1)
    });
    assert_eq!(runs, 1);

    let (mut first, mut runs) = (true, 0);
    stm.atomically(|tx| {
        runs += 1;
        let (a, b) = (tx.load(&x)?, tx.load(&y)?);
        pause(&mut first, || stm.atomically(|tx| tx.store(&y, 7)));
        tx.store(&x, a + 1)?;
        tx.store(&y, b + 1)
    });
    assert_eq!(
        runs, 2,
        "the commit kept a read another commit had replaced"
    );
    let both = stm.atomically(|tx| Ok((tx.load(&x)?, tx.load(&y)?)));
    assert_eq!(both, (2, 8));
}
