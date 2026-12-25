//! A variable used through two engines: no store is lost, a transaction reads one state,
//! and a transaction that runs alone commits.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_stm::{Stm, StmError, TVar};
use std::thread;

/// Runs `other` on a thread of its own, from its start to its end, in the first run of the
/// closure that calls this.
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
    let mut attempts = 0;
    let read = ours.try_atomically(|tx| {
        attempts += 1;
        if attempts > 1 {
            return Err(StmError::User("retried with nothing beside it".into()));
        }
        tx.load(&x)
    });
    assert!(matches!(read, Ok(1)), "{read:?}");
}

#[test]
#[cfg_attr(miri, ignore)] // threads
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
    // The other store came first and was added to.
    assert_eq!(ours.atomically(|tx| tx.load(&x)), 101);
}

#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_transaction_reads_one_state() {
    let (ours, theirs) = (Stm::new(), Stm::new());
    let (a, b, own) = (TVar::new(0), TVar::new(0), TVar::new(0));
    // Our engine runs a commit of its own first.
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
    assert_eq!(seen, (1, 1));
}

/// The same on one thread: the other engine's transaction runs between the two loads.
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
    assert_eq!(seen, (1, 1));
}
