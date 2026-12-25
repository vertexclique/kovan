//! Controls for STM-2, STM-4 and STM-5: what the crate does right at the same places. A closure
//! that panics or fails publishes nothing, leaves no lock and runs its rollback hooks; hooks run
//! in order with no variable locked; a transaction inside a closure that stays away from what the
//! outer one reads does not disturb it.

mod common;

use common::{PATIENCE, within};
use kovan_stm::{Stm, StmError};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

type Log = Arc<Mutex<Vec<&'static str>>>;

fn log(to: &Log, line: &'static str) {
    to.lock().expect("no test panics with the log").push(line);
}

#[test]
fn a_closure_that_panics_or_fails_leaves_no_trace() {
    let stm = Arc::new(Stm::new());
    let x = Arc::new(stm.tvar(1));
    for how in ["panic", "user error"] {
        let lines = Log::default();
        let ended = catch_unwind(AssertUnwindSafe(|| {
            stm.try_atomically(|tx| {
                let n = tx.load(&x)?;
                tx.store(&x, n + 1)?;
                let (stm, x, to) = (stm.clone(), x.clone(), lines.clone());
                // The hook reads the variable the transaction would have stored to.
                tx.on_rollback(move || {
                    if within(PATIENCE, &stm, |tx| tx.load(&x)) == Ok(1) {
                        log(&to, "rolled back");
                    }
                });
                let to = lines.clone();
                tx.on_commit(move || log(&to, "committed"));
                if how == "panic" {
                    panic!("the closure panicked");
                }
                Err::<(), _>(StmError::User("the closure failed".into()))
            })
        }));
        assert_eq!(ended.is_err(), how == "panic");
        assert_eq!(*lines.lock().expect("as above"), ["rolled back"], "{how}");
        // The value is as it was, and the next transaction commits at its first attempt.
        let mut attempts = 0;
        let read = within(PATIENCE, &stm, |tx| {
            attempts += 1;
            let n = tx.load(&x)?;
            tx.store(&x, n)?;
            Ok(n)
        });
        assert_eq!((read, attempts), (Ok(1), 1), "{how}");
    }
}

#[test]
fn commit_hooks_run_in_order_with_no_variable_locked() {
    let stm = Arc::new(Stm::new());
    let x = Arc::new(stm.tvar(0));
    let lines = Log::default();
    stm.atomically(|tx| {
        for line in ["first", "second"] {
            let (stm, x, to) = (stm.clone(), x.clone(), lines.clone());
            tx.on_commit(move || {
                let raised = within(PATIENCE, &stm, |tx| {
                    let n = tx.load(&x)?;
                    tx.store(&x, n + 1)
                });
                if raised.is_ok() {
                    log(&to, line);
                }
            });
        }
        tx.store(&x, 1)
    });
    assert_eq!(*lines.lock().expect("as above"), ["first", "second"]);
    assert_eq!(stm.atomically(|tx| tx.load(&x)), 3);
}

#[test]
fn a_transaction_in_a_closure_on_another_variable_does_not_disturb_the_outer_one() {
    let stm = Stm::new();
    let (calls, input, report) = (stm.tvar(0), stm.tvar(7), stm.tvar(0));
    let mut attempts = 0;
    let done = within(PATIENCE, &stm, |tx| {
        attempts += 1;
        let n = tx.load(&input)?;
        stm.atomically(|tx| {
            let n = tx.load(&calls)?;
            tx.store(&calls, n + 1)
        });
        tx.store(&report, n)
    });
    assert_eq!((done, attempts), (Ok(()), 1));
    let seen = stm.atomically(|tx| Ok((tx.load(&calls)?, tx.load(&report)?)));
    assert_eq!(seen, (1, 7));
}
