//! What a transaction holds is let go of in one order at its end, whichever way it ends:
//! a failed commit drops its commit hooks and the values it would have stored before its
//! rollback hooks run, and the transaction is gone before the answer of its closure is
//! dropped, also when a commit hook panics.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_stm::Stm;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

type Log = Arc<Mutex<Vec<&'static str>>>;

/// Writes its name to the log when dropped.
struct Note(&'static str, Log);

impl Drop for Note {
    fn drop(&mut self) {
        self.1.lock().unwrap().push(self.0);
    }
}

#[test]
fn a_failed_commit_drops_its_writes_then_runs_its_rollback_hooks_then_drops_its_answer() {
    let stm = Stm::new();
    let var = stm.tvar(None::<Arc<Note>>);
    let log = Log::default();
    let mut attempts = 0;
    let answer = stm.atomically(|tx| {
        attempts += 1;
        if attempts > 1 {
            return Ok(None);
        }
        tx.load(&var)?;
        // Another commit of the variable after this transaction read it: its commit fails.
        stm.atomically(|other| other.store(&var, None));
        let on_commit = Note("commit hook", log.clone());
        tx.on_commit(move || drop(on_commit));
        let (ran, on_rollback) = (log.clone(), Note("rollback hook", log.clone()));
        tx.on_rollback(move || {
            ran.lock().unwrap().push("rollback hook ran");
            drop(on_rollback);
        });
        tx.store(&var, Some(Arc::new(Note("stored value", log.clone()))))?;
        Ok(Some(Note("answer", log.clone())))
    });
    assert!(answer.is_none(), "the second attempt answers nothing");
    assert_eq!(attempts, 2);
    assert_eq!(
        *log.lock().unwrap(),
        [
            "commit hook",
            "stored value",
            "rollback hook ran",
            "rollback hook",
            "answer"
        ]
    );
}

/// A transaction whose commit hook panics; `store` makes it a commit of one variable.
fn a_commit_hook_panics(store: bool) {
    let stm = Stm::new();
    let var = stm.tvar(0);
    let log = Log::default();
    let caught = catch_unwind(AssertUnwindSafe(|| {
        stm.atomically(|tx| {
            if store {
                tx.store(&var, 1)?;
            }
            // Never run: the transaction commits. Dropped with the transaction.
            let on_rollback = Note("rollback hook", log.clone());
            tx.on_rollback(move || drop(on_rollback));
            tx.on_commit(|| panic!("a commit hook that panics"));
            Ok(Note("answer", log.clone()))
        })
    }));
    assert!(caught.is_err(), "the panic of the hook reaches the caller");
    assert_eq!(
        *log.lock().unwrap(),
        ["rollback hook", "answer"],
        "store: {store}"
    );
    assert_eq!(stm.atomically(|tx| tx.load(&var)), i32::from(store));
}

#[test]
fn a_commit_hook_that_panics_drops_the_transaction_before_its_answer() {
    a_commit_hook_panics(false);
    a_commit_hook_panics(true);
}
