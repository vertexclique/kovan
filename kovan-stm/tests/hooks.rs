//! A commit or rollback hook that panics does not stop the hooks after it: each runs once,
//! and then the panic goes on.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_stm::{Stm, StmError, Transaction};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

const HOOKS: usize = 3;

/// The transaction each test runs: it registers its hooks and ends.
#[derive(Clone, Copy, Debug)]
enum End {
    /// Commits without a store.
    ReadOnly,
    /// Commits a store.
    Stored,
    /// Rolls back on a user error.
    RolledBack,
}

/// Registers three hooks, the one at `panics` panicking, and checks that each ran once and
/// that the caller got the panic.
fn each_hook_runs_once(end: End, panics: usize) {
    let stm = Stm::new();
    let var = stm.tvar(0);
    let ran = Arc::new(Mutex::new(Vec::new()));
    let register = |tx: &mut Transaction| {
        for i in 0..HOOKS {
            let ran = ran.clone();
            let hook = move || {
                ran.lock().unwrap().push(i);
                if i == panics {
                    panic!("hook {i} panicked");
                }
            };
            match end {
                End::RolledBack => tx.on_rollback(hook),
                End::ReadOnly | End::Stored => tx.on_commit(hook),
            }
        }
    };
    let ended = catch_unwind(AssertUnwindSafe(|| {
        stm.try_atomically(|tx| {
            register(tx);
            match end {
                End::ReadOnly => tx.load(&var).map(drop),
                End::Stored => tx.store(&var, 1),
                End::RolledBack => Err(StmError::User("refused".into())),
            }
        })
    }));
    let payload = ended.expect_err("the hook's panic did not reach the caller");
    assert_eq!(
        payload.downcast_ref::<String>(),
        Some(&format!("hook {panics} panicked")),
        "{end:?}"
    );
    assert_eq!(*ran.lock().unwrap(), [0, 1, 2], "{end:?}, hook {panics}");
    let stored = i32::from(matches!(end, End::Stored));
    assert_eq!(stm.atomically(|tx| tx.load(&var)), stored, "{end:?}");
}

#[test]
fn commit_hooks_after_one_that_panics_run() {
    for panics in 0..HOOKS {
        each_hook_runs_once(End::ReadOnly, panics);
        each_hook_runs_once(End::Stored, panics);
    }
}

#[test]
fn rollback_hooks_after_one_that_panics_run() {
    for panics in 0..HOOKS {
        each_hook_runs_once(End::RolledBack, panics);
    }
}
