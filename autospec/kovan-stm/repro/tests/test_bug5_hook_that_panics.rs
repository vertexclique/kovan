//! STM-5: a commit hook that panics takes the hooks after it with it. The transaction has
//! committed, those hooks are dropped without having run, and the caller gets a panic in place
//! of the result.
//!
//! What a caller can expect: `Transaction::on_commit`: "Schedule a side-effect (I/O) to run ONLY
//! if the transaction commits successfully." This one did.

mod common;

use kovan_stm::Stm;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn every_commit_hook_of_a_transaction_that_committed_runs() {
    let stm = Stm::new();
    let x = stm.tvar(0);
    let ran = Arc::new(AtomicBool::new(false));
    let returned = catch_unwind(AssertUnwindSafe(|| {
        stm.atomically(|tx| {
            tx.on_commit(|| panic!("the first hook panicked"));
            let ran = ran.clone();
            tx.on_commit(move || ran.store(true, Ordering::SeqCst));
            tx.store(&x, 1)
        })
    }));
    assert_eq!(stm.atomically(|tx| tx.load(&x)), 1, "not committed");
    println!("committed; atomically returned: {}", returned.is_ok());
    assert!(
        ran.load(Ordering::SeqCst),
        "the transaction committed and its second hook never ran"
    );
}
