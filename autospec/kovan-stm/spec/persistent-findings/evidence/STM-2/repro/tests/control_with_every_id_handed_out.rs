//! Control for the second test of `test_bug2_panic_crosses_a_commit.rs`: every thread ID is handed
//! out there too, one is given back before the thread's first transaction, and so no pin and
//! no retire panics. The transaction commits, and the variable can be read.

mod common;

use common::{PATIENCE, hand_out_every_id, within};
use kovan_stm::Stm;
use std::thread;

#[test]
fn with_one_id_free_a_transaction_commits_and_leaves_no_lock() {
    let holder = hand_out_every_id();
    let stm = Stm::new();
    let x = stm.tvar(0);
    holder.release();
    // One ID for two threads: the first gives it back when it ends.
    thread::scope(|s| {
        s.spawn(|| stm.atomically(|tx| tx.store(&x, 1)))
            .join()
            .expect("the transaction panicked");
    });
    assert_eq!(within(PATIENCE, &stm, |tx| tx.load(&x)), Ok(1));
}
