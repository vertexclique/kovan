//! With every thread ID in use, transactions end on a thread that holds none. Their end takes
//! them out of the active registry, which pins, so it panics there: they are marked as ended
//! instead, no watermark waits for them, and the registry's next walk takes them out. The
//! cases run in processes of their own (see `kovan/tests/support/no_id.rs`).

#![cfg(not(miri))]

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/no_id.rs"]
mod no_id;

use kovan_mvcc::{KovanMVCC, Txn};
use no_id::{
    Holder, assert_no_id_left, assert_said_no_id, hand_out_every_id, in_a_process_of_its_own,
    is_child, with_no_id,
};
use std::sync::Arc;

/// Transactions begun under the holder's ID, `end`ed on a thread with none: a reader, one
/// that buffered a write, and one that buffered a delete.
fn check(end: fn(Txn)) {
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    let holder = &holders[0];
    let db = Arc::new(holder.run(KovanMVCC::new));
    let begun = holder.run({
        let db = Arc::clone(&db);
        move || {
            let mut seed = db.begin();
            seed.write("kept", b"old".to_vec()).expect("buffered");
            seed.commit().expect("no rival");
            let (reader, mut writer, mut deleter) = (db.begin(), db.begin(), db.begin());
            assert_eq!(reader.read("kept").expect("no lock"), Some(b"old".to_vec()));
            writer.write("kept", b"lost".to_vec()).expect("buffered");
            deleter.delete("kept").expect("buffered");
            [reader, writer, deleter]
        }
    });
    let last_start = begun.iter().map(Txn::start_ts).max().expect("three");

    for txn in begun {
        assert_said_no_id(with_no_id(move || end(txn)), "the end of a transaction");
    }

    holder.run(move || {
        assert_eq!(db.active_txns().len(), 0, "no transaction is open");
        assert!(
            db.gc_watermark() > last_start,
            "a watermark waits for a transaction that ended"
        );
        // None of them took a lock or left a value.
        let mut next = db.begin();
        assert_eq!(next.read("kept").expect("no lock"), Some(b"old".to_vec()));
        next.write("kept", b"new".to_vec()).expect("buffered");
        next.commit().expect("no lock and no rival");
        assert_eq!(
            db.begin().read("kept").expect("no lock"),
            Some(b"new".to_vec())
        );
        assert_eq!(db.active_txns().len(), 0);
    });
    holders.into_iter().for_each(Holder::end);
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_transactions_dropped_with_no_id_left() {
    if is_child() {
        check(drop);
    }
}

/// The drop of an open transaction on a thread with no ID.
#[test]
fn a_transaction_dropped_without_a_thread_id_is_out_of_the_registry() {
    in_a_process_of_its_own("case_transactions_dropped_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_transactions_committed_with_no_id_left() {
    if is_child() {
        check(|txn| drop(txn.commit()));
    }
}

/// The commit of a transaction on a thread with no ID: its panic unwinds through the commit's
/// own rollback, which panics for the same reason, so it takes the build with `std`, which
/// catches that second panic (see the crate's "Without `std`").
#[test]
#[cfg(any(feature = "std", not(feature = "no-std")))]
fn a_transaction_committed_without_a_thread_id_is_out_of_the_registry() {
    in_a_process_of_its_own("case_transactions_committed_with_no_id_left");
}
