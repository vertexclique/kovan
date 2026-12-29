//! Controls: the steps of each reproduction beside this file without its trigger. They pass, so a
//! failure there is the defect and not the test.

mod common;

use common::one_of_each;
use kovan_mvcc::{KovanMVCC, LockInfo, LockTable, LockType, MvccError};
use kovan_mvcc_autospec_repro::*;
use std::sync::Arc;

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// D-1: the same transaction dropped instead of committed, and a commit whose timestamp is late
/// and arrives.
#[test]
fn control_1_a_dropped_and_a_slow_transaction_leave_the_key_usable() {
    let _serial = serial();
    let db = KovanMVCC::with_oracle(Arc::new(Remote::default()));
    put(&db, "k", "old").expect("no rival");
    let mut txn = db.begin();
    let start_ts = txn.start_ts();
    txn.write("k", b"new".to_vec()).expect("buffered");
    drop(txn);
    assert_eq!(get(&db, "k").expect("no lock").as_deref(), Some("old"));
    next_timestamp(|| std::thread::sleep(std::time::Duration::from_millis(1)));
    put(&db, "k", "next").expect("no rival");
    assert_eq!(get(&db, "k").expect("no lock").as_deref(), Some("next"));
    assert!(db.gc_watermark() > start_ts);
}

/// D-1, after the commit point: the same storage without a failure.
#[test]
fn control_1_a_transaction_of_two_keys_is_whole() {
    let _serial = serial();
    let db = on_a_device();
    let mut txn = db.begin();
    txn.write("a", b"new".to_vec()).expect("buffered");
    txn.write("b", b"new".to_vec()).expect("buffered");
    txn.commit().expect("no rival");
    assert_eq!(get(&db, "a").expect("no lock").as_deref(), Some("new"));
    assert_eq!(get(&db, "b").expect("no lock").as_deref(), Some("new"));
}

/// D-1, every point: the same two commits on the same storage without a failure.
#[test]
fn control_1_a_commit_without_a_failure_leaves_nothing() {
    let _serial = serial();
    for refused in [false, true] {
        let (at, left) = commit_failing_at(0, refused);
        assert!(at.is_none() && left.is_empty(), "{at:?} {left:?}");
    }
}

/// D-1, in `Drop`: the same storage without a failure.
#[test]
fn control_1_a_transaction_dropped_on_a_device_is_not_registered() {
    let _serial = serial();
    let db = on_a_device();
    let mut txn = db.begin();
    let start_ts = txn.start_ts();
    txn.write("k", b"new".to_vec()).expect("buffered");
    drop(txn);
    put(&db, "k", "v").expect("no rival");
    assert!(db.gc_watermark() > start_ts);
}

/// D-2: a transaction that began and was dropped.
#[test]
fn control_2_a_dropped_transaction_is_not_registered() {
    let _serial = serial();
    let db = KovanMVCC::with_oracle(Arc::new(Remote::default()));
    put(&db, "k", "v").expect("no rival");
    drop(db.begin());
    let before = db.gc_watermark();
    for _ in 0..1000 {
        put(&db, "k", "v").expect("no rival");
    }
    assert!(db.active_txns().is_empty() && db.gc_watermark() > before);
    // 1000 records and 1000 values.
    assert_eq!(collect(&db, "k", db.gc_watermark()), 2000);
}

/// D-3: the same three transactions with the writer Serializable as well. The reader of the
/// stale value is refused, or commits below the writer.
#[test]
fn control_3_with_every_transaction_serializable_there_is_a_serial_order() {
    let _serial = serial();
    let seen = one_of_each(SERIALIZABLE);
    assert!(seen.has_a_serial_order(), "{seen:?}");
}

/// D-4: the same collection while the writer has not committed yet.
#[test]
fn control_4_a_collection_before_the_commit_keeps_the_version() {
    let _serial = serial();
    let mut db = KovanMVCC::new();
    db.set_external_apply(true);
    put(&db, "k", "v1").expect("no rival");
    let mut txn = db.begin_with_isolation(REPEATABLE_READ);
    let id = txn.txn_id();
    db.inflight_writes().register(id, txn.start_ts());
    txn.write("k", b"v2".to_vec()).expect("buffered");
    let reader = db.begin_with_isolation(REPEATABLE_READ);
    let horizon = db.safe_read_ts(reader.start_ts());
    assert!(horizon < reader.start_ts());
    collect(&db, "k", db.gc_watermark());
    assert_eq!(value_at(&db, "k", horizon).as_deref(), Some("v1"));
    txn.commit().expect("no rival");
    db.mark_txn_applied(id);
}

/// D-5: a registered transaction that wrote something.
#[test]
fn control_5_a_commit_that_wrote_leaves_the_in_flight_registry() {
    let _serial = serial();
    let db = KovanMVCC::new();
    let mut txn = db.begin();
    db.inflight_writes().register(txn.txn_id(), txn.start_ts());
    txn.write("k", b"v".to_vec()).expect("buffered");
    txn.commit().expect("no rival");
    let now = db.ts_oracle().get_timestamp();
    assert!(db.inflight_writes().is_empty());
    assert_eq!(db.safe_read_ts(now), now);
}

/// D-6: the same steps one after the other: the second lock of a key whose lock was released
/// and taken is refused.
#[test]
fn control_6_a_lock_taken_before_the_second_try_stays() {
    let _serial = serial();
    let table = LockTable::new();
    let lock = |txn_id: u128| {
        let info = LockInfo {
            txn_id,
            start_ts: txn_id as u64,
            primary_key: Arc::from(&b"k"[..]),
            lock_type: LockType::Put,
            short_value: None,
        };
        table.try_lock(b"k", info)
    };
    lock(1).expect("free");
    lock(1).expect("its own");
    table.unlock(b"k").expect("held");
    lock(2).expect("free");
    let again = lock(1);
    assert!(matches!(
        again,
        Err(MvccError::LockConflict { holder_txn: 2, .. })
    ));
    assert!(table.is_locked_by(b"k", 2));
}

/// D-7: one commit of the key above the refused ones, and the same collection finds nothing of
/// theirs to remove.
#[test]
fn control_7_a_later_commit_has_nothing_of_the_refused_ones_under_it() {
    let _serial = serial();
    const FAILURES: usize = 1000;
    let db = KovanMVCC::new();
    for _ in 0..FAILURES {
        let mut txn = db.begin_with_isolation(SERIALIZABLE);
        txn.read("hot").expect("no lock");
        put(&db, "hot", "v").expect("no rival");
        txn.write("cold", b"v".to_vec()).expect("buffered");
        txn.commit().expect_err("its read is stale");
    }
    put(&db, "cold", "v").expect("no rival");
    assert_eq!(collect(&db, "cold", db.gc_watermark()), 0);
}

/// D-8: the same steps with the bound that waits for every transaction.
#[test]
fn control_8_at_the_watermark_of_the_instance_the_old_snapshot_stays() {
    let _serial = serial();
    let db = KovanMVCC::new();
    put(&db, "k", "v1").expect("no rival");
    let old = db.begin_with_isolation(REPEATABLE_READ);
    put(&db, "k", "v2").expect("no rival");
    put(&db, "k", "v3").expect("no rival");
    collect(&db, "k", db.gc_watermark());
    let read = old.read("k").expect("no lock").map(text);
    assert_eq!(read.as_deref(), Some("v1"));
}

/// D-9: as many writes and deletes of 100 keys: what they hold does not grow.
#[test]
fn control_9_keys_used_again_hold_a_bounded_number_of_bytes() {
    let _serial = serial();
    let db = KovanMVCC::new();
    let mut held_at = Vec::new();
    for _ in 0..4 {
        for n in 0..25_000 {
            let key = format!("session-{:08}", n % 100);
            put(&db, &key, "v").expect("no rival");
            let mut txn = db.begin();
            txn.delete(&key).expect("buffered");
            txn.commit().expect("no rival");
            collect(&db, &key, db.gc_watermark());
        }
        held_at.push(held());
    }
    println!("control 9: bytes held after each 25000 writes and deletes of 100 keys: {held_at:?}");
    assert!(held_at[3] < held_at[0] + 1_000_000, "{held_at:?}");
}
