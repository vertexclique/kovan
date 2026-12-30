//! The defects the TLA+ model (`proofs/tla/mvcc`) found on 0.1.22, each a
//! case that answered wrong then: a read that gave up on a lock, an SSI check
//! a Rollback record blinded, two GC passes that dropped a live version, and a
//! GC watermark that passed a transaction while it began or committed.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

mod support;

use kovan_mvcc::{IsolationLevel, KovanMVCC, LockInfo, LockType, MvccError, WriteInfo, WriteKind};
use std::sync::Arc;
use support::GiveUp;
use support::stage::{Call, Out, Stage, after};

fn lock_of(txn_id: u128, start_ts: u64, key: &[u8]) -> LockInfo {
    LockInfo {
        txn_id,
        start_ts,
        primary_key: Arc::from(key),
        lock_type: LockType::Put,
        short_value: None,
    }
}

/// A Rollback record on `key`, above every record it holds. The crate writes none since
/// 0.2.7; a storage can still hold one, so it is put the way the trait allows: under a lock.
fn rollback_record(db: &KovanMVCC, key: &[u8]) {
    rollback_record_at(db, key, db.ts_oracle().get_timestamp());
}

/// A Rollback record on `key` at the timestamp `rolled_back`.
fn rollback_record_at(db: &KovanMVCC, key: &[u8], rolled_back: u64) {
    let storage = db.storage();
    storage
        .put_lock(key, lock_of(7, rolled_back, key))
        .expect("the key is free");
    let record = WriteInfo {
        start_ts: rolled_back,
        kind: WriteKind::Rollback,
    };
    storage.put_write(key, rolled_back, record);
    storage.delete_lock(key);
}

#[test]
fn a_read_that_gives_up_on_a_lock_says_so() {
    let mut db = KovanMVCC::new();
    db.set_backoff(Arc::new(GiveUp));
    let mut setup = db.begin();
    setup.write("k", b"committed".to_vec()).unwrap();
    setup.commit().unwrap();
    // A writer that started before the reader holds the key's lock, mid-commit.
    let holder = db.ts_oracle().get_timestamp();
    db.storage()
        .put_lock(b"k", lock_of(7, holder, b"k"))
        .unwrap();
    let reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    match reader.read("k") {
        Err(MvccError::LockConflict { key, holder_txn }) => {
            assert_eq!(key, b"k");
            assert_eq!(holder_txn, 7);
        }
        other => panic!("a give-up must be a conflict, not an answer: {other:?}"),
    }
}

#[test]
fn a_rollback_record_does_not_hide_a_commit_from_ssi() {
    let db = KovanMVCC::new();
    let mut t1 = db.begin_with_isolation(IsolationLevel::Serializable);
    assert_eq!(t1.read("x").unwrap(), None);
    // T2 commits x after T1 began.
    let mut t2 = db.begin();
    t2.write("x", b"t2".to_vec()).unwrap();
    t2.commit().unwrap();
    rollback_record(&db, b"x");
    // T1 read x before T2 wrote it, so it must not commit as if T2 had not.
    t1.write("y", b"t1".to_vec()).unwrap();
    match t1.commit() {
        Err(MvccError::SerializationFailure { key, .. }) => assert_eq!(key, b"x"),
        other => panic!("T2's commit of x was hidden by the Rollback record: {other:?}"),
    }
}

#[test]
fn gc_writes_keeps_the_commit_under_a_rollback_record() {
    let db = KovanMVCC::new();
    let mut setup = db.begin();
    setup.write("k1", b"v".to_vec()).unwrap();
    setup.commit().unwrap();
    rollback_record(&db, b"k1");
    let t3 = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let watermark = db.gc_watermark();
    assert!(watermark <= t3.start_ts());
    db.storage().gc_writes(b"k1", watermark);
    db.storage().gc_data(b"k1", watermark);
    assert_eq!(t3.read("k1").unwrap().as_deref(), Some(&b"v"[..]));
}

#[test]
fn a_write_over_a_rollback_record_at_or_after_its_start_says_so() {
    let db = KovanMVCC::new();
    // Below the writer's start_ts the record is in nobody's way.
    rollback_record(&db, b"k");
    let mut above = db.begin();
    above.write("k", b"v".to_vec()).unwrap();
    above.commit().expect("the record is below start_ts");
    // After it, and at it, the commit is refused with the record's own error, and gives its
    // lock back.
    for at_start in [false, true] {
        let mut writer = db.begin();
        writer.write("k", b"w".to_vec()).unwrap();
        if at_start {
            rollback_record_at(&db, b"k", writer.start_ts());
        } else {
            rollback_record(&db, b"k");
        }
        match writer.commit() {
            Err(MvccError::RollbackRecord { key }) => assert_eq!(key, b"k"),
            other => panic!("a Rollback record at or after start_ts ({at_start}): {other:?}"),
        }
        assert!(db.storage().get_lock(b"k").is_none());
        let reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
        assert_eq!(reader.read("k").unwrap().as_deref(), Some(&b"v"[..]));
    }
}

#[test]
fn gc_data_keeps_the_committed_data_under_a_prewrite() {
    let db = KovanMVCC::new();
    let mut setup = db.begin();
    let committed_at = setup.start_ts();
    setup.write("k", b"v".to_vec()).unwrap();
    setup.commit().unwrap();
    // A writer that started before the reader prewrites k: its lock and data
    // are in, its commit is not. The watermark is the writer's start, the
    // oldest of the two.
    let writer = db.ts_oracle().get_timestamp();
    let reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    db.storage()
        .put_lock(b"k", lock_of(9, writer, b"k"))
        .unwrap();
    db.storage()
        .put_data(b"k", writer, Arc::new(b"pending".to_vec()));
    db.storage().gc_writes(b"k", writer);
    db.storage().gc_data(b"k", writer);
    assert!(
        db.storage().get_data(b"k", committed_at).is_some(),
        "the reader's version lost its data to the writer's prewrite"
    );
    assert!(reader.start_ts() > writer);
}

#[test]
fn a_gc_watermark_taken_while_a_transaction_begins_stays_below_it() {
    let stage = Stage::new();
    let db = Arc::new(stage.db());
    let mut setup = db.begin();
    setup.write("k", b"v".to_vec()).unwrap();
    setup.commit().unwrap();
    // Once the first transaction's start_ts is taken, before begin returns: a second
    // transaction begins whole, then a GC takes its watermark.
    let seen = Out::new();
    let (out, again) = (seen.clone(), db.clone());
    stage.at(after(Call::Oracle), move || {
        let later = again.begin_with_isolation(IsolationLevel::RepeatableRead);
        out.put((again.gc_watermark(), later));
    });
    let txn = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let (watermark, later) = seen.take();
    assert!(
        watermark <= txn.start_ts(),
        "watermark {watermark} passed start_ts {}",
        txn.start_ts()
    );
    drop((txn, later));
    stage.finish(&[&db]);
}

#[test]
fn a_gc_watermark_taken_while_a_transaction_commits_stays_below_it() {
    let stage = Stage::new();
    let db = Arc::new(stage.db());
    let mut txn = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let start_ts = txn.start_ts();
    // A later transaction is open while the first commits, and a GC takes its watermark
    // as the prewrite has written its data.
    let later = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let seen = Out::new();
    let (out, again) = (seen.clone(), db.clone());
    stage.at(after(Call::PutData), move || out.put(again.gc_watermark()));
    txn.write("k", b"v".to_vec()).unwrap();
    txn.commit().unwrap();
    let watermark = seen.take();
    assert!(
        watermark <= start_ts,
        "watermark {watermark} passed the prewrite at {start_ts}"
    );
    drop(later);
    stage.finish(&[&db]);
}
