//! A transaction a collection did not wait for is told. Its read of a key whose records the
//! collection took answers an error, never "no value" for a key that had one in its
//! snapshot. A collection at `gc_watermark()` waits for every open transaction; one at
//! `min_active_ts_bounded`, or at a watermark of the program's own, may not.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_mvcc::{IsolationLevel, KovanMVCC, MvccError, Txn};

fn put(db: &KovanMVCC, key: &str, value: &[u8]) {
    let mut txn = db.begin();
    txn.write(key, value.to_vec()).expect("buffered");
    txn.commit().expect("no rival");
}

/// `cut` is committed before the reader begins and twice after, `kept` once before, `late`
/// once after and `twice` twice after.
fn reader_then_commits(db: &KovanMVCC, level: IsolationLevel) -> Txn {
    put(db, "cut", b"v1");
    put(db, "kept", b"only");
    let reader = db.begin_with_isolation(level);
    assert_eq!(reader.read("cut").expect("no lock"), Some(b"v1".to_vec()));
    put(db, "cut", b"v2");
    put(db, "cut", b"v3");
    put(db, "late", b"first");
    put(db, "twice", b"a");
    put(db, "twice", b"b");
    reader
}

fn collect(db: &KovanMVCC, watermark: u64) {
    for key in ["cut", "kept", "late", "twice"] {
        db.storage().gc_writes(key.as_bytes(), watermark);
        db.storage().gc_data(key.as_bytes(), watermark);
    }
}

fn told(read: Result<Option<Vec<u8>>, MvccError>, key: &str) {
    match read {
        Err(MvccError::StorageError(said)) => assert!(
            said.contains("collected") && said.contains(key),
            "the error does not say what happened to '{key}': {said}"
        ),
        other => panic!("a read of '{key}' under the collection answered {other:?}"),
    }
}

#[test]
fn a_reader_a_collection_did_not_wait_for_is_told() {
    for level in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
        let db = KovanMVCC::new();
        let reader = reader_then_commits(&db, level);
        // A collection that does not wait for transactions older than 2.
        let now = db.ts_oracle().get_timestamp();
        let least = db.active_txns().min_active_ts_bounded(now, 2);
        let watermark = least.map_or(now, |ts| ts.min(now));
        assert!(watermark > reader.start_ts(), "the reader is left out");
        collect(&db, watermark);

        // The version of its snapshot is gone.
        told(reader.read("cut"), "cut");
        // One commit and nothing under it: nothing was cut.
        assert_eq!(reader.read("kept").expect("kept"), Some(b"only".to_vec()));
        // First committed above the snapshot, once: nothing was cut, and "no value" is true.
        assert_eq!(reader.read("late").expect("not cut"), None);
        // Cut above the snapshot: what was under the cut is not known any more.
        told(reader.read("twice"), "twice");

        // A transaction that begins now reads every key.
        let fresh = db.begin_with_isolation(level);
        for (key, value) in [
            ("cut", "v3"),
            ("kept", "only"),
            ("late", "first"),
            ("twice", "b"),
        ] {
            let read = fresh.read(key).expect("above the watermark");
            assert_eq!(read, Some(value.as_bytes().to_vec()), "{key}");
        }
    }
}

#[test]
fn a_reader_the_watermark_waits_for_reads_its_snapshot() {
    for level in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
        let db = KovanMVCC::new();
        let reader = reader_then_commits(&db, level);
        let watermark = db.gc_watermark();
        assert!(watermark <= reader.start_ts());
        collect(&db, watermark);
        assert_eq!(
            reader.read("cut").expect("waited for"),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            reader.read("kept").expect("waited for"),
            Some(b"only".to_vec())
        );
        assert_eq!(reader.read("late").expect("waited for"), None);
        assert_eq!(reader.read("twice").expect("waited for"), None);
    }
}

/// Each read of a ReadCommitted transaction is at a timestamp of its own, above every
/// watermark taken before it.
#[test]
fn a_read_committed_transaction_reads_above_every_collection() {
    let db = KovanMVCC::new();
    let reader = reader_then_commits(&db, IsolationLevel::ReadCommitted);
    collect(&db, db.ts_oracle().get_timestamp());
    for (key, value) in [
        ("cut", "v3"),
        ("kept", "only"),
        ("late", "first"),
        ("twice", "b"),
    ] {
        let read = reader.read(key).expect("above the watermark");
        assert_eq!(read, Some(value.as_bytes().to_vec()), "{key}");
    }
}
