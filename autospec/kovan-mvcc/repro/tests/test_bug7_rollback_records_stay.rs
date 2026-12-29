//! D-7: the Rollback records Serializable transactions left above a key's latest commit were
//! never collected, and every read of the key walked them.
//!
//! `Storage::gc_writes`: "GC: Remove write records with commit_ts < watermark, keeping the
//! latest visible version. Returns the number of records removed."
//!
//! A refused commit writes no record now, so the test asks for what the entry asked: after any
//! number of refused commits and a collection, the key has no record.

use kovan_mvcc::{KovanMVCC, MvccError};
use kovan_mvcc_autospec_repro::*;
use std::time::{Duration, Instant};

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The time of one read of `cold`, the least of 200.
fn read_time(db: &KovanMVCC) -> Duration {
    let reader = db.begin_with_isolation(REPEATABLE_READ);
    let read = |_| {
        let start = Instant::now();
        assert_eq!(reader.read("cold").expect("no lock"), None);
        start.elapsed()
    };
    (0..200).map(read).min().expect("200 reads")
}

#[test]
fn refused_commits_leave_no_record_under_the_key() {
    let mut kept = Vec::new();
    for failures in [0, 1_000, 10_000, 100_000] {
        let db = KovanMVCC::new();
        put(&db, "hot", "v").expect("no rival");
        let before = held();
        for _ in 0..failures {
            // It reads `hot`, another transaction writes it, and its commit is refused.
            let mut txn = db.begin_with_isolation(SERIALIZABLE);
            txn.read("hot").expect("no lock");
            put(&db, "hot", "v").expect("no rival");
            txn.write("cold", b"v".to_vec()).expect("buffered");
            let refused = txn.commit();
            assert!(matches!(
                refused,
                Err(MvccError::SerializationFailure { .. })
            ));
        }
        // No transaction is open: every record is below the watermark.
        let watermark = db.gc_watermark();
        collect(&db, "hot", watermark);
        let removed = collect(&db, "cold", watermark);
        let bytes = held().saturating_sub(before);
        println!(
            "D-7: {failures} refused commits: {removed} records removed, {bytes} bytes held, a \
             read of the key takes {:?}",
            read_time(&db)
        );
        let record = db.storage().get_latest_write(b"cold", u64::MAX);
        kept.push((failures, record));
    }
    assert!(
        kept.iter().all(|(_, record)| record.is_none()),
        "refused commits and the key's newest record: {kept:?}"
    );
}
