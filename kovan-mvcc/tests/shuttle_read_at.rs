//! `InMemoryStorage::read_at` beside a commit, under shuttle: the lock is looked at before
//! the records.
//!
//! A commit writes its record before it lets its lock go. A read at or above the commit's
//! timestamp that runs beside it therefore finds the lock or the record; one that looked at
//! the records first could find neither, and answer the key as it was before the commit
//! (`proofs/tla/mvcc`: `MV_mut_read_records_first` breaks `SnapshotRead`).
//!
//! The storage's own `read_at` makes its two lookups in one call, and no test on real threads
//! can stop it between them. Under the `shuttle` feature every atomic of kovan and of the
//! maps is shuttle's, and shuttle places a change of thread between any two.
//!
//! # Replaying a failure
//!
//! On failure shuttle prints the schedule;
//! `shuttle::replay(a_read_beside_a_commit_meets_the_lock_or_the_record, "<schedule>")` runs
//! that one again.

#![cfg(feature = "shuttle")]

use kovan_mvcc::{InMemoryStorage, LockInfo, LockType, MvccError, Storage, WriteInfo, WriteKind};
use std::cell::Cell;
use std::sync::Arc;

const KEY: &[u8] = b"key";

fn a_read_beside_a_commit_meets_the_lock_or_the_record() {
    let store = Arc::new(InMemoryStorage::new());
    // The writer began at 1 and holds its lock; it commits at 2.
    let lock = LockInfo {
        txn_id: 1,
        start_ts: 1,
        primary_key: Arc::from(KEY),
        lock_type: LockType::Put,
        short_value: None,
    };
    store.put_lock(KEY, lock).unwrap();
    let writer = {
        let store = store.clone();
        shuttle::thread::spawn(move || {
            store.put_data(KEY, 1, Arc::new(vec![1]));
            let committed = WriteInfo {
                start_ts: 1,
                kind: WriteKind::Put,
            };
            store.put_write(KEY, 2, committed);
            store.delete_lock(KEY);
        })
    };
    let reader = {
        let store = store.clone();
        shuttle::thread::spawn(move || {
            // A wait that gives up at once: the read ends at the lock, or reads.
            let met = Cell::new(false);
            let gives_up = |lock: LockInfo| {
                met.set(true);
                Err(MvccError::LockConflict {
                    key: KEY.to_vec(),
                    holder_txn: lock.txn_id,
                })
            };
            let answer = store.read_at(KEY, 3, &gives_up);
            (met.get(), answer)
        })
    };
    writer.join().unwrap();
    let (met, answer) = reader.join().unwrap();
    match answer {
        Err(MvccError::LockConflict { holder_txn: 1, .. }) if met => {}
        Ok(Some(value)) if !met => assert_eq!(value, [1]),
        answer => panic!(
            "a read at 3 beside the commit at 2 met {} lock and answered {answer:?}",
            if met { "the" } else { "no" }
        ),
    }
    kovan::flush();
}

/// A read under a collection's cut, beside the collection: it finds the commit of its
/// timestamp, or it is told that the commit was collected. The floor is raised before the
/// cut and loaded after the look, so no schedule answers "no value" for the key.
fn a_read_beside_a_collection_finds_its_commit_or_is_told() {
    let store = Arc::new(InMemoryStorage::new());
    for (start_ts, commit_ts) in [(1u64, 2u64), (3, 4)] {
        store.put_data(KEY, start_ts, Arc::new(vec![start_ts as u8]));
        let committed = WriteInfo {
            start_ts,
            kind: WriteKind::Put,
        };
        store.put_write(KEY, commit_ts, committed);
    }
    let collector = {
        let store = store.clone();
        shuttle::thread::spawn(move || {
            // Both keep the commit at 4 and take what is under it.
            store.gc_writes(KEY, 5);
            store.gc_data(KEY, 5);
        })
    };
    let reader = {
        let store = store.clone();
        shuttle::thread::spawn(move || {
            let handed =
                |lock: LockInfo| -> Result<(), MvccError> { panic!("handed out {lock:?}") };
            [store.read_at(KEY, 3, &handed), store.read_committed(KEY, 3)]
        })
    };
    collector.join().unwrap();
    for answer in reader.join().unwrap() {
        match answer {
            Ok(Some(value)) => assert_eq!(value, [1]),
            // The records were collected, or the data of the record the read found was.
            Err(MvccError::StorageError(_)) => {}
            answer => panic!("a read at 3 beside a collection that keeps 4 answered {answer:?}"),
        }
    }
    // After the collection there is one answer.
    assert!(matches!(
        store.read_committed(KEY, 3),
        Err(MvccError::StorageError(said)) if said.contains("collected")
    ));
    kovan::flush();
}

fn runs() -> usize {
    std::env::var("SHUTTLE_READ_AT_RUNS")
        .ok()
        .and_then(|runs| runs.parse().ok())
        .unwrap_or(2000)
}

#[test]
fn shuttle_a_read_beside_a_commit_meets_the_lock_or_the_record() {
    shuttle::check_random(a_read_beside_a_commit_meets_the_lock_or_the_record, runs());
    shuttle::check_pct(
        a_read_beside_a_commit_meets_the_lock_or_the_record,
        runs(),
        3,
    );
}

#[test]
fn shuttle_a_read_beside_a_collection_finds_its_commit_or_is_told() {
    shuttle::check_random(
        a_read_beside_a_collection_finds_its_commit_or_is_told,
        runs(),
    );
    shuttle::check_pct(
        a_read_beside_a_collection_finds_its_commit_or_is_told,
        runs(),
        3,
    );
}
