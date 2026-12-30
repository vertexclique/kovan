//! `InMemoryStorage` keeps a key's records and data in one lock-free chain: these tests hold
//! its `Storage` calls to what two sorted maps answer, in any order of calls, on long chains
//! with collections, and with readers beside a writer and a collector on real threads.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_mvcc::{InMemoryStorage, LockInfo, MvccError, Storage, Value, WriteInfo, WriteKind};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const KEY: &[u8] = b"key";

/// What the store holds of one key, as a caller sees it: its records by `commit_ts` and its
/// data by `start_ts`.
#[derive(Default)]
struct Reference {
    writes: BTreeMap<u64, WriteInfo>,
    data: BTreeMap<u64, Value>,
}

impl Reference {
    fn write(&self, ts: u64) -> Option<(u64, WriteInfo)> {
        self.writes
            .range(..=ts)
            .next_back()
            .map(|(ts, info)| (*ts, info.clone()))
    }

    fn commit(&self, ts: u64) -> Option<(u64, WriteInfo)> {
        self.writes
            .range(..=ts)
            .rev()
            .find(|(_, info)| info.kind != WriteKind::Rollback)
            .map(|(ts, info)| (*ts, info.clone()))
    }

    /// The records under the latest commit at or below the watermark go.
    fn gc_writes(&mut self, watermark: u64) -> usize {
        let Some((keep, _)) = self.commit(watermark) else {
            return 0;
        };
        let kept = self.writes.split_off(&keep);
        std::mem::replace(&mut self.writes, kept).len()
    }

    /// The data under that of the latest commit at or below the watermark goes.
    fn gc_data(&mut self, watermark: u64) -> usize {
        let Some((_, info)) = self.commit(watermark) else {
            return 0;
        };
        let kept = self.data.split_off(&info.start_ts);
        std::mem::replace(&mut self.data, kept).len()
    }

    /// What `read_committed` answers: a value, none, or the error of a commit whose data is
    /// gone (`None` here).
    fn read(&self, ts: u64) -> Option<Option<Vec<u8>>> {
        match self.commit(ts) {
            Some((_, info)) if info.kind == WriteKind::Put => self
                .data
                .get(&info.start_ts)
                .map(|value| Some(value.as_ref().clone())),
            _ => Some(None),
        }
    }
}

fn record(answer: Option<(u64, WriteInfo)>) -> Option<(u64, u64, WriteKind)> {
    answer.map(|(commit_ts, info)| (commit_ts, info.start_ts, info.kind))
}

/// Every read of the store at `ts` answers what the reference does.
fn check(store: &InMemoryStorage, reference: &Reference, ts: u64, what: &str) {
    assert_eq!(
        record(store.get_latest_write(KEY, ts)),
        record(reference.write(ts)),
        "{what}: get_latest_write({ts})"
    );
    assert_eq!(
        record(store.get_latest_commit(KEY, ts)),
        record(reference.commit(ts)),
        "{what}: get_latest_commit({ts})"
    );
    assert_eq!(
        store.get_data(KEY, ts),
        reference.data.get(&ts).cloned(),
        "{what}: get_data({ts})"
    );
    match (store.read_committed(KEY, ts), reference.read(ts)) {
        (Ok(read), Some(expected)) => assert_eq!(read, expected, "{what}: read_committed({ts})"),
        (Err(MvccError::StorageError(_)), None) => {}
        (read, expected) => panic!("{what}: read_committed({ts}): {read:?} for {expected:?}"),
    }
    // No key of these tests is locked: `read_at` hands nothing out and answers the same.
    let handed = |lock: LockInfo| -> Result<(), MvccError> {
        panic!("{what}: read_at({ts}) handed out {lock:?}")
    };
    match (store.read_at(KEY, ts, &handed), reference.read(ts)) {
        (Ok(read), Some(expected)) => assert_eq!(read, expected, "{what}: read_at({ts})"),
        (Err(MvccError::StorageError(_)), None) => {}
        (read, expected) => panic!("{what}: read_at({ts}): {read:?} for {expected:?}"),
    }
}

fn value(of: u64) -> Value {
    Arc::new(of.to_le_bytes().to_vec())
}

/// Every call with any timestamps, equal ones too, in any order: what no caller of the crate
/// does and the public trait allows.
#[test]
fn any_order() {
    let (seeds, steps) = if cfg!(miri) { (3, 60) } else { (3_000, 300) };
    for seed in 0..seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let store = InMemoryStorage::new();
        let mut reference = Reference::default();
        let range = [8u64, 30, 200][seed as usize % 3];
        for step in 0..steps {
            let what = format!("seed {seed} step {step}");
            let ts = rng.random_range(0..range);
            match rng.random_range(0..12) {
                0..=2 => {
                    store.put_data(KEY, ts, value(step));
                    reference.data.insert(ts, value(step));
                }
                3 => {
                    store.delete_data(KEY, ts);
                    reference.data.remove(&ts);
                }
                4..=8 => {
                    let commit_ts = rng.random_range(0..range);
                    let kind = match rng.random_range(0..6) {
                        0 => WriteKind::Delete,
                        1 => WriteKind::Rollback,
                        _ => WriteKind::Put,
                    };
                    let info = WriteInfo { start_ts: ts, kind };
                    store.put_write(KEY, commit_ts, info.clone());
                    reference.writes.insert(commit_ts, info);
                }
                9 => {
                    let removed = reference.gc_writes(ts);
                    assert_eq!(store.gc_writes(KEY, ts), removed, "{what}: gc_writes({ts})");
                }
                10 => {
                    let removed = reference.gc_data(ts);
                    assert_eq!(store.gc_data(KEY, ts), removed, "{what}: gc_data({ts})");
                }
                _ => {}
            }
            for _ in 0..3 {
                check(&store, &reference, rng.random_range(0..range + 2), &what);
            }
        }
        for ts in 0..range + 2 {
            check(&store, &reference, ts, &format!("seed {seed} end"));
        }
    }
}

/// What the crate does: data at `start_ts`, a record above every other, now and then a
/// rollback, a Delete, and a collection at a watermark; chains of thousands.
#[test]
fn as_the_crate_calls_it() {
    let (seeds, steps) = if cfg!(miri) { (2, 80) } else { (40, 6_000) };
    for seed in 0..seeds {
        let mut rng = StdRng::seed_from_u64(seed);
        let store = InMemoryStorage::new();
        let mut reference = Reference::default();
        let mut clock = 1u64;
        for step in 0..steps {
            let what = format!("seed {seed} step {step}");
            clock += rng.random_range(1..4);
            let start_ts = clock;
            let delete = rng.random_range(0..10) == 0;
            if !delete {
                store.put_data(KEY, start_ts, value(step));
                reference.data.insert(start_ts, value(step));
            }
            if rng.random_range(0..8) == 0 {
                // A rollback: the prewrite's data goes, and no record names it.
                store.delete_data(KEY, start_ts);
                reference.data.remove(&start_ts);
                continue;
            }
            clock += rng.random_range(1..4);
            let kind = if delete {
                WriteKind::Delete
            } else {
                WriteKind::Put
            };
            let info = WriteInfo { start_ts, kind };
            store.put_write(KEY, clock, info.clone());
            reference.writes.insert(clock, info);
            if rng.random_range(0..700) == 0 {
                let watermark = rng.random_range(0..=clock);
                assert_eq!(
                    store.gc_writes(KEY, watermark),
                    reference.gc_writes(watermark),
                    "{what}: gc_writes({watermark})"
                );
                assert_eq!(
                    store.gc_data(KEY, watermark),
                    reference.gc_data(watermark),
                    "{what}: gc_data({watermark})"
                );
            }
            check(&store, &reference, rng.random_range(0..clock + 3), &what);
            check(&store, &reference, start_ts, &what);
        }
    }
}

/// One writer, readers of snapshots at or above a watermark they publish, and a collector at
/// the lowest of those watermarks: every read finds the value its timestamp names.
#[test]
fn readers_beside_a_collector() {
    let commits = if cfg!(miri) { 100 } else { 200_000u64 };
    let store = InMemoryStorage::new();
    let last = AtomicU64::new(0);
    let pinned: Vec<AtomicU64> = (0..3).map(|_| AtomicU64::new(0)).collect();
    let done = AtomicBool::new(false);
    let (store, last, pinned, done) = (&store, &last, &pinned, &done);
    std::thread::scope(|scope| {
        for (reader, pin) in pinned.iter().enumerate() {
            scope.spawn(move || {
                let mut rng = StdRng::seed_from_u64(reader as u64);
                while !done.load(Ordering::SeqCst) {
                    // The pin of a snapshot: published, then used only if no commit came
                    // between, so that the collector has seen it.
                    let floor = last.load(Ordering::SeqCst);
                    pin.store(floor.max(1), Ordering::SeqCst);
                    if last.load(Ordering::SeqCst) != floor || floor == 0 {
                        std::thread::yield_now();
                        continue;
                    }
                    for _ in 0..200 {
                        let now = last.load(Ordering::SeqCst);
                        let ts = rng.random_range(floor..=now);
                        let read = store.read_committed(KEY, ts).unwrap().unwrap();
                        let read = u64::from_le_bytes(read.try_into().unwrap());
                        assert_eq!(read, ts / 10, "the value at {ts}");
                    }
                }
            });
        }
        scope.spawn(move || {
            while !done.load(Ordering::SeqCst) {
                let bound = last.load(Ordering::SeqCst);
                let lowest = pinned.iter().map(|pin| pin.load(Ordering::SeqCst)).min();
                let watermark = lowest.unwrap_or(0).min(bound);
                store.gc_writes(KEY, watermark);
                store.gc_data(KEY, watermark);
            }
        });
        for n in 1..=commits {
            // The transaction that began at n * 10 - 5 commits at n * 10.
            store.put_data(KEY, n * 10 - 5, value(n));
            let info = WriteInfo {
                start_ts: n * 10 - 5,
                kind: WriteKind::Put,
            };
            store.put_write(KEY, n * 10, info);
            last.store(n * 10, Ordering::SeqCst);
        }
        done.store(true, Ordering::SeqCst);
    });
    // The last commit is there, whatever the collector took.
    let newest = store.read_committed(KEY, u64::MAX).unwrap().unwrap();
    assert_eq!(u64::from_le_bytes(newest.try_into().unwrap()), commits);
}

fn put(store: &InMemoryStorage, key: &[u8], start_ts: u64, commit_ts: u64) {
    store.put_data(key, start_ts, value(start_ts));
    let info = WriteInfo {
        start_ts,
        kind: WriteKind::Put,
    };
    store.put_write(key, commit_ts, info);
}

#[test]
fn a_record_put_at_a_commit_ts_that_is_there_is_the_one_every_read_finds() {
    let store = InMemoryStorage::new();
    put(&store, KEY, 1, 2);
    put(&store, KEY, 3, 4);
    let over = WriteInfo {
        start_ts: 3,
        kind: WriteKind::Delete,
    };
    store.put_write(KEY, 4, over);
    assert_eq!(
        record(store.get_latest_write(KEY, 4)),
        Some((4, 3, WriteKind::Delete))
    );
    assert_eq!(store.read_committed(KEY, 9).unwrap(), None);
    put(&store, KEY, 5, 6);
    // The record that was replaced is no second version: a collection that keeps the newest
    // removes two `commit_ts`, 4 and 2.
    assert_eq!(store.gc_writes(KEY, 6), 2);
    assert_eq!(store.get_latest_write(KEY, 5).map(|(ts, _)| ts), None);
}

#[test]
fn a_read_of_a_commit_whose_data_is_gone_is_an_error_that_names_the_key() {
    let store = InMemoryStorage::new();
    put(&store, KEY, 1, 2);
    store.delete_data(KEY, 1);
    match store.read_committed(KEY, 5) {
        Err(MvccError::StorageError(said)) => {
            assert!(said.contains("key"), "the error names the key: {said}");
            assert!(said.contains("committed at 2"), "{said}");
        }
        other => panic!("a read of a commit without its data: {other:?}"),
    }
    // Put again, the commit reads again.
    store.put_data(KEY, 1, value(7));
    assert_eq!(
        store.read_committed(KEY, 5).unwrap(),
        Some(7u64.to_le_bytes().to_vec())
    );
}

#[test]
fn a_key_that_was_never_written_answers_nothing_everywhere() {
    let store = InMemoryStorage::new();
    put(&store, b"other", 1, 2);
    assert_eq!(record(store.get_latest_write(KEY, u64::MAX)), None);
    assert_eq!(record(store.get_latest_commit(KEY, u64::MAX)), None);
    assert_eq!(store.get_data(KEY, 1), None);
    assert_eq!(store.read_committed(KEY, u64::MAX).unwrap(), None);
    store.delete_data(KEY, 1);
    assert_eq!((store.gc_writes(KEY, 9), store.gc_data(KEY, 9)), (0, 0));
    // None of these made the key a chain: only keys with a record are listed.
    assert_eq!(store.scan_write_keys(), vec![b"other".to_vec()]);
}

#[test]
fn scan_write_keys_lists_the_keys_that_have_a_record() {
    let store = InMemoryStorage::new();
    for key in 0..100u64 {
        put(&store, &key.to_le_bytes(), 1, 2);
    }
    // A prewrite in progress: data, and no record yet.
    store.put_data(b"prewritten", 3, value(3));
    let mut keys = store.scan_write_keys();
    keys.sort();
    let mut expected: Vec<Vec<u8>> = (0..100u64).map(|key| key.to_le_bytes().to_vec()).collect();
    expected.sort();
    assert_eq!(keys, expected);
}

#[test]
fn timestamps_at_both_ends_of_their_range_are_found() {
    let store = InMemoryStorage::new();
    put(&store, KEY, 0, 0);
    put(&store, KEY, u64::MAX, u64::MAX);
    assert_eq!(
        record(store.get_latest_commit(KEY, 0)),
        Some((0, 0, WriteKind::Put))
    );
    assert_eq!(
        record(store.get_latest_commit(KEY, u64::MAX - 1)),
        Some((0, 0, WriteKind::Put))
    );
    assert_eq!(
        store.read_committed(KEY, u64::MAX).unwrap(),
        Some(u64::MAX.to_le_bytes().to_vec())
    );
    // A Rollback record at 0 is passed over, and nothing lies below it.
    let fresh = InMemoryStorage::new();
    let rollback = WriteInfo {
        start_ts: 0,
        kind: WriteKind::Rollback,
    };
    fresh.put_write(KEY, 0, rollback);
    assert_eq!(record(fresh.get_latest_commit(KEY, 5)), None);
    assert_eq!((fresh.gc_writes(KEY, 5), fresh.gc_data(KEY, 5)), (0, 0));
}

/// A storage of an embedder that has only the calls the trait had before `read_committed`.
#[derive(Default)]
struct Plain {
    writes: std::sync::Mutex<BTreeMap<u64, WriteInfo>>,
    data: std::sync::Mutex<BTreeMap<u64, Value>>,
    /// Answers its latest record, a Rollback too, as the latest commit: a wrong storage.
    answers_rollbacks: bool,
}

impl Storage for Plain {
    fn get_lock(&self, _key: &[u8]) -> Option<LockInfo> {
        None
    }

    fn put_lock(&self, _key: &[u8], _lock: LockInfo) -> Result<(), MvccError> {
        Ok(())
    }

    fn delete_lock(&self, _key: &[u8]) {}

    fn get_latest_write(&self, _key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        let writes = self.writes.lock().unwrap();
        writes
            .range(..=ts)
            .next_back()
            .map(|(ts, info)| (*ts, info.clone()))
    }

    fn get_latest_commit(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        if self.answers_rollbacks {
            return self.get_latest_write(key, ts);
        }
        let writes = self.writes.lock().unwrap();
        writes
            .range(..=ts)
            .rev()
            .find(|(_, info)| info.kind != WriteKind::Rollback)
            .map(|(ts, info)| (*ts, info.clone()))
    }

    fn put_write(&self, _key: &[u8], commit_ts: u64, info: WriteInfo) {
        self.writes.lock().unwrap().insert(commit_ts, info);
    }

    fn get_data(&self, _key: &[u8], start_ts: u64) -> Option<Value> {
        self.data.lock().unwrap().get(&start_ts).cloned()
    }

    fn put_data(&self, _key: &[u8], start_ts: u64, value: Value) {
        self.data.lock().unwrap().insert(start_ts, value);
    }

    fn delete_data(&self, _key: &[u8], start_ts: u64) {
        self.data.lock().unwrap().remove(&start_ts);
    }
}

#[test]
fn a_storage_without_read_committed_of_its_own_reads_through_the_two_calls() {
    let store = Plain::default();
    assert_eq!(store.read_committed(KEY, 9).unwrap(), None);
    store.put_data(KEY, 1, value(1));
    let committed = WriteInfo {
        start_ts: 1,
        kind: WriteKind::Put,
    };
    store.put_write(KEY, 2, committed);
    assert_eq!(store.read_committed(KEY, 1).unwrap(), None);
    assert_eq!(
        store.read_committed(KEY, 2).unwrap(),
        Some(1u64.to_le_bytes().to_vec())
    );
    let deleted = WriteInfo {
        start_ts: 3,
        kind: WriteKind::Delete,
    };
    store.put_write(KEY, 4, deleted);
    assert_eq!(store.read_committed(KEY, 4).unwrap(), None);
    store.delete_data(KEY, 1);
    assert!(matches!(
        store.read_committed(KEY, 3),
        Err(MvccError::StorageError(_))
    ));
}

#[test]
fn a_storage_that_answers_a_rollback_as_a_commit_gets_an_error_and_no_panic() {
    let store = Plain {
        answers_rollbacks: true,
        ..Plain::default()
    };
    let rollback = WriteInfo {
        start_ts: 1,
        kind: WriteKind::Rollback,
    };
    store.put_write(KEY, 2, rollback);
    match store.read_committed(KEY, 5) {
        Err(MvccError::StorageError(said)) => assert!(said.contains("rollback"), "{said}"),
        other => panic!("a rollback answered as a commit: {other:?}"),
    }
}

#[test]
fn two_first_puts_of_a_key_at_once_make_one_chain() {
    let rounds = if cfg!(miri) { 6 } else { 2_000 };
    for round in 0..rounds {
        let store = InMemoryStorage::new();
        let store = &store;
        std::thread::scope(|scope| {
            for writer in 0..4u64 {
                scope.spawn(move || {
                    store.put_data(KEY, writer, value(writer));
                    let info = WriteInfo {
                        start_ts: writer,
                        kind: WriteKind::Put,
                    };
                    store.put_write(KEY, 10 + writer, info);
                });
            }
        });
        // Every writer's data and record are in the one chain of the key.
        for writer in 0..4u64 {
            assert_eq!(
                store.get_data(KEY, writer),
                Some(value(writer)),
                "round {round}"
            );
            assert_eq!(
                record(store.get_latest_write(KEY, 10 + writer)),
                Some((10 + writer, writer, WriteKind::Put)),
                "round {round}"
            );
        }
        assert_eq!(store.scan_write_keys(), vec![KEY.to_vec()]);
    }
}
