//! `Storage::read_at` is a read's two looks in one call: the key's lock, which it hands to
//! the caller's wait, and then the records. These tests hold the in-memory storage's own
//! `read_at` and the trait's provided one to the same answers, and a transaction's read to
//! one call of it.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_mvcc::{
    BackoffAction, BackoffStrategy, InMemoryStorage, IsolationLevel, KovanMVCC, LockInfo, LockType,
    MvccError, Storage, Value, WriteInfo, WriteKind,
};
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const KEY: &[u8] = b"key";

/// How long a retired lock may stay held before the test says it is held for good.
const DEADLINE: Duration = Duration::from_secs(20);

/// The calls a read can make of its storage, in the order they came.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    GetLock,
    ReadCommitted,
    ReadAt,
}

/// Every required call of the trait, `read_committed` and `gc_floor`, handed on to the storage
/// inside;
/// the three a read can make are written down.
macro_rules! handed_on {
    () => {
        fn get_lock(&self, key: &[u8]) -> Option<LockInfo> {
            self.note(Call::GetLock);
            self.inner.get_lock(key)
        }

        fn put_lock(&self, key: &[u8], lock: LockInfo) -> Result<(), MvccError> {
            self.inner.put_lock(key, lock)
        }

        fn delete_lock(&self, key: &[u8]) {
            self.inner.delete_lock(key)
        }

        fn get_latest_write(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
            self.inner.get_latest_write(key, ts)
        }

        fn get_latest_commit(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
            self.inner.get_latest_commit(key, ts)
        }

        fn put_write(&self, key: &[u8], commit_ts: u64, info: WriteInfo) {
            self.inner.put_write(key, commit_ts, info)
        }

        fn gc_floor(&self, key: &[u8]) -> Option<u64> {
            self.inner.gc_floor(key)
        }

        fn read_committed(&self, key: &[u8], ts: u64) -> Result<Option<Vec<u8>>, MvccError> {
            self.note(Call::ReadCommitted);
            self.inner.read_committed(key, ts)
        }

        fn get_data(&self, key: &[u8], start_ts: u64) -> Option<Value> {
            self.inner.get_data(key, start_ts)
        }

        fn put_data(&self, key: &[u8], start_ts: u64, value: Value) {
            self.inner.put_data(key, start_ts, value)
        }

        fn delete_data(&self, key: &[u8], start_ts: u64) {
            self.inner.delete_data(key, start_ts)
        }
    };
}

/// The in-memory storage with its calls written down. With `OWN` its `read_at` is the
/// in-memory storage's; without, the trait's provided one, over the two calls.
#[derive(Default)]
struct Noted<const OWN: bool> {
    inner: InMemoryStorage,
    calls: std::sync::Mutex<Vec<Call>>,
}

impl<const OWN: bool> Noted<OWN> {
    fn note(&self, call: Call) {
        self.calls.lock().unwrap().push(call);
    }

    /// The calls since the last time this was asked.
    fn calls(&self) -> Vec<Call> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

impl Storage for Noted<false> {
    handed_on!();
}

impl Storage for Noted<true> {
    handed_on!();

    fn read_at(
        &self,
        key: &[u8],
        ts: u64,
        held: &dyn Fn(LockInfo) -> Result<(), MvccError>,
    ) -> Result<Option<Vec<u8>>, MvccError> {
        self.note(Call::ReadAt);
        self.inner.read_at(key, ts, held)
    }
}

/// The lock of transaction `txn_id`, which began at `start_ts`, on the key.
fn lock(txn_id: u128, start_ts: u64) -> LockInfo {
    LockInfo {
        txn_id,
        start_ts,
        primary_key: Arc::from(KEY),
        lock_type: LockType::Put,
        short_value: None,
    }
}

/// A commit of the key at `commit_ts` by a transaction that began at `start_ts`, and the
/// value it left.
fn put(store: &dyn Storage, start_ts: u64, commit_ts: u64) -> Vec<u8> {
    let bytes = start_ts.to_le_bytes().to_vec();
    store.put_data(KEY, start_ts, Arc::new(bytes.clone()));
    let info = WriteInfo {
        start_ts,
        kind: WriteKind::Put,
    };
    store.put_write(KEY, commit_ts, info);
    bytes
}

/// What `read_at` answers at `ts`, and the locks it handed to a wait that says `wait`.
fn read_at(
    store: &dyn Storage,
    ts: u64,
    wait: Result<(), MvccError>,
) -> (Result<Option<Vec<u8>>, MvccError>, Vec<LockInfo>) {
    let handed = RefCell::new(Vec::new());
    let answer = store.read_at(KEY, ts, &|lock| {
        handed.borrow_mut().push(lock);
        wait.clone()
    });
    (answer, handed.into_inner())
}

/// A lock of a transaction that began at or below the timestamp is handed to the wait, and
/// only such a lock; the records are read where the wait says so, and its error is the answer.
fn a_lock_at_or_below_the_timestamp_is_handed_to_the_wait(store: &dyn Storage) {
    let (answer, handed) = read_at(store, 9, Ok(()));
    assert_eq!((answer.unwrap(), handed), (None, vec![]), "an empty key");

    let first = put(store, 1, 2);
    let (answer, handed) = read_at(store, 9, Ok(()));
    assert_eq!(
        (answer.unwrap(), handed),
        (Some(first.clone()), vec![]),
        "no lock"
    );

    let held = lock(7, 5);
    store.put_lock(KEY, held.clone()).unwrap();
    let (answer, handed) = read_at(store, 4, Ok(()));
    assert_eq!(
        (answer.unwrap(), handed),
        (Some(first.clone()), vec![]),
        "a lock of a transaction that began above the timestamp"
    );
    let (answer, handed) = read_at(store, 1, Ok(()));
    assert_eq!(
        (answer.unwrap(), handed),
        (None, vec![]),
        "the same below the commit"
    );
    for ts in [5, 6, u64::MAX] {
        let (answer, handed) = read_at(store, ts, Ok(()));
        assert_eq!(
            (answer.unwrap(), handed),
            (Some(first.clone()), vec![held.clone()]),
            "a lock of a transaction that began at 5, read at {ts}"
        );
    }

    let gave_up = MvccError::LockConflict {
        key: KEY.to_vec(),
        holder_txn: held.txn_id,
    };
    let (answer, handed) = read_at(store, 9, Err(gave_up));
    assert!(
        matches!(&answer, Err(MvccError::LockConflict { key, holder_txn: 7 }) if key == KEY),
        "the wait's error is the read's answer, not {answer:?}"
    );
    assert_eq!(handed, vec![held]);

    store.delete_lock(KEY);
    let (answer, handed) = read_at(store, 9, Ok(()));
    assert_eq!(
        (answer.unwrap(), handed),
        (Some(first), vec![]),
        "the lock gone"
    );
}

#[test]
fn the_storages_own_read_at_hands_a_lock_at_or_below_the_timestamp_to_the_wait() {
    a_lock_at_or_below_the_timestamp_is_handed_to_the_wait(&InMemoryStorage::new());
}

#[test]
fn the_provided_read_at_hands_a_lock_at_or_below_the_timestamp_to_the_wait() {
    a_lock_at_or_below_the_timestamp_is_handed_to_the_wait(&Noted::<false>::default());
}

/// The records are read after the wait, and the storage holds nothing while it waits: what
/// the wait commits is the answer, and what it takes out of the storage is freed in it.
fn the_wait_runs_before_the_records_are_read_with_nothing_held(store: &dyn Storage) {
    put(store, 1, 2);
    let primary: Arc<[u8]> = Arc::from(KEY);
    let mut held = lock(7, 3);
    held.primary_key = primary.clone();
    store.put_lock(KEY, held).unwrap();
    let committed = RefCell::new(None);
    let answer = store.read_at(KEY, 9, &|lock| {
        drop(lock);
        // The holder commits and lets its lock go, as a commit does.
        *committed.borrow_mut() = Some(put(store, 3, 4));
        store.delete_lock(KEY);
        // Another test's thread may hold the lock's memory for a moment; this one's own
        // guard would hold it for good.
        let deadline = Instant::now() + DEADLINE;
        while Arc::strong_count(&primary) > 1 {
            assert!(
                Instant::now() < deadline,
                "the lock taken out during the wait is still held: the storage waits under a guard"
            );
            kovan::flush();
            std::thread::yield_now();
        }
        Ok(())
    });
    assert_eq!(
        answer.unwrap(),
        committed.into_inner(),
        "the read answers what was committed while it waited"
    );
}

#[test]
fn the_storages_own_read_at_waits_before_the_records_with_nothing_held() {
    the_wait_runs_before_the_records_are_read_with_nothing_held(&InMemoryStorage::new());
}

#[test]
fn the_provided_read_at_waits_before_the_records_with_nothing_held() {
    the_wait_runs_before_the_records_are_read_with_nothing_held(&Noted::<false>::default());
}

#[test]
fn the_provided_read_at_looks_at_the_lock_before_the_records() {
    let store = Noted::<false>::default();
    put(&store, 1, 2);
    read_at(&store, 9, Ok(())).0.unwrap();
    assert_eq!(store.calls(), [Call::GetLock, Call::ReadCommitted]);
    store.put_lock(KEY, lock(7, 3)).unwrap();
    read_at(&store, 9, Ok(())).0.unwrap();
    assert_eq!(store.calls(), [Call::GetLock, Call::ReadCommitted]);
    // A wait that gives up: nothing is read.
    let gave_up = MvccError::LockConflict {
        key: KEY.to_vec(),
        holder_txn: 7,
    };
    read_at(&store, 9, Err(gave_up)).0.unwrap_err();
    assert_eq!(store.calls(), [Call::GetLock]);
}

#[test]
fn a_commit_whose_data_is_gone_is_an_error_of_read_at_too() {
    let store = InMemoryStorage::new();
    put(&store, 1, 2);
    store.delete_data(KEY, 1);
    let (answer, handed) = read_at(&store, 9, Ok(()));
    assert!(
        matches!(answer, Err(MvccError::StorageError(_))),
        "not {answer:?}"
    );
    assert_eq!(handed, vec![]);
}

const LEVELS: [IsolationLevel; 3] = [
    IsolationLevel::ReadCommitted,
    IsolationLevel::RepeatableRead,
    IsolationLevel::Serializable,
];

/// A database on `storage` with one committed value under the key, and that value.
fn seeded(storage: Arc<dyn Storage>) -> (KovanMVCC, Vec<u8>) {
    let db = KovanMVCC::with_storage(storage);
    let value = b"committed".to_vec();
    let mut writer = db.begin();
    writer.write(KEY, value.clone()).unwrap();
    writer.commit().unwrap();
    (db, value)
}

#[test]
fn a_read_is_one_call_of_the_storage() {
    let storage = Arc::new(Noted::<true>::default());
    let (db, value) = seeded(storage.clone());
    storage.calls();
    for level in LEVELS {
        let reader = db.begin_with_isolation(level);
        assert_eq!(reader.read(KEY).unwrap(), Some(value.clone()));
        assert_eq!(reader.read(b"absent").unwrap(), None);
        assert_eq!(storage.calls(), [Call::ReadAt, Call::ReadAt], "{level:?}");
    }
}

#[test]
fn a_read_of_a_storage_without_read_at_of_its_own_is_the_two_calls() {
    let storage = Arc::new(Noted::<false>::default());
    let (db, value) = seeded(storage.clone());
    storage.calls();
    for level in LEVELS {
        let reader = db.begin_with_isolation(level);
        assert_eq!(reader.read(KEY).unwrap(), Some(value.clone()));
        assert_eq!(
            storage.calls(),
            [Call::GetLock, Call::ReadCommitted],
            "{level:?}"
        );
    }
}

/// Lets the key's lock go at the read's first wait.
struct LetsGo<const OWN: bool> {
    storage: Arc<Noted<OWN>>,
    asked: AtomicUsize,
}

impl<const OWN: bool> BackoffStrategy for LetsGo<OWN> {
    fn backoff(&self, _attempt: u32) -> BackoffAction {
        if self.asked.fetch_add(1, Ordering::Relaxed) == 0 {
            self.storage.inner.delete_lock(KEY);
        }
        BackoffAction::Retry
    }
}

/// The lock of a transaction no database knows, which began before every timestamp: a read
/// cannot tell when it commits, and waits.
fn a_strangers() -> LockInfo {
    lock(7, 0)
}

/// A read that meets a lock it has to wait for asks its backoff, looks at the lock again and
/// then reads; `read` is what it calls of its storage.
fn a_read_that_meets_a_lock_waits_and_then_reads<const OWN: bool>(read: &[Call])
where
    Noted<OWN>: Storage + Default,
{
    let storage = Arc::new(Noted::<OWN>::default());
    let (mut db, value) = seeded(storage.clone());
    for level in LEVELS {
        let backoff = Arc::new(LetsGo {
            storage: storage.clone(),
            asked: AtomicUsize::new(0),
        });
        db.set_backoff(backoff.clone());
        storage.inner.put_lock(KEY, a_strangers()).unwrap();
        storage.calls();
        let reader = db.begin_with_isolation(level);
        assert_eq!(reader.read(KEY).unwrap(), Some(value.clone()), "{level:?}");
        assert_eq!(backoff.asked.load(Ordering::Relaxed), 1, "{level:?}");
        assert_eq!(storage.calls(), read, "{level:?}");
    }
}

#[test]
fn a_read_that_meets_a_lock_asks_its_backoff_looks_again_and_reads() {
    // The one call hands the lock out and reads the records itself after the wait, which
    // looked at the lock again.
    a_read_that_meets_a_lock_waits_and_then_reads::<true>(&[Call::ReadAt, Call::GetLock]);
    a_read_that_meets_a_lock_waits_and_then_reads::<false>(&[
        Call::GetLock,
        Call::GetLock,
        Call::ReadCommitted,
    ]);
}

/// Leaves the lock at the read's first wait; at its second the holder commits at
/// `commit_ts` and lets its lock go.
struct CommitsAtTheSecond<const OWN: bool> {
    storage: Arc<Noted<OWN>>,
    commit_ts: u64,
    asked: AtomicUsize,
}

impl<const OWN: bool> BackoffStrategy for CommitsAtTheSecond<OWN> {
    fn backoff(&self, _attempt: u32) -> BackoffAction {
        match self.asked.fetch_add(1, Ordering::Relaxed) {
            0 => BackoffAction::Retry,
            1 => {
                let store = &self.storage.inner;
                store.put_data(KEY, 0, Arc::new(b"the holder's".to_vec()));
                let committed = WriteInfo {
                    start_ts: 0,
                    kind: WriteKind::Put,
                };
                store.put_write(KEY, self.commit_ts, committed);
                store.delete_lock(KEY);
                BackoffAction::Retry
            }
            _ => BackoffAction::Abort,
        }
    }
}

/// A read waits for as long as the lock is held by a transaction that may commit into its
/// snapshot: it answers what the holder commits at its second wait, not what was there at
/// its first.
fn a_read_waits_while_the_lock_is_held<const OWN: bool>(read: &[Call])
where
    Noted<OWN>: Storage + Default,
{
    for level in LEVELS {
        let storage = Arc::new(Noted::<OWN>::default());
        let (mut db, _) = seeded(storage.clone());
        storage.inner.put_lock(KEY, a_strangers()).unwrap();
        // The holder's commit timestamp, taken before the reader begins.
        let backoff = Arc::new(CommitsAtTheSecond {
            storage: storage.clone(),
            commit_ts: db.ts_oracle().get_timestamp(),
            asked: AtomicUsize::new(0),
        });
        db.set_backoff(backoff.clone());
        storage.calls();
        let reader = db.begin_with_isolation(level);
        assert_eq!(
            reader.read(KEY).unwrap(),
            Some(b"the holder's".to_vec()),
            "{level:?}"
        );
        assert_eq!(backoff.asked.load(Ordering::Relaxed), 2, "{level:?}");
        assert_eq!(storage.calls(), read, "{level:?}");
    }
}

#[test]
fn a_read_waits_for_as_long_as_the_lock_is_held() {
    a_read_waits_while_the_lock_is_held::<true>(&[Call::ReadAt, Call::GetLock, Call::GetLock]);
    a_read_waits_while_the_lock_is_held::<false>(&[
        Call::GetLock,
        Call::GetLock,
        Call::GetLock,
        Call::ReadCommitted,
    ]);
}

/// Gives up at once.
struct GivesUp;

impl BackoffStrategy for GivesUp {
    fn backoff(&self, _attempt: u32) -> BackoffAction {
        BackoffAction::Abort
    }
}

fn a_read_that_gives_up_names_the_key_and_the_holder<const OWN: bool>(read: &[Call])
where
    Noted<OWN>: Storage + Default,
{
    let storage = Arc::new(Noted::<OWN>::default());
    let (mut db, _) = seeded(storage.clone());
    db.set_backoff(Arc::new(GivesUp));
    storage.inner.put_lock(KEY, a_strangers()).unwrap();
    storage.calls();
    for level in LEVELS {
        let reader = db.begin_with_isolation(level);
        let answer = reader.read(KEY);
        assert!(
            matches!(&answer, Err(MvccError::LockConflict { key, holder_txn: 7 }) if key == KEY),
            "{level:?}: not {answer:?}"
        );
        assert_eq!(storage.calls(), read, "{level:?}: nothing is read");
    }
}

#[test]
fn a_read_that_gives_up_reads_nothing_and_names_the_key_and_the_holder() {
    a_read_that_gives_up_names_the_key_and_the_holder::<true>(&[Call::ReadAt]);
    a_read_that_gives_up_names_the_key_and_the_holder::<false>(&[Call::GetLock]);
}

/// A Serializable transaction's read is in its read set whatever it found: a commit of the
/// key after it refuses the reader's own commit.
fn a_serializable_read_is_validated(found: &str, reader_of: impl Fn(&KovanMVCC, &Noted<true>)) {
    let storage = Arc::new(Noted::<true>::default());
    let (mut db, _) = seeded(storage.clone());
    db.set_backoff(Arc::new(GivesUp));
    let mut reader = db.begin_with_isolation(IsolationLevel::Serializable);
    reader.write(b"other", b"mine".to_vec()).unwrap();
    reader_of(&db, &storage);
    let read = reader.read(KEY);
    storage.inner.delete_lock(KEY);
    let mut writer = db.begin();
    writer.write(KEY, b"later".to_vec()).unwrap();
    writer.commit().unwrap();
    let committed = reader.commit();
    assert!(
        matches!(&committed, Err(MvccError::SerializationFailure { key, .. }) if key == KEY),
        "a read that {found} ({read:?}) was not validated: {committed:?}"
    );
}

#[test]
fn a_serializable_read_is_validated_whatever_it_found() {
    a_serializable_read_is_validated("answered a value", |_, _| {});
    a_serializable_read_is_validated("gave up on a lock", |_, storage| {
        storage.inner.put_lock(KEY, a_strangers()).unwrap();
    });
}
