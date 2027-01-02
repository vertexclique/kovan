use crate::error::MvccError;
use crate::lock_table::{LockInfo, Locks, claim};

use alloc::boxed::Box;
use alloc::format;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::mem::ManuallyDrop;

/// Represents the type of write operation
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteKind {
    Put,
    Delete,
    Rollback,
}

/// Information stored in the Write Column Family
#[derive(Debug, Clone)]
pub struct WriteInfo {
    pub start_ts: u64,
    pub kind: WriteKind,
}

/// The Value type for our storage (`Arc<Vec<u8>>` for efficient cloning)
pub type Value = Arc<Vec<u8>>;

use crate::versions::{Chain, Version};
use kovan::{Guard, pin};
use kovan_map::HopscotchMap;

/// Storage Trait
/// Defines the interface for the underlying storage engine.
pub trait Storage: Send + Sync {
    /// Get a lock for a key
    fn get_lock(&self, key: &[u8]) -> Option<LockInfo>;
    /// Acquire a lock for a key
    fn put_lock(&self, key: &[u8], lock: LockInfo) -> Result<(), MvccError>;
    /// Release a lock for a key
    fn delete_lock(&self, key: &[u8]);

    /// Get the latest write for a key with commit_ts <= ts (includes Rollback records)
    fn get_latest_write(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)>;
    /// Get the latest Put or Delete write for a key with commit_ts <= ts, skipping Rollbacks
    fn get_latest_commit(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)>;
    /// Record a write (commit). A record put at a `commit_ts` that is there already hides
    /// the older one until a collection takes it.
    fn put_write(&self, key: &[u8], commit_ts: u64, info: WriteInfo);

    /// The value the latest commit at or below `ts` left at the key: `None` where there is
    /// no such commit, or where it deleted the key. An error where there is none and a
    /// collection took records of the key ([`gc_floor`](Self::gc_floor)): what the key held
    /// at `ts` is not known any more.
    ///
    /// The provided body asks [`get_latest_commit`](Self::get_latest_commit) and then
    /// [`get_data`](Self::get_data); a storage that finds the value beside the record
    /// answers both in one call.
    fn read_committed(&self, key: &[u8], ts: u64) -> Result<Option<Vec<u8>>, MvccError> {
        let Some((commit_ts, info)) = self.get_latest_commit(key, ts) else {
            // The floor after the look, as `gc_floor` asks.
            return match taken(self.gc_floor(key)) {
                true => Err(collected(key, ts)),
                false => Ok(None),
            };
        };
        match info.kind {
            WriteKind::Put => match self.get_data(key, info.start_ts) {
                Some(value) => Ok(Some(value.as_ref().clone())),
                None => Err(missing_data(key, commit_ts)),
            },
            WriteKind::Delete => Ok(None),
            // `get_latest_commit` passes over Rollback records: a storage that answers one
            // is wrong, and the read says so.
            WriteKind::Rollback => Err(MvccError::StorageError(format!(
                "the storage answered a rollback as the latest commit of key '{}'",
                crate::error::render_key(key)
            ))),
        }
    }

    /// A read's two looks in one call: the key's lock, and then what
    /// [`read_committed`](Self::read_committed) answers at `ts`.
    ///
    /// A lock of a transaction that began at or below `ts` is handed to `held` before
    /// anything else is read: `held` waits while its holder may still commit at or below
    /// `ts`, and its `Err` is the read's answer. After its `Ok` the records are read with
    /// no other look at the lock, which may still be there: its holder commits above `ts`.
    /// An implementation calls `held` with nothing of its own held (a guard, a latch):
    /// `held` calls the storage again, and may take long.
    ///
    /// The provided body asks [`get_lock`](Self::get_lock) and then `read_committed`; a
    /// storage whose two lookups share something (a guard, a latch, a round trip) answers
    /// both in one call. The lock is looked at first, in every implementation: a commit
    /// writes its record before it lets its lock go, so a read that looked at the records
    /// first could find neither.
    fn read_at(
        &self,
        key: &[u8],
        ts: u64,
        held: &dyn Fn(LockInfo) -> Result<(), MvccError>,
    ) -> Result<Option<Vec<u8>>, MvccError> {
        if let Some(lock) = self.get_lock(key)
            && lock.start_ts <= ts
        {
            held(lock)?;
        }
        self.read_committed(key, ts)
    }

    /// Get data for a key at a specific start_ts
    fn get_data(&self, key: &[u8], start_ts: u64) -> Option<Value>;
    /// Write data for a key at a specific start_ts
    fn put_data(&self, key: &[u8], start_ts: u64, value: Value);
    /// Delete data for a key at a specific start_ts
    fn delete_data(&self, key: &[u8], start_ts: u64);

    /// GC: Remove write records with commit_ts < watermark, keeping the latest visible version.
    /// Returns the number of records removed.
    ///
    /// A storage that names its floor ([`gc_floor`](Self::gc_floor)) raises it to the
    /// `commit_ts` it keeps before it removes a record.
    fn gc_writes(&self, _key: &[u8], _watermark: u64) -> usize {
        0
    }

    /// GC: Remove data versions with start_ts < watermark that are no longer referenced.
    /// Returns the number of versions removed.
    fn gc_data(&self, _key: &[u8], _watermark: u64) -> usize {
        0
    }

    /// GC: Scan all keys that have write records (for incremental GC cursor).
    fn scan_write_keys(&self) -> Vec<Vec<u8>> {
        vec![]
    }

    /// The greatest `commit_ts` a collection of the key's records kept, under which it took
    /// every record: 0 for a key no collection cut.
    ///
    /// A collection raises it before it removes a record. So whoever finds no commit at or
    /// below a timestamp, and after that look a floor of 0, knows that the key had none.
    /// Under any other floor the commit it looked for may have been collected: the commit
    /// the floor names would have been found, unless the look was under it, or a Rollback
    /// record put over it hides it. [`get_latest_commit`](Self::get_latest_commit) and
    /// [`get_latest_write`](Self::get_latest_write) answer `None` in both cases.
    ///
    /// `None`, the provided answer, is of a storage that does not say: a read of it that
    /// finds no commit answers "no value".
    fn gc_floor(&self, _key: &[u8]) -> Option<u64> {
        None
    }
}

/// Whether a collection took records of a key, by the key's floor loaded after a look that
/// found no commit: then the commit looked for may be gone, and the read answers an error.
/// Not under a floor of 0, and not where the storage names no floor.
#[inline]
fn taken(floor: Option<u64>) -> bool {
    !matches!(floor, None | Some(0))
}

/// The error of a read whose records a collection took.
// vertexia: a `StorageError` until 0.3 gives it a variant of its own; programs built on 0.2
// match `MvccError` exhaustively.
#[cold]
#[inline(never)]
fn collected(key: &[u8], ts: u64) -> MvccError {
    MvccError::StorageError(format!(
        "the versions of key '{}' at timestamp {} were collected; begin the transaction again",
        crate::error::render_key(key),
        ts
    ))
}

/// The error of a commit whose data the storage no longer has.
pub(crate) fn missing_data(key: &[u8], commit_ts: u64) -> MvccError {
    MvccError::StorageError(format!(
        "the data of key '{}' committed at {} is missing",
        crate::error::render_key(key),
        commit_ts
    ))
}

/// What the latest commit at or below `ts` left in the key's chain: its record, and the value
/// beside it, copied under the guard.
///
/// Inlined: as a call its answer is copied twice on the way out, each time with loads that
/// wait for the stores before them.
#[inline(always)]
fn value_at(
    chain: &Chain,
    key: &[u8],
    ts: u64,
    guard: &Guard,
) -> Result<Option<Vec<u8>>, MvccError> {
    // One exit for the two errors: with an exit each, every read's answer is built aside and
    // copied out.
    let data_of = match chain.latest_commit(ts, guard) {
        Some(at) if at.kind() == WriteKind::Delete => return Ok(None),
        Some(at) => match chain.value_of(at, guard) {
            Some(value) => return Ok(Some(value.as_ref().clone())),
            None => Some(at.commit_ts()),
        },
        // The floor after the walk.
        None if !taken(Some(chain.floor())) => return Ok(None),
        None => None,
    };
    Err(unanswered(key, ts, data_of))
}

/// The error of a read without an answer: the data of the commit at `data_of` is missing,
/// or, with none, a collection took the versions of `ts`.
#[cold]
#[inline(never)]
fn unanswered(key: &[u8], ts: u64, data_of: Option<u64>) -> MvccError {
    data_of.map_or_else(
        || collected(key, ts),
        |commit_ts| missing_data(key, commit_ts),
    )
}

/// A key's chain in the map: made with the key's first version, freed with the storage, and
/// never taken out of the map before.
#[derive(Clone, Copy)]
struct ChainPtr(*const Chain);

// SAFETY: a chain is shared by every thread that reaches the storage, and its versions hold
// what `Value` holds.
unsafe impl Send for ChainPtr {}
// SAFETY: as above.
unsafe impl Sync for ChainPtr {}

/// In-Memory Storage Implementation
///
/// The locks are a map of their own. A key's records and data are one chain of its
/// versions, which no call locks: a read is one lookup of the key and a walk of the chain,
/// and a write changes the chain with compare-exchanges.
///
/// The versions a collection, a rollback or a second `put_data` at one `start_ts` takes out
/// are freed, their values with them, once no call that began before can still read them:
/// when the thread's batch of retired nodes fills, at its [`kovan::flush`], or at its end.
/// The storage never flushes by itself: a collector of large values that wants their memory
/// back sooner calls [`kovan::flush`] after it collects.
pub struct InMemoryStorage {
    /// CF_LOCK: Key -> LockInfo
    locks: Locks,

    /// CF_WRITE and CF_DATA: Key -> its versions. Taken out by the drop alone.
    chains: ManuallyDrop<HopscotchMap<Vec<u8>, ChainPtr>>,
}

impl InMemoryStorage {
    pub fn new() -> Self {
        Self {
            locks: HopscotchMap::new(),
            chains: ManuallyDrop::new(HopscotchMap::new()),
        }
    }

    /// What `f` makes of the key's chain; `None`, and no guard of its own, for a key without
    /// one. The chain's guard is nested in the lookup's.
    fn on_chain<R>(&self, key: &[u8], f: impl FnOnce(&Chain, &Guard) -> R) -> Option<R> {
        // SAFETY: a chain in the map lives as long as the storage.
        self.chains
            .get_with(key, |chain| f(unsafe { &*chain.0 }, &pin()))
    }

    /// The rest of a read at `ts` that met `lock`, with no guard held: what `held` says, and
    /// then the records.
    ///
    /// Out of line: a read that meets no such lock, the common one, runs none of it.
    #[cold]
    #[inline(never)]
    fn read_behind(
        &self,
        key: &[u8],
        ts: u64,
        lock: LockInfo,
        held: &dyn Fn(LockInfo) -> Result<(), MvccError>,
    ) -> Result<Option<Vec<u8>>, MvccError> {
        held(lock)?;
        self.read_committed(key, ts)
    }

    /// The key's chain, made if the key has none.
    fn chain_or_new(&self, key: &[u8]) -> &Chain {
        let there = self.chains.get(key).unwrap_or_else(|| {
            let new = Box::into_raw(Box::new(Chain::new()));
            match self.chains.insert_if_absent(key.to_vec(), ChainPtr(new)) {
                None => ChainPtr(new),
                Some(there) => {
                    // SAFETY: another thread's chain is the key's: this one never entered
                    // the map.
                    drop(unsafe { Box::from_raw(new) });
                    there
                }
            }
        });
        // SAFETY: a chain in the map lives as long as the storage.
        unsafe { &*there.0 }
    }
}

impl Default for InMemoryStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for InMemoryStorage {
    fn drop(&mut self) {
        // SAFETY: taken once, here, and not used again.
        let chains = unsafe { ManuallyDrop::take(&mut self.chains) };
        // By value: the walk of a map that is its caller's alone takes no guard, so the drop
        // needs no thread ID.
        for (_, chain) in chains {
            // SAFETY: no other thread reaches the storage any more, and a chain is in the
            // map once.
            drop(unsafe { Box::from_raw(chain.0.cast_mut()) });
        }
    }
}

impl Storage for InMemoryStorage {
    fn get_lock(&self, key: &[u8]) -> Option<LockInfo> {
        self.locks.get(key)
    }

    fn put_lock(&self, key: &[u8], lock: LockInfo) -> Result<(), MvccError> {
        claim(&self.locks, key, lock)
    }

    fn delete_lock(&self, key: &[u8]) {
        self.locks.remove(key);
    }

    fn put_write(&self, key: &[u8], commit_ts: u64, info: WriteInfo) {
        let guard = pin();
        self.chain_or_new(key).put_write(commit_ts, &info, &guard);
    }

    /// Find the latest write with commit_ts <= ts
    fn get_latest_write(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        self.on_chain(key, |chain, guard| {
            chain.latest_write(ts, guard).map(Version::record)
        })?
    }

    /// Find the latest Put or Delete write with commit_ts <= ts, skipping Rollback records
    fn get_latest_commit(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        self.on_chain(key, |chain, guard| {
            chain.latest_commit(ts, guard).map(Version::record)
        })?
    }

    /// One lookup of the key: the record, and the value beside it, copied under the guard.
    fn read_committed(&self, key: &[u8], ts: u64) -> Result<Option<Vec<u8>>, MvccError> {
        // The chain and a guard for it out of the lookup, and the walk after it: an answer
        // made inside the lookup is copied on its way out. The guard is nested in the
        // lookup's, and a key without a chain takes none.
        match self.chains.get_with(key, |chain| (chain.0, pin())) {
            // SAFETY: a chain in the map lives as long as the storage.
            Some((chain, guard)) => value_at(unsafe { &*chain }, key, ts, &guard),
            None => Ok(None),
        }
    }

    /// One guard for the two lookups: each map's own is nested in it, and the chain is
    /// walked under it. The answer is written once, where the caller's lies.
    fn read_at(
        &self,
        key: &[u8],
        ts: u64,
        held: &dyn Fn(LockInfo) -> Result<(), MvccError>,
    ) -> Result<Option<Vec<u8>>, MvccError> {
        let guard = pin();
        let below = |lock: &LockInfo| (lock.start_ts <= ts).then(|| lock.clone());
        if let Some(lock) = self.locks.get_with(key, below).flatten() {
            drop(guard);
            return self.read_behind(key, ts, lock, held);
        }
        // The chain out of the lookup and the walk after it: an answer made inside the lookup
        // is copied on its way out.
        match self.chains.get_with(key, |chain| chain.0) {
            // SAFETY: a chain in the map lives as long as the storage.
            Some(chain) => value_at(unsafe { &*chain }, key, ts, &guard),
            None => Ok(None),
        }
    }

    fn gc_floor(&self, key: &[u8]) -> Option<u64> {
        // SAFETY: a chain in the map lives as long as the storage.
        let floor = |chain: &ChainPtr| unsafe { &*chain.0 }.floor();
        Some(self.chains.get_with(key, floor).unwrap_or(0))
    }

    fn put_data(&self, key: &[u8], start_ts: u64, value: Value) {
        let guard = pin();
        self.chain_or_new(key).put_data(start_ts, value, &guard);
    }

    fn get_data(&self, key: &[u8], start_ts: u64) -> Option<Value> {
        self.on_chain(key, |chain, guard| chain.data_at(start_ts, guard).cloned())?
    }

    fn delete_data(&self, key: &[u8], start_ts: u64) {
        self.on_chain(key, |chain, guard| chain.delete_data(start_ts, guard));
    }

    /// Every read at or above the watermark finds its version at or above the latest commit
    /// at or below it, so the records under that commit go; a Rollback record is no version
    /// and keeps nothing.
    fn gc_writes(&self, key: &[u8], watermark: u64) -> usize {
        self.on_chain(key, |chain, guard| chain.gc_writes(watermark, guard))
            .unwrap_or(0)
    }

    /// The data the latest commit at or below the watermark names is the oldest any read can
    /// load: the data under it goes. Data no commit names (a prewrite in progress) is never
    /// under it: a prewrite below a commit of its key fails its write-write check.
    fn gc_data(&self, key: &[u8], watermark: u64) -> usize {
        self.on_chain(key, |chain, guard| chain.gc_data(watermark, guard))
            .unwrap_or(0)
    }

    fn scan_write_keys(&self) -> Vec<Vec<u8>> {
        let guard = pin();
        let mut keys = Vec::new();
        let walked: Result<(), core::convert::Infallible> =
            self.chains.try_for_each(|key, chain| {
                // SAFETY: a chain in the map lives as long as the storage.
                if unsafe { &*chain.0 }.has_records(&guard) {
                    keys.push(key.clone());
                }
                Ok(())
            });
        let Ok(()) = walked;
        keys
    }
}
