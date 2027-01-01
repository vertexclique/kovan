use crate::backoff::{BackoffAction, BackoffStrategy, DefaultBackoff};
use crate::error::MvccError;
use crate::lock_table::{LockInfo, LockType};
use crate::storage::{InMemoryStorage, Storage, Value};
use crate::sync::AtomicU64;
use crate::timestamp_oracle::{LocalTimestampOracle, TimestampOracle};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{Ordering, fence};
use kovan_map::HopscotchMap;

mod commit;
#[cfg(all(test, not(feature = "shuttle")))]
mod horizon_tests;
mod ids;
mod registry;

use registry::{ASKING, OPEN, STAMPING, TxnWord};
pub use registry::{ActiveTxnRegistry, InflightWriteRegistry};

/// A timestamp from the oracle, recorded in `issued`, the instance's greatest
/// one taken: every timestamp the oracle hands out later is above it.
fn take_timestamp(oracle: &dyn TimestampOracle, issued: &AtomicU64) -> u64 {
    let ts = oracle.get_timestamp();
    issued.fetch_max(ts, Ordering::SeqCst);
    ts
}

/// Transaction isolation level.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum IsolationLevel {
    /// Each statement sees a fresh snapshot (per-read freshness). PostgreSQL default.
    #[default]
    ReadCommitted,
    /// Entire transaction uses one snapshot (standard SI behavior).
    RepeatableRead,
    /// SI + detection of serialization anomalies (write skew prevention).
    Serializable,
}

/// A place where a unit test runs another thread's part (`horizon_tests`); nothing in any
/// other build.
macro_rules! step {
    ($step:ident) => {
        #[cfg(all(test, not(feature = "shuttle")))]
        horizon_tests::at(horizon_tests::Step::$step);
    };
}

/// KovanMVCC (Percolator-style)
pub struct KovanMVCC {
    // NOTE: Debug manually implemented below
    storage: Arc<dyn Storage>,
    ts_oracle: Arc<dyn TimestampOracle>,
    backoff: Arc<dyn BackoffStrategy>,
    active_txns: Arc<ActiveTxnRegistry>,
    /// In-flight write transactions (see `InflightWriteRegistry`). The
    /// embedder registers a writer at its first write intent; kovan
    /// unregisters it when its effects are durably visible (at `commit`
    /// standalone, or via `mark_txn_applied` in external-apply mode).
    inflight_writes: Arc<InflightWriteRegistry>,
    /// The greatest timestamp this instance has taken from its oracle, a
    /// bound below every timestamp the oracle hands out after it (see
    /// `gc_watermark`).
    issued: Arc<AtomicU64>,
    /// When true, `commit` leaves the writer registered for the embedder to
    /// `mark_txn_applied` after its external physical apply; when false
    /// (default) commit unregisters immediately (standalone contract).
    external_apply: bool,
    /// Where each transaction's ID comes from.
    ids: ids::Ids,
}

impl core::fmt::Debug for KovanMVCC {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("KovanMVCC")
            .field("active_txns", &self.active_txns.len())
            .finish()
    }
}

impl KovanMVCC {
    pub fn new() -> Self {
        Self::with_oracle(Arc::new(LocalTimestampOracle::new()))
    }
}

impl Default for KovanMVCC {
    fn default() -> Self {
        Self::new()
    }
}

impl KovanMVCC {
    pub fn with_oracle(ts_oracle: Arc<dyn TimestampOracle>) -> Self {
        Self {
            storage: Arc::new(InMemoryStorage::new()),
            ts_oracle,
            backoff: Arc::new(DefaultBackoff),
            active_txns: Arc::new(ActiveTxnRegistry::new()),
            inflight_writes: Arc::new(InflightWriteRegistry::new()),
            external_apply: false,
            issued: Arc::new(AtomicU64::new(0)),
            ids: ids::Ids::new(),
        }
    }

    pub fn with_storage(storage: Arc<dyn Storage>) -> Self {
        Self {
            storage,
            ts_oracle: Arc::new(LocalTimestampOracle::new()),
            backoff: Arc::new(DefaultBackoff),
            active_txns: Arc::new(ActiveTxnRegistry::new()),
            inflight_writes: Arc::new(InflightWriteRegistry::new()),
            external_apply: false,
            issued: Arc::new(AtomicU64::new(0)),
            ids: ids::Ids::new(),
        }
    }

    pub fn with_storage_and_oracle(
        storage: Arc<dyn Storage>,
        ts_oracle: Arc<dyn TimestampOracle>,
    ) -> Self {
        Self {
            storage,
            ts_oracle,
            backoff: Arc::new(DefaultBackoff),
            active_txns: Arc::new(ActiveTxnRegistry::new()),
            inflight_writes: Arc::new(InflightWriteRegistry::new()),
            external_apply: false,
            issued: Arc::new(AtomicU64::new(0)),
            ids: ids::Ids::new(),
        }
    }

    /// Set a custom backoff strategy.
    pub fn set_backoff(&mut self, backoff: Arc<dyn BackoffStrategy>) {
        self.backoff = backoff;
    }

    /// Get a reference to the active transaction registry.
    pub fn active_txns(&self) -> &Arc<ActiveTxnRegistry> {
        &self.active_txns
    }

    /// Get a reference to the in-flight write registry.
    pub fn inflight_writes(&self) -> &Arc<InflightWriteRegistry> {
        &self.inflight_writes
    }

    /// Enable external-apply mode: `commit` leaves each commit_ts pending for
    /// the embedder to `mark_txn_applied` after its own physical apply is
    /// durably visible. Off by default (commit self-completes). Set once at
    /// construction time by an embedder that applies effects outside kovan.
    pub fn set_external_apply(&mut self, enabled: bool) {
        self.external_apply = enabled;
    }

    /// Signal that write txn `txn_id`'s external physical effects are now
    /// durably visible to readers. Removes the transaction's in-flight
    /// registration, with `external_apply` or without: without it `commit`
    /// has removed it already and the call finds nothing. Idempotent.
    pub fn mark_txn_applied(&self, txn_id: u128) {
        self.inflight_writes.unregister(txn_id);
    }

    /// The read horizon a snapshot read pins to: `oracle_now`, bounded
    /// strictly below any in-flight writer, resolved via a BOUNDED TTAS
    /// spin. Semantics:
    /// - No in-flight writer (OLAP / quiesced): returns `oracle_now` after
    ///   one pass over the empty registry. Zero spin, zero syscall.
    /// - An in-flight writer started at/below `oracle_now` (it might commit
    ///   into this snapshot but its apply may be mid-flight): spin briefly
    ///   with exponential PAUSE backoff to let short OLTP writers land, so
    ///   the reader stays fresh. If the writer drains, return `oracle_now`.
    /// - If a writer persists past the spin cap (a long writer, or a
    ///   descheduled one - priority inversion): STOP spinning and pin the
    ///   read strictly below it (`min_ts - 1`), returning a consistent
    ///   snapshot just before it. NEVER blocks, never holds a lock, always
    ///   makes progress, no syscall on the hot path. This makes context
    ///   switches and priority inversion harmless: the worst case is a
    ///   slightly older (still consistent) snapshot, never a stall.
    ///
    /// The answer alone holds no collection back: one at [`gc_watermark`]
    /// waits for the caller's registration, at its `start_ts`, and can take
    /// a version the snapshot at a lower answer needs once the writer above
    /// it was applied. A transaction of this database asks
    /// [`Txn::safe_read_ts`], which holds its answer until the transaction
    /// ends.
    ///
    /// [`gc_watermark`]: Self::gc_watermark
    #[inline]
    pub fn safe_read_ts(&self, oracle_now: u64) -> u64 {
        self.inflight_writes.horizon(oracle_now)
    }

    /// The watermark a GC may collect versions below (`Storage::gc_writes`,
    /// `Storage::gc_data`): no active transaction reads below it, nor any
    /// that begins after.
    ///
    /// It is the least `start_ts` in the active registry, bounded by the
    /// greatest timestamp taken before the registry's walk. A transaction
    /// registers before it takes its `start_ts` (under a bound of its own, at
    /// most that `start_ts`), so one the walk misses registered after the
    /// walk began, and the oracle hands it a `start_ts` above the bound.
    ///
    /// Once a writer was registered in flight, a transaction can read below
    /// its `start_ts`, at an answer of [`Txn::safe_read_ts`]. The watermark
    /// waits for those reads too: it is then also at or below the `start_ts`
    /// of every writer in flight, and what a second walk of the active
    /// registry finds, where such a transaction holds its answer.
    pub fn gc_watermark(&self) -> u64 {
        step!(Called);
        // GC0, GC1
        let bound = self.issued.load(Ordering::SeqCst);
        let least = self
            .active_txns
            .min_active_ts()
            .map_or(bound, |least| least.min(bound));
        step!(Walked);
        // GE
        if self.inflight_writes.used() {
            self.watermark_under_horizons(least)
        } else {
            least
        }
    }

    /// GF0 to GA1: the watermark where a transaction may read at an answer of
    /// [`Txn::safe_read_ts`], below the writer `w` it found in flight. `least` is the first
    /// walk's answer, bounded.
    ///
    /// `w` began at or below the bound, or the bound is below the answer. The first walk
    /// met `w`, or `w` had left the active registry and was in flight before this one's walk
    /// of the writers began. That walk meets `w` then, or `w` was applied before its end:
    /// after the transaction asked, and so after it put [`ASKING`] in its word, which the
    /// second walk of the active registry reads, or the answer in its place. Two walks miss
    /// one of these whichever two they are.
    #[cold]
    #[inline(never)]
    fn watermark_under_horizons(&self, least: u64) -> u64 {
        // GF0, GF1
        let in_flight = self.inflight_writes.min_ts();
        // Between the walk that found a writer applied and the load of the word of the
        // transaction that had found it in flight; `Txn::safe_read_ts` has the other one,
        // between its store and its walk. Of the two fences one comes first: the second walk
        // reads that store, or the transaction's walk comes after this one's and finds the
        // writer applied too.
        fence(Ordering::SeqCst);
        step!(Scanned);
        // GA0, GA1
        let held = self.active_txns.min_active_ts();
        [in_flight, held]
            .into_iter()
            .flatten()
            .fold(least, u64::min)
    }

    /// Get a reference to the timestamp oracle.
    pub fn ts_oracle(&self) -> &Arc<dyn TimestampOracle> {
        &self.ts_oracle
    }

    /// Get a reference to the storage backend.
    pub fn storage(&self) -> &Arc<dyn Storage> {
        &self.storage
    }

    /// Begin a transaction with the default isolation level (ReadCommitted).
    ///
    /// This matches the PostgreSQL default. Use `begin_with_isolation()` for
    /// other levels (e.g., RepeatableRead for snapshot isolation).
    pub fn begin(&self) -> Txn {
        self.begin_with_isolation(IsolationLevel::ReadCommitted)
    }

    pub fn begin_with_isolation(&self, isolation_level: IsolationLevel) -> Txn {
        let txn_id = self.ids.next(&*self.ts_oracle, &self.issued);

        // BG0: entered before start_ts is taken, under a bound at most start_ts, so no GC
        // watermark passes this transaction between the two steps (`gc_watermark`).
        let word = Arc::new(TxnWord {
            begun: AtomicU64::new(self.issued.load(Ordering::SeqCst)),
            stamp: AtomicU64::new(OPEN),
        });
        self.active_txns.enter(txn_id, Arc::clone(&word));
        // Built before the oracle is asked: a panic of the oracle drops it, and its drop
        // takes the entry out again.
        let mut txn = Txn {
            txn_id,
            start_ts: 0,
            word,
            storage: self.storage.clone(),
            ts_oracle: self.ts_oracle.clone(),
            backoff: self.backoff.clone(),
            active_txns: self.active_txns.clone(),
            inflight_writes: self.inflight_writes.clone(),
            external_apply: self.external_apply,
            issued: self.issued.clone(),
            writes: None,
            primary_key: None,
            end: End::Open,
            isolation_level,
            read_set: (isolation_level == IsolationLevel::Serializable).then(HopscotchMap::new),
        };
        // BG1
        txn.start_ts = take_timestamp(&*self.ts_oracle, &self.issued);
        // BG2. Relaxed: a walk that still loads the bound answers a lower watermark.
        txn.word.begun.store(txn.start_ts, Ordering::Relaxed);
        txn
    }
}

/// How far a transaction's end has come.
#[derive(Clone, Copy, PartialEq, Eq)]
enum End {
    /// `commit` was not called: the transaction holds no lock.
    Open,
    /// `commit` is running, or a panic unwinds out of it.
    Committing,
    /// Its keys are settled.
    Done,
}

/// A transaction's buffered writes: key -> (lock type, value).
type WriteBuffer = HopscotchMap<Vec<u8>, (LockType, Option<Value>)>;

pub struct Txn {
    txn_id: u128,
    start_ts: u64,
    /// What other transactions read of this one, shared with the active registry's entry.
    word: Arc<TxnWord>,
    storage: Arc<dyn Storage>,
    ts_oracle: Arc<dyn TimestampOracle>,
    backoff: Arc<dyn BackoffStrategy>,
    active_txns: Arc<ActiveTxnRegistry>,
    /// In-flight write registry shared with KovanMVCC.
    inflight_writes: Arc<InflightWriteRegistry>,
    /// Whether commit leaves the writer registered for external apply.
    external_apply: bool,
    /// The instance's greatest timestamp taken (`KovanMVCC::issued`).
    issued: Arc<AtomicU64>,
    /// Buffered writes: key -> (lock_type, value). Built by the first write, so a
    /// transaction that buffers none allocates no map and reclaims none when it ends.
    writes: Option<WriteBuffer>,
    /// Primary key for 2PC
    primary_key: Option<Vec<u8>>,
    /// How far the end has come: what `Drop` has left to do.
    end: End,
    /// Isolation level for this transaction
    isolation_level: IsolationLevel,
    /// Read-set for Serializable: keys read during the transaction
    read_set: Option<HopscotchMap<Vec<u8>, ()>>,
}

impl Txn {
    /// Get the transaction ID: its own among all transactions that share a storage.
    ///
    /// A random UUID with `std`. Without it, one timestamp of the database's oracle in the
    /// high 64 bits and a count in the low ones (see the crate docs, "Without `std`").
    pub fn txn_id(&self) -> u128 {
        self.txn_id
    }

    /// Get the start timestamp.
    pub fn start_ts(&self) -> u64 {
        self.start_ts
    }

    /// Get the isolation level.
    pub fn isolation_level(&self) -> IsolationLevel {
        self.isolation_level
    }

    /// The timestamp this transaction's snapshot reads may use while writers are
    /// in flight: [`KovanMVCC::safe_read_ts`] of its `start_ts`, held until the
    /// transaction ends.
    ///
    /// No collection at [`KovanMVCC::gc_watermark`] takes a version that a read
    /// at an answer of this method needs (`Storage::read_committed`), from the
    /// call until the transaction is committed or dropped. A later call can
    /// answer another timestamp; every answer stays held. A collection at
    /// another watermark ([`ActiveTxnRegistry::min_active_ts_bounded`], or one
    /// of the program's own) is not held back, and a read under it answers an
    /// error ([`read`](Self::read)).
    ///
    /// Each writer in flight has to be a transaction of this database, registered
    /// with its own id and `start_ts` before it commits (the registry's contract).
    /// `&mut self`: two calls at once on one transaction could leave a
    /// collection free to pass the answer of one.
    pub fn safe_read_ts(&mut self) -> u64 {
        let begun = &self.word.begun;
        // HP0. Relaxed: this thread wrote what it loads, and the fence orders the store.
        let held = begun.load(Ordering::Relaxed);
        begun.store(ASKING, Ordering::Relaxed);
        // Between the store and the walk of the writers (`watermark_under_horizons` has the
        // other one): a watermark that finds the writer above the answer applied reads the
        // store.
        fence(Ordering::SeqCst);
        // HZ1 to HZ4
        let horizon = self.inflight_writes.horizon(self.start_ts);
        step!(Asked);
        // HP2. The least: an earlier answer stays held. Relaxed: a walk that still loads
        // `ASKING` answers a lower watermark.
        begun.store(held.min(horizon), Ordering::Relaxed);
        horizon
    }

    /// Get operation (Snapshot Read): the key's value in the snapshot, or
    /// `None` when it holds none there.
    ///
    /// Behavior varies by isolation level:
    /// - ReadCommitted: uses a fresh timestamp per read call
    /// - RepeatableRead: uses start_ts (standard SI)
    /// - Serializable: uses start_ts + tracks key in read_set
    ///
    /// A key locked by another transaction whose `commit_ts` is at or below the
    /// read's timestamp, and whose record is not written yet, is about to
    /// commit into the snapshot, so the read waits as the backoff strategy says;
    /// when it gives up, the answer is [`MvccError::LockConflict`], never a guess.
    /// A lock whose holder has not asked for its `commit_ts`, or has one above the
    /// read's timestamp, does not hold the read up: that holder commits above it.
    /// A holder that is asking for its `commit_ts` at that moment is given one by
    /// the read, above the read's timestamp, and commits with it.
    ///
    /// A collection at a watermark above this transaction's timestamp
    /// ([`ActiveTxnRegistry::min_active_ts_bounded`], or a watermark of the
    /// program's own) can take the versions of its snapshot. A read that then
    /// finds none of the key answers [`MvccError::StorageError`], which says
    /// that its versions were collected, and never `None` for a key that had a
    /// value there: begin the transaction again. A collection at
    /// [`KovanMVCC::gc_watermark`] waits for every open transaction, and no
    /// read meets that error under it.
    pub fn read(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>, MvccError> {
        let key = key.as_ref();
        // The write buffer first (read-your-own-writes). A transaction that buffered no
        // write has no map to look in: no load, no kovan pin.
        if let Some(writes) = self.buffered()
            && let Some((_, value)) = writes.get(key)
        {
            self.track(key);
            return Ok(value.map(|value| value.as_ref().clone()));
        }
        // RO
        let read_ts = match self.isolation_level {
            IsolationLevel::ReadCommitted => take_timestamp(&*self.ts_oracle, &self.issued),
            IsolationLevel::RepeatableRead | IsolationLevel::Serializable => self.start_ts,
        };
        // Tracked whatever the read finds: a miss (phantom prevention), and a lock it gives
        // up on, which a Serializable commit then validates.
        self.track(key);
        // RL, then RW and RD: one call of the storage, which writes its answer where the
        // caller's lies.
        let held = move |lock| self.wait_for(key, read_ts, lock);
        self.storage.read_at(key, read_ts, &held)
    }

    /// RL: the lock on `key` of a transaction that began at or before `read_ts`. One that
    /// began later commits above it and holds no read at `read_ts` up.
    fn lock_below(&self, key: &[u8], read_ts: u64) -> Option<LockInfo> {
        self.storage
            .get_lock(key)
            .filter(|lock| lock.start_ts <= read_ts)
    }

    /// What a read at `read_ts` does about `lock`: waits while its holder, and each one the
    /// key has after it, may commit into the read's snapshot.
    ///
    /// Out of line: a read that meets no such lock, the common one, runs none of it and
    /// keeps none of its state.
    #[cold]
    #[inline(never)]
    fn wait_for(&self, key: &[u8], read_ts: u64, lock: LockInfo) -> Result<(), MvccError> {
        let mut attempts = 0u32;
        let mut held = Some(lock);
        while let Some(lock) = held
            // RH, GT, GW: its holder commits at or below that timestamp, or nothing says.
            && !self
                .stamp_of(lock.txn_id)
                .is_some_and(|stamp| stamp == OPEN || stamp > read_ts)
        {
            match self.backoff.backoff(attempts) {
                BackoffAction::Retry => {}
                BackoffAction::Yield => kovan::yield_now(),
                BackoffAction::Abort => {
                    // The holder commits into this snapshot, so no answer would be
                    // sound: the caller decides. The read tracked the key, so a
                    // Serializable commit validates it.
                    return Err(MvccError::LockConflict {
                        key: key.to_vec(),
                        holder_txn: lock.txn_id,
                    });
                }
            }
            attempts += 1;
            held = self.lock_below(key, read_ts);
        }
        Ok(())
    }

    pub fn write(&mut self, key: impl AsRef<[u8]>, value: Vec<u8>) -> Result<(), MvccError> {
        let key = key.as_ref();
        self.writes
            .get_or_insert_with(HopscotchMap::new)
            .insert(key.to_vec(), (LockType::Put, Some(Arc::new(value))));
        if self.primary_key.is_none() {
            self.primary_key = Some(key.to_vec());
        }
        Ok(())
    }

    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Result<(), MvccError> {
        let key = key.as_ref();
        self.writes
            .get_or_insert_with(HopscotchMap::new)
            .insert(key.to_vec(), (LockType::Delete, None));
        if self.primary_key.is_none() {
            self.primary_key = Some(key.to_vec());
        }
        Ok(())
    }

    /// The buffered writes, `None` when the transaction buffered none.
    fn buffered(&self) -> Option<&WriteBuffer> {
        self.writes.as_ref().filter(|writes| !writes.is_empty())
    }

    /// Commits the buffered writes, all of them or none, and answers the `commit_ts`
    /// (the `start_ts` of a transaction that buffered no write).
    ///
    /// It waits for no other transaction. It fails with
    /// [`MvccError::LockConflict`] or [`MvccError::WriteConflict`] when another
    /// transaction holds or has committed a key it writes, and a Serializable one with
    /// [`MvccError::SerializationFailure`] when a key it read was committed between its
    /// two timestamps, or [`MvccError::LockConflict`] when such a key is locked by a
    /// transaction this database does not know. A failed commit leaves nothing behind.
    ///
    /// A panic of the storage or of the oracle inside it unwinds to the caller with the
    /// transaction whole or gone: if the primary key's record was written the other keys
    /// are committed too, and if not, every key is rolled back.
    ///
    /// On a thread that gets no kovan thread ID, every one being in use, a commit panics
    /// before it takes a lock, as each call that pins does, and so does the drop of a
    /// transaction. The transaction is over all the same: no watermark waits for it.
    pub fn commit(mut self) -> Result<u64, MvccError> {
        self.end = End::Committing;
        let result = self.commit_registered();
        self.end = End::Done;
        // UR. Only now: until its keys are settled, a GC watermark must not pass this
        // transaction, and a validation that finds its lock must find its word.
        self.leave();
        result
    }

    /// UR, DR1: out of the active registry, or marked as ended where the removal cannot
    /// run (see [`Ending`]).
    fn leave(&self) {
        let ending = Ending(self);
        self.active_txns.unregister(self.txn_id);
        core::mem::forget(ending);
    }

    /// The word of the transaction `txn_id` of this database, settled.
    fn stamp_of(&self, txn_id: u128) -> Option<u64> {
        self.active_txns
            .stamp_of(txn_id, || take_timestamp(&*self.ts_oracle, &self.issued))
    }

    /// Records that this Serializable transaction read `key`. Only a key not already
    /// tracked is owned: a transaction that reads one key again and again allocates once.
    ///
    /// Inlined: as a call it costs a read without a read set 18 instructions.
    #[inline(always)]
    fn track(&self, key: &[u8]) {
        if let Some(read_set) = &self.read_set
            && !read_set.contains_key(key)
        {
            read_set.insert(key.to_vec(), ());
        }
    }
}

/// What a transaction that ends holds while it takes its entry out of the active registry.
///
/// The removal is a map operation, which pins, and a thread that can get no kovan thread ID
/// panics there. Dropped by that unwinding, this marks the transaction's own word as ended,
/// which needs no pin: no watermark counts the entry, and the registry's next walk takes it
/// out. Forgotten once the entry is out, it does nothing. It holds the transaction and
/// nothing of it, so an end that goes through loads nothing for it.
struct Ending<'a>(&'a Txn);

impl Drop for Ending<'_> {
    fn drop(&mut self) {
        self.0.active_txns.mark_ended(&self.0.word);
    }
}

impl Drop for Txn {
    fn drop(&mut self) {
        match self.end {
            End::Done => {}
            // No key to walk: only `commit` takes locks.
            End::Open => {
                // Before DR2, which pins as DR1 does when the registry holds a writer.
                let ending = Ending(self);
                // DR2, DR1
                self.inflight_writes.unregister(self.txn_id);
                self.active_txns.unregister(self.txn_id);
                core::mem::forget(ending);
            }
            // PX: a panic unwinds out of `commit`. A second one in here would end the
            // process, so each half runs shielded, and the entry goes whatever the keys do.
            End::Committing => {
                commit::shielded(|| self.abandon());
                commit::shielded(|| self.leave());
            }
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use super::*;

    fn send_and_sync<T: Send + Sync>() {}

    #[test]
    fn what_threads_share_is_send_and_sync() {
        send_and_sync::<Txn>();
        send_and_sync::<KovanMVCC>();
        send_and_sync::<InMemoryStorage>();
        send_and_sync::<ActiveTxnRegistry>();
        send_and_sync::<InflightWriteRegistry>();
    }
}
