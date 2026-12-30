use crate::backoff::{BackoffAction, BackoffStrategy, DefaultBackoff};
use crate::error::MvccError;
use crate::lock_table::{LockInfo, LockType};
use crate::storage::{InMemoryStorage, Storage, Value};
use crate::sync::AtomicU64;
use crate::timestamp_oracle::{LocalTimestampOracle, TimestampOracle};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::sync::atomic::Ordering;
use kovan_map::HopscotchMap;

mod commit;
mod ids;

/// A transaction's word: it has not asked for its `commit_ts`, or its commit was refused.
const OPEN: u64 = 0;
/// A transaction's word: it is asking the oracle for its `commit_ts`.
const STAMPING: u64 = u64::MAX;

/// What other transactions read of one: where it began, and its `commit_ts`.
///
/// The registry's entry holds one clone of the `Arc` and the `Txn` the other, so the word
/// lives as long as every copy of the entry, those in a table a resize replaced included.
struct TxnWord {
    /// The bound taken before `start_ts`, then `start_ts`: what the watermark's walk reads.
    begun: AtomicU64,
    /// [`OPEN`], [`STAMPING`], or the `commit_ts`.
    stamp: AtomicU64,
}

impl TxnWord {
    /// The `commit_ts` of a transaction that is asking for one: `take`'s, unless another thread
    /// settled the word first (CT and SW of its owner, GT and GW of any other).
    ///
    /// One exchange and no loop: where it fails the word is settled, and what it holds is
    /// the answer.
    fn settle(&self, take: impl FnOnce() -> u64) -> u64 {
        // CT, GT
        let given = take();
        // SW, GW. AcqRel: whoever loads the timestamp sees what its taker did before, and
        // this thread sees the same of a timestamp another one gave.
        match self
            .stamp
            .compare_exchange(STAMPING, given, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => given,
            Err(now) => now,
        }
    }
}

/// An entry of the active registry.
#[derive(Clone)]
enum Active {
    /// Registered by hand, at a `start_ts`.
    At(u64),
    /// A transaction of this database.
    Txn(Arc<TxnWord>),
}

impl Active {
    /// The timestamp no read of this entry's transaction is below.
    fn begun(&self) -> u64 {
        match self {
            Active::At(ts) => *ts,
            // Relaxed: the bound stored before the entry was inserted is as good an
            // answer as the `start_ts` that replaces it, and the map's insert publishes it.
            Active::Txn(word) => word.begun.load(Ordering::Relaxed),
        }
    }
}

/// A timestamp from the oracle, recorded in `issued`, the instance's greatest
/// one taken: every timestamp the oracle hands out later is above it.
fn take_timestamp(oracle: &dyn TimestampOracle, issued: &AtomicU64) -> u64 {
    let ts = oracle.get_timestamp();
    issued.fetch_max(ts, Ordering::SeqCst);
    ts
}

/// Registry of active transactions, used for GC watermark computation.
pub struct ActiveTxnRegistry {
    txns: HopscotchMap<u128, Active>,
}

impl ActiveTxnRegistry {
    pub fn new() -> Self {
        Self {
            txns: HopscotchMap::new(),
        }
    }

    /// Register `txn_id` as active at `start_ts`. Registering it again moves
    /// it to the new `start_ts`, later or earlier.
    /// (`InflightWriteRegistry::register` keeps the first instead.)
    pub fn register(&self, txn_id: u128, start_ts: u64) {
        let moved = self.txns.get_with(&txn_id, |active| match active {
            Active::Txn(word) => {
                word.begun.store(start_ts, Ordering::Relaxed);
                true
            }
            Active::At(_) => false,
        });
        if moved != Some(true) {
            self.txns.insert(txn_id, Active::At(start_ts));
        }
    }

    /// Unregister a transaction (on commit, rollback, or drop).
    pub fn unregister(&self, txn_id: u128) {
        self.txns.remove(&txn_id);
    }

    /// BG0: a transaction of this database, under the bound its word holds.
    fn enter(&self, txn_id: u128, word: Arc<TxnWord>) {
        self.txns.insert(txn_id, Active::Txn(word));
    }

    /// SH, RH (GT, GW): the word of the transaction `txn_id`, settled.
    ///
    /// `Some(OPEN)`: it has not asked for its `commit_ts`, or it was refused. Any other
    /// `Some`: its `commit_ts`, which `take` gave it if it was asking for one. `None`: this
    /// database has no such transaction.
    fn stamp_of(&self, txn_id: u128, take: impl FnOnce() -> u64) -> Option<u64> {
        let seen = self.txns.get_with(&txn_id, |active| match active {
            Active::At(_) => None,
            Active::Txn(word) => Some(match word.stamp.load(Ordering::Acquire) {
                STAMPING => Err(Arc::clone(word)),
                stamp => Ok(stamp),
            }),
        })??;
        // Outside the map's guard: `take` calls the oracle, which is the embedder's code.
        Some(seen.unwrap_or_else(|word| word.settle(take)))
    }

    /// The least timestamp of the entries that count, by reference: the walk clones no
    /// entry, so it writes no line of a running transaction.
    fn least(&self, counts: impl Fn(u64) -> bool) -> Option<u64> {
        let mut least: Option<u64> = None;
        let Ok(()) = self.txns.try_for_each::<Infallible>(|_, active| {
            let ts = active.begun();
            if counts(ts) {
                least = Some(least.map_or(ts, |least| least.min(ts)));
            }
            Ok(())
        });
        least
    }

    /// Returns the minimum start_ts across all active transactions.
    /// Returns None if no transactions are active.
    ///
    /// A walk can miss a transaction that registers while it runs, so this
    /// alone is not a GC watermark: [`KovanMVCC::gc_watermark`] bounds it by
    /// a timestamp taken before the walk, below every one such a transaction
    /// can start at.
    pub fn min_active_ts(&self) -> Option<u64> {
        self.least(|_| true)
    }

    /// Returns the minimum start_ts, ignoring transactions older than max_age.
    /// This prevents long-running OLAP queries from blocking GC (anti-vicious-cycle).
    pub fn min_active_ts_bounded(&self, current_ts: u64, max_age: u64) -> Option<u64> {
        let cutoff = current_ts.saturating_sub(max_age);
        self.least(|ts| ts >= cutoff)
    }

    /// Returns the number of active transactions.
    pub fn len(&self) -> usize {
        self.txns.len()
    }

    /// Returns true if there are no active transactions.
    pub fn is_empty(&self) -> bool {
        self.txns.is_empty()
    }
}

impl Default for ActiveTxnRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Registry of IN-FLIGHT WRITE transactions, by `txn_id -> start_ts`.
///
/// Registration is the EMBEDDER'S contract, not this crate's: an embedder
/// whose physical apply happens outside kovan (external-apply mode) registers
/// each writer at its first write INTENT - start_ts known, strictly BEFORE
/// any commit_ts is allocated, so there is no allocate-then-register gap a
/// concurrent reader could slip through - and unregisters when the writer's
/// effects are durably visible (`KovanMVCC::mark_txn_applied` after its
/// physical apply, or its rollback/drop path). kovan itself never registers:
/// a kovan-native `Txn` whose `commit` IS the visibility point needs no
/// entry, and auto-registering it would leak a permanent pin in
/// external-apply mode (only the embedder knows which commits get an
/// external apply). `commit`/`rollback` still unregister defensively
/// (idempotent no-ops for never-registered txns). While registered, a reader
/// must exclude the writer from its snapshot: `safe_read_ts` pins reads
/// strictly below the minimum in-flight write start_ts. Wait-free
/// (kovan_map), no lock on the read path.
pub struct InflightWriteRegistry {
    writers: HopscotchMap<u128, u64>,
    /// Bumped on EVERY `register` (Release). `min_ts` iterates the map and a
    /// hopscotch INSERT can relocate existing entries mid-iteration, so a
    /// racing scan could MISS a registered writer entirely - the one failure
    /// mode that silently unpins a reader (a torn read under churn, never
    /// reproducible quiet). An epoch-stable pass proves no insert overlapped
    /// the scan; removals need no bump (missing a just-unregistered writer is
    /// safe - its effects are already durably visible).
    insert_epoch: AtomicU64,
}

impl InflightWriteRegistry {
    pub fn new() -> Self {
        Self {
            writers: HopscotchMap::new(),
            insert_epoch: AtomicU64::new(0),
        }
    }

    /// Register a write txn as in-flight. Idempotent: registering it again
    /// keeps its first `start_ts`, later or earlier (since 0.2.0; 0.1.x took
    /// the new one). To move a writer, unregister it and register it again,
    /// or, so that no instant leaves its snapshot unpinned, register a new
    /// id at the new `start_ts` before unregistering the old one.
    /// (`ActiveTxnRegistry::register` takes the new `start_ts` instead.)
    pub fn register(&self, txn_id: u128, start_ts: u64) {
        self.writers.insert_if_absent(txn_id, start_ts);
        // AFTER the insert: a min_ts pass that read the epoch before this
        // bump and again after sees the change and retries, so the insert's
        // relocations can never hide an entry from a "stable" pass.
        self.insert_epoch.fetch_add(1, Ordering::Release);
    }

    /// Unregister a write txn (effects durably visible, or aborted).
    pub fn unregister(&self, txn_id: u128) {
        // Exact for an entry the caller knows of: the map counts an entry in before its
        // insert returns and out when it is unlinked, so the count is never below the
        // entries that are there. A transaction nobody registered, the common one, pays
        // one load here in place of a hash, a pin and a lookup.
        if self.writers.is_empty() {
            return;
        }
        self.writers.remove(&txn_id);
    }

    /// Minimum start_ts across in-flight writers, or None if none.
    ///
    /// Epoch-validated: retries until one pass overlaps NO concurrent
    /// `register` (hopscotch inserts relocate entries; an unvalidated racing
    /// scan can miss a live writer - the silent-unpin torn-read class).
    /// Bounded: under a persistent register storm it returns the SMALLEST
    /// value seen across every attempt (conservative - may over-pin a
    /// reader by one storm-window, never under-pin it).
    pub fn min_ts(&self) -> Option<u64> {
        const SCAN_RETRIES: u32 = 64;
        let mut conservative: Option<u64> = None;
        for _ in 0..SCAN_RETRIES {
            let before = self.insert_epoch.load(Ordering::Acquire);
            let mut min = None;
            for (_, ts) in self.writers.iter() {
                match min {
                    None => min = Some(ts),
                    Some(c) if ts < c => min = Some(ts),
                    _ => {}
                }
            }
            if self.insert_epoch.load(Ordering::Acquire) == before {
                return min;
            }
            conservative = match (conservative, min) {
                (None, m) => m,
                (c, None) => c,
                (Some(c), Some(m)) => Some(c.min(m)),
            };
            core::hint::spin_loop();
        }
        conservative
    }

    pub fn is_empty(&self) -> bool {
        self.writers.is_empty()
    }

    /// Number of in-flight writers (test/introspection surface).
    pub fn len(&self) -> usize {
        self.writers.iter().count()
    }
}

impl Default for InflightWriteRegistry {
    fn default() -> Self {
        Self::new()
    }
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
    pub fn safe_read_ts(&self, oracle_now: u64) -> u64 {
        // NO is_empty fast path: the map's emptiness check races hopscotch
        // relocations exactly like an unvalidated iteration did (a live
        // writer mid-relocation reads as absent - the silent-unpin torn
        // read). `min_ts` below IS the validated check; an empty registry
        // returns None on its first epoch-stable pass, which for the OLAP
        // case costs one empty iteration + two epoch loads - no lock, no
        // syscall, and correct under churn.
        // TTAS spin: test with a cheap load, back off with PAUSE, re-test.
        // Cap chosen so total spin is bounded to a few microseconds (short
        // OLTP apply latency); past it, pin-below-and-proceed.
        const SPIN_CAP: u32 = 40;
        let mut attempt: u32 = 0;
        loop {
            match self.inflight_writes.min_ts() {
                // All in-flight writers started AFTER this snapshot: their
                // commit_ts will exceed oracle_now, invisible - safe as-is.
                None => return oracle_now,
                Some(m) if m > oracle_now => return oracle_now,
                Some(m) => {
                    if attempt >= SPIN_CAP {
                        // Bounded: stop spinning, pin strictly below the
                        // oldest in-flight writer, proceed. No block.
                        return oracle_now.min(m.saturating_sub(1));
                    }
                    attempt += 1;
                    // Exponential PAUSE backoff (capped), TTAS style: no
                    // atomic write, no syscall, no lock held.
                    let spins = 1u32 << attempt.min(6);
                    for _ in 0..spins {
                        core::hint::spin_loop();
                    }
                }
            }
        }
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
    pub fn gc_watermark(&self) -> u64 {
        let bound = self.issued.load(Ordering::SeqCst);
        self.active_txns
            .min_active_ts()
            .map_or(bound, |least| least.min(bound))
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
    pub fn commit(mut self) -> Result<u64, MvccError> {
        self.end = End::Committing;
        let result = self.commit_registered();
        self.end = End::Done;
        // UR. Only now: until its keys are settled, a GC watermark must not pass this
        // transaction, and a validation that finds its lock must find its word.
        self.active_txns.unregister(self.txn_id);
        result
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

impl Drop for Txn {
    fn drop(&mut self) {
        match self.end {
            End::Done => {}
            // No key to walk: only `commit` takes locks.
            End::Open => {
                // DR2, DR1
                self.inflight_writes.unregister(self.txn_id);
                self.active_txns.unregister(self.txn_id);
            }
            // PX: a panic unwinds out of `commit`. A second one in here would end the
            // process, so each half runs shielded, and the entry goes whatever the keys do.
            End::Committing => {
                commit::shielded(|| self.abandon());
                commit::shielded(|| self.active_txns.unregister(self.txn_id));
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

    fn word(stamp: u64) -> Arc<TxnWord> {
        Arc::new(TxnWord {
            begun: AtomicU64::new(3),
            stamp: AtomicU64::new(stamp),
        })
    }

    #[test]
    fn a_word_is_settled_once() {
        let asking = word(STAMPING);
        assert_eq!(
            asking.settle(|| 7),
            7,
            "the first timestamp offered is taken"
        );
        assert_eq!(asking.settle(|| 9), 7, "a later one is not");
        // A word that is not asking keeps what it holds, whoever offers.
        assert_eq!(word(OPEN).settle(|| 9), OPEN);
        assert_eq!(word(5).settle(|| 9), 5);
    }

    #[test]
    fn the_registry_answers_a_word_as_it_stands_and_settles_one_that_asks() {
        let registry = ActiveTxnRegistry::new();
        let never = || -> u64 { panic!("no timestamp is taken for a word that is not asking") };
        assert_eq!(registry.stamp_of(1, never), None, "no such transaction");
        registry.register(1, 4);
        assert_eq!(
            registry.stamp_of(1, never),
            None,
            "an entry made by hand has no word"
        );

        let own = word(OPEN);
        registry.enter(2, Arc::clone(&own));
        assert_eq!(registry.stamp_of(2, never), Some(OPEN));
        own.stamp.store(STAMPING, Ordering::Release);
        assert_eq!(
            registry.stamp_of(2, || 8),
            Some(8),
            "a word that asks is given one"
        );
        assert_eq!(own.stamp.load(Ordering::Acquire), 8);
        assert_eq!(registry.stamp_of(2, never), Some(8));

        // The watermark reads the word's bound, and a registration by hand moves it.
        assert_eq!(registry.min_active_ts(), Some(3));
        registry.register(2, 6);
        assert_eq!(own.begun.load(Ordering::Relaxed), 6);
        assert_eq!(registry.min_active_ts(), Some(4));
        assert_eq!(registry.min_active_ts_bounded(10, 5), Some(6));
        assert_eq!(registry.len(), 2);
        registry.unregister(1);
        registry.unregister(2);
        assert!(registry.is_empty());
    }

    #[test]
    fn a_writer_nobody_registered_is_not_looked_for() {
        let registry = InflightWriteRegistry::new();
        registry.unregister(1);
        registry.register(1, 2);
        registry.unregister(9);
        assert_eq!(registry.min_ts(), Some(2));
        registry.unregister(1);
        assert!(registry.is_empty());
    }
}
