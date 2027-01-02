//! The two registries of a database, and the word each of its transactions shares with the
//! others through the first: the transactions that are open, which a GC watermark reads
//! ([`ActiveTxnRegistry`]), and the writers in flight, which `safe_read_ts` reads, and a
//! watermark once one was registered ([`InflightWriteRegistry`]). An entry of the first is
//! in the map from before its transaction takes its `start_ts` until its keys are settled.

use crate::sync::{AtomicBool, AtomicU64};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::sync::atomic::Ordering;
use kovan_map::HopscotchMap;

/// A transaction's word: it has not asked for its `commit_ts`, or its commit was refused.
pub(super) const OPEN: u64 = 0;
/// A transaction's word: it is asking the oracle for its `commit_ts`.
pub(super) const STAMPING: u64 = u64::MAX;
/// Where a transaction began, once it ended and could not take its entry out of the active
/// registry: above every timestamp, so the entry holds no watermark back. No oracle answers
/// it.
const ENDED: u64 = u64::MAX;
/// Where a transaction began, while it asks for its read horizon ([`Txn::safe_read_ts`]): at
/// or below every answer, so a watermark whose walk reads it collects nothing.
///
/// [`Txn::safe_read_ts`]: super::Txn::safe_read_ts
pub(super) const ASKING: u64 = 0;

/// What other transactions read of one: where it began, and its `commit_ts`.
///
/// The registry's entry holds one clone of the `Arc` and the `Txn` the other, so the word
/// lives as long as every copy of the entry, those in a table a resize replaced included.
pub(super) struct TxnWord {
    /// The bound taken before `start_ts`, then `start_ts`, and from its first
    /// `safe_read_ts` on the least answer of those calls ([`ASKING`] during one): what the
    /// watermark's walk reads.
    pub(super) begun: AtomicU64,
    /// [`OPEN`], [`STAMPING`], or the `commit_ts`.
    pub(super) stamp: AtomicU64,
}

impl TxnWord {
    /// The `commit_ts` of a transaction that is asking for one: `take`'s, unless another thread
    /// settled the word first (CT and SW of its owner, GT and GW of any other).
    ///
    /// One exchange and no loop: where it fails the word is settled, and what it holds is
    /// the answer.
    pub(super) fn settle(&self, take: impl FnOnce() -> u64) -> u64 {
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

    /// [`begun`](Self::begun), or `None` for an entry whose transaction ended and left it
    /// behind ([`ActiveTxnRegistry::mark_ended`]). One load: an entry registered again by
    /// hand beside this call is read as ended or at its new timestamp.
    fn live_begun(&self) -> Option<u64> {
        match self {
            Active::At(ts) => Some(*ts),
            Active::Txn(word) => {
                Some(word.begun.load(Ordering::Relaxed)).filter(|begun| *begun != ENDED)
            }
        }
    }

    /// Its transaction ended and left it behind.
    fn ended(&self) -> bool {
        self.live_begun().is_none()
    }
}

/// Registry of active transactions, used for GC watermark computation.
pub struct ActiveTxnRegistry {
    txns: HopscotchMap<u128, Active>,
    /// An entry may be marked as ended and not yet taken out
    /// ([`mark_ended`](Self::mark_ended)).
    ended: AtomicBool,
}

impl ActiveTxnRegistry {
    pub fn new() -> Self {
        Self {
            txns: HopscotchMap::new(),
            ended: AtomicBool::new(false),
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
    pub(super) fn enter(&self, txn_id: u128, word: Arc<TxnWord>) {
        self.txns.insert(txn_id, Active::Txn(word));
    }

    /// Marks the entry of `word`'s transaction as ended: what its end does where it cannot
    /// take the entry out (`Ending` of `percolator.rs`). Two stores and no pin.
    #[cold]
    pub(super) fn mark_ended(&self, word: &TxnWord) {
        // EN1
        word.begun.store(ENDED, Ordering::Release);
        // EN2, after the mark: a sweep that clears this finds the mark.
        self.ended.store(true, Ordering::Release);
    }

    /// The entries, without those of the transactions that ended and left them behind
    /// before this call.
    fn live(&self) -> &HopscotchMap<u128, Active> {
        // Relaxed: a mark this load does not see is one of a transaction that ends
        // beside this call.
        if self.ended.load(Ordering::Relaxed) {
            self.sweep();
        }
        &self.txns
    }

    /// Takes out every entry marked as ended.
    #[cold]
    fn sweep(&self) {
        // SW0, before the walk: an entry marked behind the walk sets it again (EN2), and
        // the next call sweeps.
        self.ended.store(false, Ordering::Release);
        // SW1
        let mut ended = Vec::new();
        let Ok(()) = self.txns.try_for_each::<Infallible>(|txn_id, active| {
            if active.ended() {
                ended.push(*txn_id);
            }
            Ok(())
        });
        #[cfg(all(test, not(feature = "shuttle")))]
        tests::at_sw2(self);
        // SW2. Only while it is marked: an entry registered again by hand stays.
        for txn_id in ended {
            self.txns.remove_if(&txn_id, Active::ended);
        }
    }

    /// SH, RH (GT, GW): the word of the transaction `txn_id`, settled.
    ///
    /// `Some(OPEN)`: it has not asked for its `commit_ts`, or it was refused. Any other
    /// `Some`: its `commit_ts`, which `take` gave it if it was asking for one. `None`: this
    /// database has no such transaction.
    pub(super) fn stamp_of(&self, txn_id: u128, take: impl FnOnce() -> u64) -> Option<u64> {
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
        // An entry marked as ended reads as `ENDED`, above every timestamp: it lowers no
        // answer, and only the answer `ENDED` can be made of such entries alone.
        match self.least_of(|active| Some(active.begun()).filter(|ts| counts(*ts))) {
            Some(ENDED) => self.least_of(|active| active.live_begun().filter(|ts| counts(*ts))),
            least => least,
        }
    }

    /// WK: the least of the entries' answers, after a sweep if one is due.
    fn least_of(&self, ts_of: impl Fn(&Active) -> Option<u64>) -> Option<u64> {
        let mut least: Option<u64> = None;
        let Ok(()) = self.live().try_for_each::<Infallible>(|_, active| {
            if let Some(ts) = ts_of(active) {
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
    ///
    /// [`KovanMVCC::gc_watermark`]: super::KovanMVCC::gc_watermark
    pub fn min_active_ts(&self) -> Option<u64> {
        self.least(|_| true)
    }

    /// Returns the minimum start_ts, ignoring transactions older than max_age.
    /// This prevents long-running OLAP queries from blocking GC (anti-vicious-cycle).
    ///
    /// A collection at the answer does not wait for the transactions it left out, and can
    /// take the versions of their snapshots. Such a transaction is told: its read of a key
    /// whose versions went answers an error ([`Txn::read`]), and it has to begin again.
    ///
    /// [`Txn::read`]: super::Txn::read
    pub fn min_active_ts_bounded(&self, current_ts: u64, max_age: u64) -> Option<u64> {
        let cutoff = current_ts.saturating_sub(max_age);
        self.least(|ts| ts >= cutoff)
    }

    /// Returns the number of active transactions.
    pub fn len(&self) -> usize {
        self.live().len()
    }

    /// Returns true if there are no active transactions.
    pub fn is_empty(&self) -> bool {
        self.live().is_empty()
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
/// strictly below the minimum in-flight write start_ts. A collection waits
/// for it too: `KovanMVCC::gc_watermark` is at or below the start_ts of
/// every writer registered, so the version a reader pinned below one needs
/// stays. Wait-free (kovan_map), no lock on the read path.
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

    /// GE: a writer was registered at some time.
    ///
    /// While none was, no transaction that left the active registry was registered here, so
    /// a watermark's walk of that registry met every transaction a caller of
    /// [`horizon`](Self::horizon) can be told to read below.
    pub(super) fn used(&self) -> bool {
        // Acquire, after the walk: a walk that found a writer gone from the active registry
        // read what that writer stored after its registration here, epoch and all.
        self.insert_epoch.load(Ordering::Acquire) != 0
    }

    /// HZ1 to HZ4: `oracle_now`, bounded strictly below the writers in flight, after a
    /// bounded spin ([`KovanMVCC::safe_read_ts`], [`Txn::safe_read_ts`]).
    ///
    /// [`KovanMVCC::safe_read_ts`]: super::KovanMVCC::safe_read_ts
    /// [`Txn::safe_read_ts`]: super::Txn::safe_read_ts
    pub(super) fn horizon(&self, oracle_now: u64) -> u64 {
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
            match self.least() {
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

    /// Minimum start_ts across in-flight writers, or None if none.
    ///
    /// Epoch-validated: retries until one pass overlaps NO concurrent
    /// `register` (hopscotch inserts relocate entries; an unvalidated racing
    /// scan can miss a live writer - the silent-unpin torn-read class).
    /// Bounded: under a persistent register storm it returns the SMALLEST
    /// value seen across every attempt (conservative - may over-pin a
    /// reader by one storm-window, never under-pin it).
    pub fn min_ts(&self) -> Option<u64> {
        self.least()
    }

    /// [`min_ts`](Self::min_ts) in the place of its call: `horizon` runs the walk inside its
    /// loop, as `safe_read_ts` did while it was the walk's one caller.
    #[inline(always)]
    fn least(&self) -> Option<u64> {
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

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use super::*;
    use crate::percolator::KovanMVCC;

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

    /// EN1 alone: the mark of a transaction that is ending right now, before EN2.
    fn mark(word: &TxnWord) {
        word.begun.store(ENDED, Ordering::Release);
    }

    #[test]
    fn an_entry_marked_as_ended_holds_no_watermark_back() {
        let registry = ActiveTxnRegistry::new();
        let gone = word(OPEN);
        registry.enter(1, Arc::clone(&gone));
        mark(&gone);
        assert_eq!(registry.min_active_ts(), None, "alone");
        assert_eq!(registry.min_active_ts_bounded(10, 5), None);

        registry.register(2, 6);
        assert_eq!(registry.min_active_ts(), Some(6), "beside an open one");
        assert_eq!(registry.min_active_ts_bounded(10, 5), Some(6));
        assert_eq!(
            registry.min_active_ts_bounded(20, 5),
            None,
            "the open one is too old to count"
        );
        assert_eq!(registry.len(), 2, "no sweep is due before EN2");

        // A timestamp registered by hand may be the greatest there is: it is no mark.
        registry.register(3, u64::MAX);
        registry.unregister(2);
        assert_eq!(registry.min_active_ts(), Some(u64::MAX));
    }

    #[test]
    fn an_entry_marked_as_ended_is_taken_out_by_the_next_walk() {
        let registry = ActiveTxnRegistry::new();
        let (gone, open) = (word(OPEN), word(OPEN));
        registry.enter(1, Arc::clone(&gone));
        registry.enter(2, Arc::clone(&open));

        registry.mark_ended(&gone);
        assert_eq!(open.begun.load(Ordering::Relaxed), 3);
        assert_eq!(gone.begun.load(Ordering::Relaxed), ENDED);
        assert_eq!(registry.txns.len(), 2, "the mark takes nothing out");
        assert_eq!(registry.len(), 1, "the count's sweep does");
        assert!(!registry.ended.load(Ordering::Relaxed));
        assert_eq!(registry.min_active_ts(), Some(3));
        assert_eq!(
            registry.stamp_of(1, || 9),
            None,
            "nobody finds the transaction that ended"
        );
        registry.unregister(2);
        assert!(registry.is_empty());
    }

    #[test]
    fn a_watermark_takes_the_ended_entries_out() {
        let registry = ActiveTxnRegistry::new();
        let (gone, open) = (word(OPEN), word(OPEN));
        registry.enter(1, Arc::clone(&gone));
        registry.enter(2, Arc::clone(&open));
        registry.mark_ended(&gone);
        assert_eq!(registry.min_active_ts_bounded(10, 9), Some(3));
        assert_eq!(registry.txns.len(), 1);
        registry.unregister(2);

        registry.enter(4, Arc::clone(&gone));
        registry.mark_ended(&gone);
        assert_eq!(registry.min_active_ts(), None);
        assert_eq!(registry.txns.len(), 0);
    }

    #[test]
    fn a_marked_entry_registered_again_by_hand_stays() {
        let registry = ActiveTxnRegistry::new();
        let gone = word(OPEN);
        registry.enter(1, Arc::clone(&gone));
        registry.mark_ended(&gone);
        registry.register(1, 9);
        assert_eq!(registry.len(), 1);
        assert_eq!(registry.min_active_ts(), Some(9));
        registry.unregister(1);
        assert!(registry.is_empty());
    }

    std::thread_local! {
        /// What a test does to the registry between SW1 and SW2 of this thread's next
        /// sweep: the part of another thread, at the one place where it matters.
        static AT_SW2: core::cell::Cell<Option<fn(&ActiveTxnRegistry)>> =
            const { core::cell::Cell::new(None) };
    }

    pub(super) fn at_sw2(registry: &ActiveTxnRegistry) {
        if let Some(step) = AT_SW2.take() {
            step(registry);
        }
    }

    #[test]
    fn an_entry_marked_behind_a_sweeps_walk_is_taken_out_by_the_next() {
        let registry = ActiveTxnRegistry::new();
        let gone = word(OPEN);
        registry.enter(1, Arc::clone(&gone));
        registry.mark_ended(&gone);
        // The walk of the sweep is over when another transaction's ending unwinds.
        AT_SW2.set(Some(|registry| {
            let late = word(OPEN);
            registry.enter(7, Arc::clone(&late));
            registry.mark_ended(&late);
        }));
        assert_eq!(registry.len(), 1, "the sweep took out the one it saw");
        assert!(
            registry.ended.load(Ordering::Relaxed),
            "the late mark is not forgotten: its sweep is due"
        );
        assert_eq!(registry.len(), 0);
        assert!(!registry.ended.load(Ordering::Relaxed));
    }

    #[test]
    fn an_entry_registered_again_behind_a_sweeps_walk_stays() {
        let registry = ActiveTxnRegistry::new();
        let gone = word(OPEN);
        registry.enter(1, Arc::clone(&gone));
        registry.mark_ended(&gone);
        // The sweep has collected the entry when the embedder registers its id again.
        AT_SW2.set(Some(|registry| registry.register(1, 9)));
        assert_eq!(registry.len(), 1);
        assert_eq!(registry.min_active_ts(), Some(9));
    }

    #[test]
    fn an_end_that_takes_its_entry_out_marks_nothing() {
        let db = KovanMVCC::new();
        let mut writer = db.begin();
        writer.write("k", b"v".to_vec()).expect("buffered");
        let (reader, dropped) = (db.begin(), db.begin());
        let words = [&writer, &reader, &dropped].map(|txn| Arc::clone(&txn.word));
        writer.commit().expect("no rival");
        reader.commit().expect("nothing to commit");
        drop(dropped);
        assert!(!db.active_txns.ended.load(Ordering::Relaxed));
        assert!(
            words
                .iter()
                .all(|word| word.begun.load(Ordering::Relaxed) != ENDED)
        );
        assert_eq!(db.active_txns.txns.len(), 0);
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
