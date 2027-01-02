//! Shuttle model-checked test for `LockTable::try_lock`'s documented
//! contract: "Returns Ok(()) if successful, Err if key is already locked".
//!
//! # What else runs under shuttle
//!
//! The version store (`tests/shuttle_versions.rs`) and whole commits
//! (`tests/shuttle_commit.rs`): the crate takes no blocking lock, and every
//! atomic of its own is shuttle's under the `shuttle` feature. `LockTable`
//! has no atomics of its own and is built solely on `kovan_map::HashMap`.
//!
//! # What this catches
//!
//! `try_lock` calls `HashMap::insert_if_absent`, which must be atomic: two
//! transactions racing to lock the same key must not both observe "key was
//! absent" and both proceed as lock holders. That would be a
//! `kovan_map::HashMap::insert_if_absent` correctness bug (already covered
//! more directly by that crate's own
//! `hashmap_insert_if_absent_atomicity.rs`), exercised here through a real
//! caller's contract instead of the primitive directly.
//!
//! A second lock of a key by its holder is two calls of the map
//! (`insert_if_absent`, then `replace_if`): the tests at the end of this
//! file run it beside a release and another transaction's lock, for
//! `LockTable` and for `InMemoryStorage`, which take a lock the same way.
//!
//! # Why shuttle needs the `shuttle` feature
//!
//! Cascades `kovan-map/shuttle` (see that crate's doc) so `HashMap`'s
//! internal `kovan::Atomic<T>` pointer operations -- the CAS
//! `insert_if_absent` depends on -- are shuttle-instrumented.
//!
//! # Replaying a failure
//!
//! On failure shuttle prints a line like:
//! `test panicked in task "task-0" with schedule: "910102ccdedf9592aba2afd70104"`
//! Reproduce it deterministically (single run, no search) with:
//! ```ignore
//! shuttle::replay(|| { /* paste the closure body below */ }, "<the printed schedule>");
//! ```

#![cfg(feature = "shuttle")]

use kovan_mvcc::{InMemoryStorage, LockInfo, LockTable, LockType, Storage};
use std::sync::Arc;

fn concurrent_try_lock_exactly_one_wins() {
    let table = Arc::new(LockTable::new());

    let handles: Vec<_> = (0..2u128)
        .map(|txn_id| {
            let table = Arc::clone(&table);
            shuttle::thread::spawn(move || {
                table.try_lock(
                    b"key",
                    LockInfo {
                        txn_id,
                        start_ts: 0,
                        primary_key: std::sync::Arc::from(&b"key"[..]),
                        lock_type: LockType::Put,
                        short_value: None,
                    },
                )
            })
        })
        .collect();

    let outcomes: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let winners: Vec<u128> = (0..2u128)
        .zip(outcomes.iter())
        .filter(|(_, r)| r.is_ok())
        .map(|(txn_id, _)| txn_id)
        .collect();

    assert_eq!(
        winners.len(),
        1,
        "expected exactly one winner for a concurrent try_lock on the same key, got {winners:?}"
    );
    assert!(
        table.is_locked_by(b"key", winners[0]),
        "the lock table's recorded holder doesn't match the transaction try_lock said won"
    );
}

#[test]
fn shuttle_lock_table_concurrent_try_lock_exactly_one_wins() {
    // `LockTable::new()` has no `with_capacity` variant: it always
    // allocates through `HashMap::new()`'s `DEFAULT_CAPACITY`
    // (524_288 buckets), zeroed fresh on every shuttle iteration (measured
    // ~0.1s/iteration -- allocator cost, not shuttle exploration cost).
    // With only two threads making one call each, the reachable-
    // interleaving space is small enough that 100 iterations is already a
    // thorough sweep; raising this toward the other tests' 5000-8000 would
    // mostly pay for reallocating that oversized table thousands more
    // times, so it's kept low to stay well inside the per-crate budget.
    shuttle::check_pct(concurrent_try_lock_exactly_one_wins, 100, 5);
}

const KEY: &[u8] = b"key";

fn lock_of(txn_id: u128) -> LockInfo {
    LockInfo {
        txn_id,
        start_ts: 0,
        primary_key: Arc::from(KEY),
        lock_type: LockType::Put,
        short_value: None,
    }
}

/// The two places a lock of the crate is kept.
trait Locks: Send + Sync + 'static {
    fn lock(&self, txn_id: u128) -> bool;
    fn release(&self);
    fn holder(&self) -> Option<u128>;
}

impl Locks for LockTable {
    fn lock(&self, txn_id: u128) -> bool {
        self.try_lock(KEY, lock_of(txn_id)).is_ok()
    }
    fn release(&self) {
        self.unlock(KEY);
    }
    fn holder(&self) -> Option<u128> {
        self.get_lock(KEY).map(|lock| lock.txn_id)
    }
}

impl Locks for InMemoryStorage {
    fn lock(&self, txn_id: u128) -> bool {
        self.put_lock(KEY, lock_of(txn_id)).is_ok()
    }
    fn release(&self) {
        self.delete_lock(KEY);
    }
    fn holder(&self) -> Option<u128> {
        self.get_lock(KEY).map(|lock| lock.txn_id)
    }
}

/// `LK_relock` of `proofs/tla/mvcc/Locks.tla`: transaction 1 holds the key and locks it
/// again, while another thread releases that lock and locks the key for transaction 2. A
/// lock transaction 2 was given is there at the end, since nobody released it: the second
/// lock of transaction 1 puts its record over its own lock and over no other.
fn a_second_lock_overwrites_no_other(locks: impl Locks) {
    let locks = Arc::new(locks);
    assert!(locks.lock(1), "the key is free");
    let one = {
        let locks = Arc::clone(&locks);
        shuttle::thread::spawn(move || locks.lock(1))
    };
    let two = {
        let locks = Arc::clone(&locks);
        shuttle::thread::spawn(move || {
            locks.release();
            locks.lock(2)
        })
    };
    let (again, taken) = (one.join().unwrap(), two.join().unwrap());
    if taken {
        assert_eq!(
            locks.holder(),
            Some(2),
            "transaction 2 was given the key and released nothing"
        );
    } else {
        assert!(
            again,
            "transaction 2 was refused by a lock of transaction 1"
        );
        assert_eq!(locks.holder(), Some(1));
    }
}

#[test]
fn shuttle_a_second_lock_overwrites_no_other_in_a_lock_table() {
    shuttle::check_random(|| a_second_lock_overwrites_no_other(LockTable::new()), 2000);
    shuttle::check_pct(
        || a_second_lock_overwrites_no_other(LockTable::new()),
        2000,
        3,
    );
}

#[test]
fn shuttle_a_second_lock_overwrites_no_other_in_a_storage() {
    shuttle::check_random(
        || a_second_lock_overwrites_no_other(InMemoryStorage::new()),
        2000,
    );
    shuttle::check_pct(
        || a_second_lock_overwrites_no_other(InMemoryStorage::new()),
        2000,
        3,
    );
}
