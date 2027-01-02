use alloc::sync::Arc;
use alloc::vec::Vec;

/// Lock information stored separately from version chains
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockInfo {
    pub txn_id: u128,
    pub start_ts: u64,
    /// The transaction's primary key, shared rather than copied.
    ///
    /// Every key a transaction prewrites carries a `LockInfo` naming the
    /// same primary. Owning it per lock allocated the primary key once
    /// per key in the transaction; sharing it allocates once and bumps a
    /// refcount thereafter, which is the difference between O(keys) and
    /// O(1) allocations on the prewrite path.
    pub primary_key: Arc<[u8]>,
    pub lock_type: LockType,
    /// Optimization: Store small values directly in lock
    pub short_value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockType {
    Put,
    Delete,
}

use crate::error::MvccError;
use kovan_map::HopscotchMap;

/// Every key's lock, by key: what [`LockTable`] and `InMemoryStorage` keep.
pub(crate) type Locks = HopscotchMap<Vec<u8>, LockInfo>;

/// Puts `lock` on `key` in `locks`: how [`LockTable::try_lock`] and
/// `InMemoryStorage::put_lock` take a lock.
///
/// A free key is claimed. A key another transaction holds answers
/// [`MvccError::LockConflict`]. A key the transaction holds already takes the new record.
#[inline]
pub(crate) fn claim(locks: &Locks, key: &[u8], lock: LockInfo) -> Result<(), MvccError> {
    loop {
        // LK1 (PL in a prewrite): a free key is claimed by the one who puts its lock first.
        let holder_txn = match locks.insert_if_absent(key.to_vec(), lock.clone()) {
            None => return Ok(()),
            Some(held) if held.txn_id != lock.txn_id => held.txn_id,
            Some(_) => match replace_own(locks, key, &lock) {
                Ok(_) => return Ok(()),
                Err(Some(held)) => held.txn_id,
                // Released since LK1: the key is claimed as a free one.
                Err(None) => continue,
            },
        };
        return Err(MvccError::LockConflict {
            key: key.to_vec(),
            holder_txn,
        });
    }
}

/// LK2: the transaction's own lock was on `key` at LK1. It takes the new record only while
/// it is still the transaction's: it may have been released since, and the key taken by
/// another, whose lock a plain insert would overwrite.
#[cold]
fn replace_own(locks: &Locks, key: &[u8], lock: &LockInfo) -> Result<LockInfo, Option<LockInfo>> {
    #[cfg(test)]
    tests::at_lk2(locks);
    locks.replace_if(key.to_vec(), lock.clone(), |held| {
        held.txn_id == lock.txn_id
    })
}

/// Lock Table
/// Manages active locks for transactions.
pub struct LockTable {
    locks: Locks,
}

impl LockTable {
    pub fn new() -> Self {
        Self {
            locks: HopscotchMap::new(),
        }
    }
}

impl Default for LockTable {
    fn default() -> Self {
        Self::new()
    }
}

impl LockTable {
    /// Try to acquire a lock on a key
    /// Returns Ok(()) if successful, Err if key is already locked
    ///
    /// A transaction that holds the key already is answered `Ok`, and its lock there takes
    /// the new record.
    pub fn try_lock(&self, key: &[u8], lock_info: LockInfo) -> Result<(), MvccError> {
        claim(&self.locks, key, lock_info)
    }

    /// Get lock info for a key
    pub fn get_lock(&self, key: &[u8]) -> Option<LockInfo> {
        self.locks.get(key)
    }

    /// Remove a lock
    pub fn unlock(&self, key: &[u8]) -> Option<LockInfo> {
        self.locks.remove(key)
    }

    /// Check if a key is locked by a specific transaction
    pub fn is_locked_by(&self, key: &[u8], txn_id: u128) -> bool {
        self.locks
            .get(key)
            .map(|lock| lock.txn_id == txn_id)
            .unwrap_or(false)
    }

    /// Check if key has any lock with start_ts <= given timestamp
    /// Used during reads to detect conflicts
    pub fn has_lock_before(&self, key: &[u8], ts: u64) -> Option<LockInfo> {
        self.locks.get(key).filter(|lock| lock.start_ts <= ts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::cell::Cell;

    #[test]
    fn test_lock_table() {
        let table = LockTable::new();

        let lock = LockInfo {
            txn_id: 1,
            start_ts: 10,
            primary_key: std::sync::Arc::from(&b"key1"[..]),
            lock_type: LockType::Put,
            short_value: None,
        };

        // Can lock an unlocked key
        assert!(table.try_lock(b"key1", lock.clone()).is_ok());

        // Cannot lock an already locked key
        let mut lock2 = lock.clone();
        lock2.txn_id = 2;
        assert!(table.try_lock(b"key1", lock2).is_err());

        // Can get lock info
        assert!(table.get_lock(b"key1").is_some());

        // Can unlock
        assert!(table.unlock(b"key1").is_some());
        assert!(table.get_lock(b"key1").is_none());
    }

    #[test]
    fn a_second_lock_of_the_holder_takes_the_new_record() {
        let table = LockTable::new();
        let lock = LockInfo {
            txn_id: 1,
            start_ts: 10,
            primary_key: std::sync::Arc::from(&b"key1"[..]),
            lock_type: LockType::Put,
            short_value: None,
        };
        assert!(table.try_lock(b"key1", lock.clone()).is_ok());
        let again = LockInfo {
            lock_type: LockType::Delete,
            short_value: Some(vec![7]),
            ..lock
        };
        assert!(table.try_lock(b"key1", again.clone()).is_ok());
        assert_eq!(table.get_lock(b"key1"), Some(again));
    }

    fn lock_of(txn_id: u128) -> LockInfo {
        LockInfo {
            txn_id,
            start_ts: 10,
            primary_key: std::sync::Arc::from(&b"key1"[..]),
            lock_type: LockType::Put,
            short_value: None,
        }
    }

    std::thread_local! {
        /// What a test does to the locks between LK1 and LK2 of this thread's next second
        /// lock: the part of another thread, at the one place where it matters.
        static AT_LK2: Cell<Option<fn(&Locks)>> = const { Cell::new(None) };
    }

    pub(super) fn at_lk2(locks: &Locks) {
        if let Some(step) = AT_LK2.take() {
            step(locks);
        }
    }

    #[test]
    fn a_second_lock_leaves_a_lock_taken_since_its_look() {
        let table = LockTable::new();
        assert!(table.try_lock(b"key1", lock_of(1)).is_ok());
        AT_LK2.set(Some(|locks| {
            locks.remove(b"key1".as_slice());
            locks.insert(b"key1".to_vec(), lock_of(2));
        }));
        assert!(matches!(
            table.try_lock(b"key1", lock_of(1)),
            Err(MvccError::LockConflict { holder_txn: 2, .. })
        ));
        assert_eq!(table.get_lock(b"key1"), Some(lock_of(2)));
    }

    #[test]
    fn a_second_lock_claims_a_key_released_since_its_look() {
        let table = LockTable::new();
        assert!(table.try_lock(b"key1", lock_of(1)).is_ok());
        AT_LK2.set(Some(|locks| {
            locks.remove(b"key1".as_slice());
        }));
        let again = LockInfo {
            short_value: Some(vec![7]),
            ..lock_of(1)
        };
        assert!(table.try_lock(b"key1", again.clone()).is_ok());
        assert_eq!(table.get_lock(b"key1"), Some(again));
    }
}
