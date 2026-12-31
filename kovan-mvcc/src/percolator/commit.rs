//! The commit of a transaction: its steps, its rollback, and what a panic inside it leaves.
//!
//! No step waits for another transaction. A commit takes its locks in the one order of the
//! keys, stores `STAMPING` in its word before it asks the oracle for its `commit_ts`, and a
//! Serializable one then looks at each key it read: the key's lock, the word of the lock's
//! holder, the key's records. A holder that is still asking for its `commit_ts` is given one
//! above the looker's own, so every look is answered at once. The primary key's record is the
//! commit point. The names in capitals are the labels of `proofs/tla/mvcc/Mvcc.tla`.

use super::{OPEN, STAMPING, Txn, WriteBuffer, take_timestamp};
use crate::error::MvccError;
use crate::lock_table::{LockInfo, LockType};
use crate::storage::{Value, WriteInfo, WriteKind};
use alloc::string::ToString;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::convert::Infallible;
use core::sync::atomic::Ordering;

/// A key a commit writes, the lock it takes and the value it puts.
type Intent = (Vec<u8>, LockInfo, Option<Value>);

impl Txn {
    /// The commit between its registration's two ends: `Ok` with every key committed, or
    /// `Err` with every key as it was.
    pub(super) fn commit_registered(&self) -> Result<u64, MvccError> {
        // CM0
        let Some(writes) = self.buffered() else {
            self.end_inflight();
            return Ok(self.start_ts);
        };
        let primary = self
            .primary_key
            .as_deref()
            .ok_or_else(|| MvccError::StorageError("No primary key".to_string()))?;
        // PL, PC, PD, PF. A prewrite that fails has released what it took: there is no
        // rollback to run.
        if let Err(error) = self.prewrite(writes, primary) {
            // RBP
            self.inflight_writes.unregister(self.txn_id);
            return Err(error);
        }
        // ST, before the oracle is asked: from here on whoever finds one of this
        // transaction's locks can tell that its commit_ts may be taken already. Release: a
        // thread that loads it sees the locks and the data of the prewrite.
        self.word.stamp.store(STAMPING, Ordering::Release);
        // CT, SW: the oracle's answer, or the timestamp another transaction gave meanwhile.
        let commit_ts = self
            .word
            .settle(|| take_timestamp(&*self.ts_oracle, &self.issued));
        // SK to SR, CP1 to CP3
        if let Err(error) = self
            .validate(commit_ts)
            .and_then(|()| self.commit_primary(primary, commit_ts))
        {
            self.refuse(writes);
            return Err(error);
        }
        // CS1 to CS3
        self.commit_secondaries(writes, primary, commit_ts);
        // CE
        self.end_inflight();
        Ok(commit_ts)
    }

    /// The writer is done, unless the embedder has its effects still to apply.
    fn end_inflight(&self) {
        if !self.external_apply {
            self.inflight_writes.unregister(self.txn_id);
        }
    }

    /// Locks every key, checks that none was committed at or after `start_ts`, and puts the
    /// data. `Err` with no lock left.
    fn prewrite(&self, writes: &WriteBuffer, primary: &[u8]) -> Result<(), MvccError> {
        // Allocated once: every lock names the same primary.
        let primary: Arc<[u8]> = Arc::from(primary);
        let mut intents: Vec<Intent> = writes
            .into_iter()
            .map(|(key, (lock_type, value))| {
                let lock = LockInfo {
                    txn_id: self.txn_id,
                    start_ts: self.start_ts,
                    primary_key: Arc::clone(&primary),
                    lock_type,
                    short_value: None,
                };
                (key, lock, value)
            })
            .collect();
        // One order for all: two transactions never hold a key each that the other needs.
        intents.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        // PL
        for (taken, (key, lock, _)) in intents.iter().enumerate() {
            if let Err(error) = self.storage.put_lock(key, lock.clone()) {
                self.unlock(&intents[..taken]);
                return Err(error);
            }
        }
        // PC
        for (key, _, _) in &intents {
            if let Some((commit_ts, info)) = self.storage.get_latest_write(key, u64::MAX)
                && commit_ts >= self.start_ts
            {
                self.unlock(&intents);
                return Err(match info.kind {
                    WriteKind::Rollback => MvccError::RollbackRecord { key: key.to_vec() },
                    _ => MvccError::WriteConflict {
                        key: key.to_vec(),
                        conflicting_ts: commit_ts,
                    },
                });
            }
        }
        // PD
        for (key, _, value) in &intents {
            if let Some(value) = value {
                self.storage.put_data(key, self.start_ts, value.clone());
            }
        }
        Ok(())
    }

    /// PF
    fn unlock(&self, taken: &[Intent]) {
        for (key, _, _) in taken {
            self.storage.delete_lock(key);
        }
    }

    /// The Serializable validation: no key this transaction read and did not write was
    /// committed by another between `start_ts` and `commit_ts`.
    ///
    /// It misses no such commit, whatever is committed and collected beside it
    /// (`ssi_floor_sound` in `proofs/lean/Kovan/Mvcc.lean`). It refuses one key that has
    /// none: a key whose every commit is above `commit_ts` and that a collection took
    /// records of, which is a collection above `commit_ts`, one `gc_watermark` never asks
    /// for. A key committed for the first time after `commit_ts` was taken is good
    /// (`ssiConflictFloor_exact`). Over a storage that names no floor
    /// ([`Storage::gc_floor`]) that key is refused too (`ssiFails_iff`).
    fn validate(&self, commit_ts: u64) -> Result<(), MvccError> {
        match &self.read_set {
            Some(read_set) => read_set.try_for_each(|key, ()| self.validate_key(key, commit_ts)),
            None => Ok(()),
        }
    }

    fn validate_key(&self, key: &[u8], commit_ts: u64) -> Result<(), MvccError> {
        let refused = |conflicting_ts| {
            Err(MvccError::SerializationFailure {
                key: key.to_vec(),
                conflicting_ts,
            })
        };
        // SK: the lock before the records. A writer below this transaction holds the lock
        // until its record is there, so one of the two looks finds it.
        if let Some(lock) = self.storage.get_lock(key) {
            // Its own: the prewrite checked this key's records under the lock.
            if lock.txn_id == self.txn_id {
                return Ok(());
            }
            // A holder that began after commit_ts commits above it.
            if lock.start_ts <= commit_ts {
                // SH, GT, GW
                match self.stamp_of(lock.txn_id) {
                    // The holder commits between the two timestamps.
                    Some(stamp) if self.start_ts < stamp && stamp < commit_ts => {
                        return refused(stamp);
                    }
                    // It has not asked for its commit_ts, was refused, or commits above.
                    Some(_) => {}
                    // SG: no word. A transaction of this database removes its last lock
                    // before its entry, so a lock of the same holder that is still there
                    // belongs to another database over this storage, or to nobody.
                    None if self.holds(key, lock.txn_id) => {
                        return Err(MvccError::LockConflict {
                            key: key.to_vec(),
                            holder_txn: lock.txn_id,
                        });
                    }
                    None => {}
                }
            }
        }
        // SR: the latest commit of all, which no collection takes. One above commit_ts is
        // no conflict, and hides what is under it: a second look, under the bound.
        match self.storage.get_latest_commit(key, u64::MAX) {
            Some((newest, _)) if newest > commit_ts => self.validate_under(key, commit_ts, newest),
            Some((newest, _)) if newest > self.start_ts => refused(newest),
            _ => Ok(()),
        }
    }

    /// SR, SF: the key's latest commit, `newest`, is above `commit_ts`. It is no conflict,
    /// and hides what is under it: a second look, under the bound.
    ///
    /// Out of line: a commit that validates no such key, the common one, runs none of it.
    #[cold]
    #[inline(never)]
    fn validate_under(&self, key: &[u8], commit_ts: u64, newest: u64) -> Result<(), MvccError> {
        let conflicting_ts = match self.storage.get_latest_commit(key, commit_ts) {
            Some((at, _)) if at <= self.start_ts => return Ok(()),
            Some((at, _)) => at,
            // Every commit of the key is above commit_ts: a collection took what was under
            // the newest, or the key had none. The floor, read after the look, says which:
            // 0 while no collection took a record of the key. Under another floor, and
            // with a storage that names none, nothing says that no commit was there.
            None => match self.storage.gc_floor(key) {
                Some(0) => return Ok(()),
                _ => newest,
            },
        };
        Err(MvccError::SerializationFailure {
            key: key.to_vec(),
            conflicting_ts,
        })
    }

    /// The commit point: the primary's record.
    fn commit_primary(&self, primary: &[u8], commit_ts: u64) -> Result<(), MvccError> {
        // CP1
        let lock = self
            .storage
            .get_lock(primary)
            .ok_or_else(|| MvccError::PrimaryLockMissing {
                key: primary.to_vec(),
            })?;
        if lock.txn_id != self.txn_id {
            return Err(MvccError::PrimaryLockMismatch);
        }
        // CP2
        self.storage
            .put_write(primary, commit_ts, self.record(lock.lock_type));
        // CP3
        self.storage.delete_lock(primary);
        Ok(())
    }

    /// The record and the unlock of every other key. The transaction is committed: a
    /// record is written whatever the key's lock says.
    fn commit_secondaries(&self, writes: &WriteBuffer, primary: &[u8], commit_ts: u64) {
        for_each_write(writes, |key, lock_type| {
            if key != primary {
                // CS1
                self.storage
                    .put_write(key, commit_ts, self.record(lock_type));
                // CS2, CS3
                if self.holds(key, self.txn_id) {
                    self.storage.delete_lock(key);
                }
            }
        });
    }

    /// SA, then the rollback: RB0, then RB1, RB2 and RB4 of each key. A key's lock goes
    /// last: until then its versions have one writer.
    fn refuse(&self, writes: &WriteBuffer) {
        // SA. Relaxed: a transaction that still loads the commit_ts refuses for a holder
        // that does not commit, which is sound.
        self.word.stamp.store(OPEN, Ordering::Relaxed);
        // RB0
        self.inflight_writes.unregister(self.txn_id);
        for_each_write(writes, |key, lock_type| {
            if self.holds(key, self.txn_id) {
                if lock_type == LockType::Put {
                    self.storage.delete_data(key, self.start_ts);
                }
                self.storage.delete_lock(key);
            }
        });
    }

    /// PX: the end of a commit that a panic interrupted. The primary's record decides:
    /// there, the other keys are committed too; not there, every key is rolled back.
    pub(super) fn abandon(&self) {
        let (Some(writes), Some(primary)) = (self.buffered(), self.primary_key.as_deref()) else {
            return;
        };
        // Relaxed: the owner's own store, or a timestamp it has not used.
        let commit_ts = self.word.stamp.load(Ordering::Relaxed);
        // `OPEN` and `STAMPING` are the timestamp of no record of this transaction.
        if !self.recorded(primary, commit_ts) {
            return self.refuse(writes);
        }
        for_each_write(writes, |key, lock_type| {
            // FW1
            if self.holds(key, self.txn_id) {
                // FW2
                if !self.recorded(key, commit_ts) {
                    self.storage
                        .put_write(key, commit_ts, self.record(lock_type));
                }
                // FW3
                self.storage.delete_lock(key);
            }
        });
        self.end_inflight();
    }

    /// Whether this transaction's record at `commit_ts` is there.
    fn recorded(&self, key: &[u8], commit_ts: u64) -> bool {
        self.storage
            .get_latest_write(key, commit_ts)
            .is_some_and(|(ts, info)| ts == commit_ts && info.start_ts == self.start_ts)
    }

    /// Whether `key` is locked by the transaction `txn_id`.
    fn holds(&self, key: &[u8], txn_id: u128) -> bool {
        self.storage
            .get_lock(key)
            .is_some_and(|lock| lock.txn_id == txn_id)
    }

    /// This transaction's record for a key it locked with `lock_type`.
    fn record(&self, lock_type: LockType) -> WriteInfo {
        WriteInfo {
            start_ts: self.start_ts,
            kind: match lock_type {
                LockType::Put => WriteKind::Put,
                LockType::Delete => WriteKind::Delete,
            },
        }
    }
}

/// Every buffered key with its lock type, by reference.
fn for_each_write(writes: &WriteBuffer, mut f: impl FnMut(&[u8], LockType)) {
    let Ok(()) = writes.try_for_each::<Infallible>(|key, &(lock_type, _)| {
        f(key, lock_type);
        Ok(())
    });
}

/// Runs `work` while a panic unwinds: a second panic ends here, where it would end the
/// process, and the first goes on to the caller of `commit`.
#[cfg(any(feature = "std", not(feature = "no-std")))]
pub(super) fn shielded(work: impl FnOnce()) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
}

/// Runs `work` while a panic unwinds. Without `std` there is nothing to catch a second panic
/// with: it ends the program.
#[cfg(all(feature = "no-std", not(feature = "std")))]
pub(super) fn shielded(work: impl FnOnce()) {
    work();
}
