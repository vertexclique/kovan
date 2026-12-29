//! What the tests of the commit share: a storage and an oracle with hooks and an audit
//! ([`stage`]), and the check of a history of transactions ([`serial`]).

// Each test binary uses its own part of this.
#![allow(dead_code)]

pub mod serial;
pub mod stage;

use kovan_mvcc::{BackoffAction, BackoffStrategy, IsolationLevel, KovanMVCC, MvccError, Txn};
use serial::Did;

/// A backoff that gives up at the first lock a read has to wait for.
pub struct GiveUp;

impl BackoffStrategy for GiveUp {
    fn backoff(&self, _attempt: u32) -> BackoffAction {
        BackoffAction::Abort
    }
}

/// The value a transaction that began at `start_ts` writes: it names its writer.
pub fn value_of(start_ts: u64) -> Vec<u8> {
    start_ts.to_le_bytes().to_vec()
}

/// The `start_ts` of the transaction that wrote `value`.
#[track_caller]
pub fn writer_of(value: &[u8]) -> u64 {
    u64::from_le_bytes(value.try_into().expect("a value that names no writer"))
}

/// A transaction that keeps what it does for [`serial::serial`]: its writes name it, and
/// each read says whose commit it answered.
pub struct Acting {
    pub txn: Txn,
    did: Did,
}

impl Acting {
    pub fn begin(db: &KovanMVCC, level: IsolationLevel) -> Self {
        let txn = db.begin_with_isolation(level);
        let did = Did {
            level,
            start_ts: txn.start_ts(),
            commit_ts: None,
            reads: Vec::new(),
            writes: Vec::new(),
        };
        Self { txn, did }
    }

    pub fn start_ts(&self) -> u64 {
        self.did.start_ts
    }

    /// The writer of what the key holds in this transaction's snapshot, or the error of a
    /// read that gave up. A key this transaction wrote is not asked for: that read answers
    /// its own buffer.
    pub fn try_read(&mut self, key: &[u8]) -> Result<Option<u64>, MvccError> {
        assert!(!self.did.writes.iter().any(|written| written == key));
        let writer = self.txn.read(key)?.map(|value| writer_of(&value));
        self.did.reads.push((key.to_vec(), writer));
        Ok(writer)
    }

    #[track_caller]
    pub fn read(&mut self, key: &[u8]) -> Option<u64> {
        self.try_read(key).expect("a read gave up")
    }

    pub fn write(&mut self, key: &[u8]) {
        self.txn
            .write(key, value_of(self.did.start_ts))
            .expect("a write is buffered");
        if !self.did.writes.iter().any(|written| written == key) {
            self.did.writes.push(key.to_vec());
        }
    }

    /// The commit's answer, and what the transaction did.
    pub fn commit(self) -> (Result<u64, MvccError>, Did) {
        let answer = self.txn.commit();
        let mut did = self.did;
        did.commit_ts = answer.as_ref().ok().copied();
        (answer, did)
    }

    /// What a transaction that was dropped did.
    pub fn abandon(self) -> Did {
        self.did
    }
}

/// A transaction of `level` that has read `reads` and buffered a write of each of `writes`.
pub fn acting(db: &KovanMVCC, level: IsolationLevel, reads: &[&[u8]], writes: &[&[u8]]) -> Acting {
    let mut txn = Acting::begin(db, level);
    for key in reads {
        txn.read(key);
    }
    for key in writes {
        txn.write(key);
    }
    txn
}

/// Commits a value at each of `keys`, as the state the test starts from.
pub fn seed(db: &KovanMVCC, keys: &[&[u8]]) -> Did {
    let (answer, did) = acting(db, IsolationLevel::RepeatableRead, &[], keys).commit();
    answer.expect("the seed commits");
    did
}
