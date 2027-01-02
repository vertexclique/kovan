//! A storage and a timestamp oracle that act at a chosen call: a whole step of another
//! transaction, or a fault, between two steps of one, on one thread, as an input that shrinks.
//!
//! Each call of both is also a [`point`] of the turns, which does nothing outside a case in
//! turns.

use crate::panics::inject;
use crate::turns::{moved, point};
use kovan_mvcc::{
    InMemoryStorage, LocalTimestampOracle, LockInfo, MvccError, Storage, TimestampOracle, Value,
    WriteInfo,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// A call the case chose: the `nth` (from 1, counted from `arm`) of its kind, once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum At {
    /// The `nth` call of the oracle.
    Oracle(u64),
    /// The `nth` call of this method of the storage.
    Storage(Name, u64),
}

/// The methods of `kovan_mvcc::Storage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ephyra::Arbitrary)]
pub enum Name {
    /// `get_lock`.
    GetLock,
    /// `put_lock`.
    PutLock,
    /// `delete_lock`.
    DeleteLock,
    /// `get_latest_write`.
    LatestWrite,
    /// `get_latest_commit`.
    LatestCommit,
    /// `put_write`.
    PutWrite,
    /// `get_data`.
    GetData,
    /// `put_data`.
    PutData,
    /// `delete_data`.
    DeleteData,
}

/// What happens at the chosen call.
pub enum Act {
    /// [`inject`], before the inner call.
    Panic,
    /// What the method can say when something is wrong: `put_lock` answers `StorageError`,
    /// `get_lock` and `get_data` answer `None`. For no other method.
    Fail,
    /// `get_lock` answers the lock it found with another transaction's name in it.
    Foreign,
    /// Runs this on the same thread, before the inner call.
    Before(Box<dyn FnOnce() + Send>),
    /// Runs this on the same thread, once the inner call has its answer and before it goes
    /// back.
    After(Box<dyn FnOnce() + Send>),
}

#[derive(Default)]
struct State {
    armed: Option<(At, Act)>,
    /// The calls since `arm`: the storage's by `Name`, then the oracle's.
    calls: [u64; 10],
    happened: bool,
}

/// What a storage and an oracle are to do, shared by both.
#[derive(Clone, Default)]
pub struct Plan(Arc<Mutex<State>>);

impl Plan {
    /// Sets the plan: `act` at the call `at`, calls counted from now.
    pub fn arm(&self, at: At, act: Act) {
        let possible = match (&act, at) {
            (Act::Fail, At::Storage(name, _)) => {
                matches!(name, Name::PutLock | Name::GetLock | Name::GetData)
            }
            (Act::Foreign, At::Storage(name, _)) => name == Name::GetLock,
            (Act::Fail | Act::Foreign, At::Oracle(_)) => false,
            _ => true,
        };
        assert!(possible, "the act cannot happen at {at:?}");
        *crate::lock(&self.0) = State {
            armed: Some((at, act)),
            ..State::default()
        };
    }

    /// Takes the plan back. True when its act happened.
    pub fn disarm(&self) -> bool {
        // Taken out of the lock before it drops: what it holds may use the storage.
        let state = std::mem::take(&mut *crate::lock(&self.0));
        state.happened
    }

    /// Counts a call and gives its act out, if this is the chosen one.
    fn call(&self, name: Option<Name>) -> Option<Act> {
        let mut state = crate::lock(&self.0);
        let kind = name.map_or(9, |name| name as usize);
        state.calls[kind] += 1;
        let nth = state.calls[kind];
        let here = name.map_or(At::Oracle(nth), |name| At::Storage(name, nth));
        let (_, act) = state.armed.take_if(|(at, _)| *at == here)?;
        state.happened = true;
        Some(act)
    }

    /// Makes one call of `inner` with what the plan says for it. `failed` and `foreign` are
    /// the answers of `Fail` and `Foreign`, for the methods that `arm` lets them reach.
    fn run<R>(
        &self,
        name: Option<Name>,
        inner: impl FnOnce() -> R,
        failed: impl FnOnce() -> R,
        foreign: impl FnOnce(R) -> R,
    ) -> R {
        point();
        match self.call(name) {
            None => inner(),
            Some(Act::Panic) => inject(),
            Some(Act::Fail) => failed(),
            Some(Act::Foreign) => foreign(inner()),
            Some(Act::Before(before)) => {
                before();
                inner()
            }
            Some(Act::After(after)) => {
                let answer = inner();
                after();
                answer
            }
        }
    }

    /// [`run`](Self::run) for a method that can neither fail nor answer a foreign lock.
    fn plain<R>(&self, name: Option<Name>, inner: impl FnOnce() -> R) -> R {
        self.run(
            name,
            inner,
            || unreachable!("`arm` refuses `Fail` here"),
            |answer| answer,
        )
    }
}

/// `kovan_mvcc::Storage` over an `InMemoryStorage`.
pub struct Interposed {
    inner: InMemoryStorage,
    plan: Plan,
}

impl Storage for Interposed {
    fn get_lock(&self, key: &[u8]) -> Option<LockInfo> {
        self.plan.run(
            Some(Name::GetLock),
            || self.inner.get_lock(key),
            || None,
            |found| {
                found.map(|mut lock| {
                    lock.txn_id = !lock.txn_id;
                    lock
                })
            },
        )
    }

    fn put_lock(&self, key: &[u8], lock: LockInfo) -> Result<(), MvccError> {
        self.plan.run(
            Some(Name::PutLock),
            || self.inner.put_lock(key, lock),
            || Err(MvccError::StorageError("injected".to_owned())),
            |answer| answer,
        )
    }

    fn delete_lock(&self, key: &[u8]) {
        self.plan
            .plain(Some(Name::DeleteLock), || self.inner.delete_lock(key));
        moved();
    }

    fn get_latest_write(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        self.plan.plain(Some(Name::LatestWrite), || {
            self.inner.get_latest_write(key, ts)
        })
    }

    fn get_latest_commit(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        self.plan.plain(Some(Name::LatestCommit), || {
            self.inner.get_latest_commit(key, ts)
        })
    }

    fn put_write(&self, key: &[u8], commit_ts: u64, info: WriteInfo) {
        self.plan.plain(Some(Name::PutWrite), || {
            self.inner.put_write(key, commit_ts, info)
        })
    }

    fn get_data(&self, key: &[u8], start_ts: u64) -> Option<Value> {
        self.plan.run(
            Some(Name::GetData),
            || self.inner.get_data(key, start_ts),
            || None,
            |answer| answer,
        )
    }

    fn put_data(&self, key: &[u8], start_ts: u64, value: Value) {
        self.plan.plain(Some(Name::PutData), || {
            self.inner.put_data(key, start_ts, value)
        })
    }

    fn delete_data(&self, key: &[u8], start_ts: u64) {
        self.plan.plain(Some(Name::DeleteData), || {
            self.inner.delete_data(key, start_ts)
        })
    }

    // The collection's methods are not among the chosen calls; they are points all the same.
    fn gc_writes(&self, key: &[u8], watermark: u64) -> usize {
        point();
        self.inner.gc_writes(key, watermark)
    }

    fn gc_data(&self, key: &[u8], watermark: u64) -> usize {
        point();
        self.inner.gc_data(key, watermark)
    }

    fn scan_write_keys(&self) -> Vec<Vec<u8>> {
        point();
        self.inner.scan_write_keys()
    }

    // A validation asks it after its looks: a point as well.
    fn gc_floor(&self, key: &[u8]) -> Option<u64> {
        point();
        self.inner.gc_floor(key)
    }
}

/// `kovan_mvcc::TimestampOracle` over a `LocalTimestampOracle`.
pub struct InterposedOracle {
    inner: LocalTimestampOracle,
    plan: Plan,
    last: AtomicU64,
}

impl InterposedOracle {
    /// The last timestamp it gave, 0 before the first.
    pub fn last(&self) -> u64 {
        self.last.load(Ordering::SeqCst)
    }
}

impl TimestampOracle for InterposedOracle {
    fn get_timestamp(&self) -> u64 {
        self.plan.plain(None, || {
            let timestamp = self.inner.get_timestamp();
            self.last.fetch_max(timestamp, Ordering::SeqCst);
            timestamp
        })
    }
}

/// A storage and an oracle that share one plan.
pub fn interposed() -> (Arc<Interposed>, Arc<InterposedOracle>, Plan) {
    let plan = Plan::default();
    let storage = Interposed {
        inner: InMemoryStorage::new(),
        plan: plan.clone(),
    };
    let oracle = InterposedOracle {
        inner: LocalTimestampOracle::new(),
        plan: plan.clone(),
        last: AtomicU64::new(0),
    };
    (Arc::new(storage), Arc::new(oracle), plan)
}
