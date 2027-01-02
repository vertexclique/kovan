//! A storage and an oracle in one, for a test that needs a step of one transaction between
//! two steps of another, on one thread and with no timing.
//!
//! A test hands a [`Stage`] one-shot hooks: a closure, and the call it runs before or after.
//! A hook is taken off the list before it runs, so it may use the same stage: another
//! transaction's whole commit runs inside one call of the first. The schedules that need a
//! transaction stopped half way while another runs use two threads and a [`pause`].
//!
//! Every write is audited as it is made: data and records only under the key's lock, a record
//! above every record of its key, the primary's record before a secondary's. [`Stage::finish`]
//! says what was left behind.

use kovan_mvcc::{
    InMemoryStorage, KovanMVCC, LocalTimestampOracle, LockInfo, MvccError, Storage,
    TimestampOracle, Value, WriteInfo, WriteKind,
};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

/// How long a test waits for another thread before it calls that a hang.
pub const DEADLINE: Duration = Duration::from_secs(60);

/// A call of the storage or of the oracle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Call {
    GetLock,
    PutLock,
    DeleteLock,
    LatestWrite,
    LatestCommit,
    PutWrite,
    Read,
    GetData,
    PutData,
    DeleteData,
    Oracle,
}

/// Where a hook runs: before or after the `nth` call that matches, counted from the moment
/// the hook is set.
#[derive(Debug, Clone)]
pub struct Step {
    after: bool,
    call: Option<Call>,
    key: Option<Vec<u8>>,
    left: usize,
}

/// Before the next `call`.
pub fn before(call: Call) -> Step {
    Step {
        after: false,
        call: Some(call),
        key: None,
        left: 1,
    }
}

/// After the next `call`: it has its answer and has not returned it.
pub fn after(call: Call) -> Step {
    Step {
        after: true,
        ..before(call)
    }
}

/// Before the `nth` call of any kind, from 1.
pub fn before_call(nth: usize) -> Step {
    Step {
        after: false,
        call: None,
        key: None,
        left: nth,
    }
}

/// After the `nth` call of any kind, from 1.
pub fn after_call(nth: usize) -> Step {
    Step {
        after: true,
        ..before_call(nth)
    }
}

impl Step {
    /// Only calls for this key.
    pub fn of(mut self, key: &[u8]) -> Self {
        self.key = Some(key.to_vec());
        self
    }

    /// The `nth` match, from 1, in place of the next.
    pub fn nth(mut self, nth: usize) -> Self {
        self.left = nth;
        self
    }
}

struct Hook {
    step: Step,
    run: Box<dyn FnOnce() + Send>,
    /// A hook the right code may never reach.
    optional: bool,
}

#[derive(Default)]
struct Seen {
    breaches: Vec<String>,
    keys: BTreeSet<Vec<u8>>,
    data: BTreeSet<(Vec<u8>, u64)>,
    calls: usize,
}

/// What an injected panic carries.
#[derive(Debug)]
pub struct Injected;

/// Raises a panic without the panic hook, so nothing is printed.
pub fn inject() -> ! {
    std::panic::resume_unwind(Box::new(Injected))
}

/// An `InMemoryStorage` and a `LocalTimestampOracle` behind hooks and an audit.
pub struct Stage {
    inner: InMemoryStorage,
    oracle: LocalTimestampOracle,
    hooks: Mutex<Vec<Hook>>,
    seen: Mutex<Seen>,
    /// Every call panics from now on.
    broken: AtomicBool,
    /// It names no floor, as a storage written before `Storage::gc_floor`.
    floorless: AtomicBool,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Stage {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: InMemoryStorage::new(),
            oracle: LocalTimestampOracle::new(),
            hooks: Mutex::new(Vec::new()),
            seen: Mutex::new(Seen::default()),
            broken: AtomicBool::new(false),
            floorless: AtomicBool::new(false),
        })
    }

    /// From now on the storage names no floor.
    pub fn name_no_floor(&self) {
        self.floorless.store(true, Ordering::SeqCst);
    }

    /// A database over this storage and this oracle.
    pub fn db(self: &Arc<Self>) -> KovanMVCC {
        KovanMVCC::with_storage_and_oracle(self.clone(), self.clone())
    }

    /// Runs `run` once, at `step`.
    pub fn at(&self, step: Step, run: impl FnOnce() + Send + 'static) {
        locked(&self.hooks).push(Hook {
            step,
            run: Box::new(run),
            optional: false,
        });
    }

    /// Runs `run` once, at `step`, if the code comes there.
    pub fn maybe_at(&self, step: Step, run: impl FnOnce() + Send + 'static) {
        locked(&self.hooks).push(Hook {
            step,
            run: Box::new(run),
            optional: true,
        });
    }

    /// The calls made so far, of the storage and of the oracle.
    pub fn calls(&self) -> usize {
        locked(&self.seen).calls
    }

    /// Every call panics from now on: a storage that is gone.
    pub fn break_for_good(&self) {
        self.broken.store(true, Ordering::SeqCst);
    }

    /// The storage answers again.
    pub fn mend(&self) {
        self.broken.store(false, Ordering::SeqCst);
    }

    /// One side of a call: its count, and the hooks that are due.
    fn side(&self, after: bool, call: Call, key: Option<&[u8]>) {
        if self.broken.load(Ordering::SeqCst) {
            inject();
        }
        if !after {
            locked(&self.seen).calls += 1;
        }
        let due: Vec<Hook> = {
            let mut hooks = locked(&self.hooks);
            let mut due = Vec::new();
            let mut at = 0;
            while at < hooks.len() {
                let step = &mut hooks[at].step;
                let matches = step.after == after
                    && step.call.is_none_or(|wanted| wanted == call)
                    && step.key.as_deref().is_none_or(|wanted| Some(wanted) == key);
                if matches {
                    step.left -= 1;
                }
                if matches && step.left == 0 {
                    due.push(hooks.remove(at));
                } else {
                    at += 1;
                }
            }
            due
        };
        // Outside the list's lock: a hook uses this stage.
        for hook in due {
            (hook.run)();
        }
    }

    fn around<R>(&self, call: Call, key: Option<&[u8]>, inner: impl FnOnce() -> R) -> R {
        self.side(false, call, key);
        let answer = inner();
        self.side(true, call, key);
        answer
    }

    fn breach(&self, what: String) -> ! {
        locked(&self.seen).breaches.push(what.clone());
        panic!("{what}");
    }

    /// The transaction that began at `start_ts` holds the key's lock.
    fn held(&self, call: &str, key: &[u8], start_ts: u64) -> LockInfo {
        match self.inner.get_lock(key) {
            Some(lock) if lock.start_ts == start_ts => lock,
            other => self.breach(format!(
                "{call} of key {key:?} by the transaction of {start_ts} without its lock: {other:?}"
            )),
        }
    }

    /// Every record of the key, newest first.
    pub fn records(&self, key: &[u8]) -> Vec<(u64, WriteInfo)> {
        let mut records = Vec::new();
        let mut bound = u64::MAX;
        while let Some((ts, info)) = self.inner.get_latest_write(key, bound) {
            records.push((ts, info));
            if ts == 0 {
                break;
            }
            bound = ts - 1;
        }
        records
    }

    /// Nothing is left behind: every hook ran, no write broke a rule, no key is locked, no
    /// data is without the record that names it, and no transaction is registered.
    pub fn finish(&self, dbs: &[&KovanMVCC]) {
        let waiting: Vec<Step> = locked(&self.hooks)
            .drain(..)
            .filter(|hook| !hook.optional)
            .map(|hook| hook.step)
            .collect();
        assert!(waiting.is_empty(), "hooks that never ran: {waiting:?}");
        let seen = locked(&self.seen);
        assert!(seen.breaches.is_empty(), "{:?}", seen.breaches);
        for key in &seen.keys {
            let lock = self.inner.get_lock(key);
            assert!(lock.is_none(), "key {key:?} is left locked: {lock:?}");
        }
        for (key, start_ts) in &seen.data {
            let named = self
                .records(key)
                .iter()
                .any(|(_, info)| info.start_ts == *start_ts && info.kind == WriteKind::Put);
            assert!(
                named || self.inner.get_data(key, *start_ts).is_none(),
                "the data of key {key:?} at {start_ts} is left with no record"
            );
        }
        for db in dbs {
            assert!(db.active_txns().is_empty(), "a transaction is left active");
            assert!(
                db.inflight_writes().is_empty(),
                "a writer is left registered"
            );
        }
    }
}

impl Storage for Stage {
    fn get_lock(&self, key: &[u8]) -> Option<LockInfo> {
        self.around(Call::GetLock, Some(key), || self.inner.get_lock(key))
    }

    fn put_lock(&self, key: &[u8], lock: LockInfo) -> Result<(), MvccError> {
        locked(&self.seen).keys.insert(key.to_vec());
        self.around(Call::PutLock, Some(key), || self.inner.put_lock(key, lock))
    }

    fn delete_lock(&self, key: &[u8]) {
        self.around(Call::DeleteLock, Some(key), || self.inner.delete_lock(key))
    }

    fn get_latest_write(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        self.around(Call::LatestWrite, Some(key), || {
            self.inner.get_latest_write(key, ts)
        })
    }

    fn get_latest_commit(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        self.around(Call::LatestCommit, Some(key), || {
            self.inner.get_latest_commit(key, ts)
        })
    }

    fn put_write(&self, key: &[u8], commit_ts: u64, info: WriteInfo) {
        self.around(Call::PutWrite, Some(key), || {
            let lock = self.held("put_write", key, info.start_ts);
            if let Some((newest, _)) = self.inner.get_latest_write(key, u64::MAX)
                && newest >= commit_ts
            {
                self.breach(format!(
                    "a record of key {key:?} at {commit_ts} under the one at {newest}"
                ));
            }
            if *lock.primary_key != *key && info.kind != WriteKind::Rollback {
                let primary = self.inner.get_latest_write(&lock.primary_key, commit_ts);
                if !primary
                    .is_some_and(|(ts, first)| ts == commit_ts && first.start_ts == info.start_ts)
                {
                    self.breach(format!(
                        "the record of the secondary {key:?} at {commit_ts} before its primary's"
                    ));
                }
            }
            self.inner.put_write(key, commit_ts, info)
        })
    }

    fn read_committed(&self, key: &[u8], ts: u64) -> Result<Option<Vec<u8>>, MvccError> {
        self.around(Call::Read, Some(key), || self.inner.read_committed(key, ts))
    }

    fn get_data(&self, key: &[u8], start_ts: u64) -> Option<Value> {
        self.around(Call::GetData, Some(key), || {
            self.inner.get_data(key, start_ts)
        })
    }

    fn put_data(&self, key: &[u8], start_ts: u64, value: Value) {
        self.around(Call::PutData, Some(key), || {
            self.held("put_data", key, start_ts);
            locked(&self.seen).data.insert((key.to_vec(), start_ts));
            self.inner.put_data(key, start_ts, value)
        })
    }

    fn delete_data(&self, key: &[u8], start_ts: u64) {
        self.around(Call::DeleteData, Some(key), || {
            self.held("delete_data", key, start_ts);
            self.inner.delete_data(key, start_ts)
        })
    }

    fn gc_writes(&self, key: &[u8], watermark: u64) -> usize {
        self.inner.gc_writes(key, watermark)
    }

    fn gc_data(&self, key: &[u8], watermark: u64) -> usize {
        self.inner.gc_data(key, watermark)
    }

    fn scan_write_keys(&self) -> Vec<Vec<u8>> {
        self.inner.scan_write_keys()
    }

    fn gc_floor(&self, key: &[u8]) -> Option<u64> {
        if self.floorless.load(Ordering::SeqCst) {
            return None;
        }
        self.inner.gc_floor(key)
    }
}

impl TimestampOracle for Stage {
    fn get_timestamp(&self) -> u64 {
        self.around(Call::Oracle, None, || self.oracle.get_timestamp())
    }
}

/// What a hook hands back to the test that set it.
pub struct Out<T>(Arc<Mutex<Option<T>>>);

impl<T> Clone for Out<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> Out<T> {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(None)))
    }

    pub fn put(&self, value: T) {
        *locked(&self.0) = Some(value);
    }

    /// What the hook put there.
    #[track_caller]
    pub fn take(&self) -> T {
        locked(&self.0).take().expect("the hook did not run")
    }
}

/// The side of a pause that stops.
pub struct Pause {
    reached: Sender<()>,
    go: Receiver<()>,
}

/// The side of a pause that lets the other go on. Shared by reference: a hook and the test
/// that set it both hold it.
pub struct Hold {
    reached: Mutex<Receiver<()>>,
    go: Sender<()>,
}

/// A place where one thread stops until another lets it go on.
pub fn pause() -> (Pause, Arc<Hold>) {
    let (reached, was_reached) = channel();
    let (go, may_go) = channel();
    let pause = Pause {
        reached,
        go: may_go,
    };
    let hold = Hold {
        reached: Mutex::new(was_reached),
        go,
    };
    (pause, Arc::new(hold))
}

impl Pause {
    /// Says that this thread is here, and stops until it is let go. A test that has failed
    /// and dropped its side lets it go too.
    pub fn here(self) {
        let _ = self.reached.send(());
        let _ = self.go.recv_timeout(DEADLINE);
    }
}

impl Hold {
    /// Waits until the other thread has stopped.
    #[track_caller]
    pub fn wait(&self) {
        locked(&self.reached)
            .recv_timeout(DEADLINE)
            .expect("the other thread never came to its pause");
    }

    /// Lets the other thread go on, whether or not it has stopped yet.
    pub fn release(&self) {
        let _ = self.go.send(());
    }
}
