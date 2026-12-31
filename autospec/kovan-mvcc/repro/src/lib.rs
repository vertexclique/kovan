//! Reproductions of the defects recorded in `autospec/kovan-mvcc/confirmed-bugs.md`, one test
//! file each under `tests/`, through the crate's public API. Every test states what the crate
//! documents and fails where the code does otherwise; `tests/controls.rs` holds the same steps
//! without the trigger, which pass. `tests/acceptance.rs` is no reproduction: it holds what the
//! commit and the version lists that are to replace the crate's mutexes must keep, and passes.
//!
//! What they share: an oracle and a storage whose next answer can fail or arrive late, a
//! collection of one key, threads started together, the bytes the process holds.

use kovan_mvcc::{
    InMemoryStorage, IsolationLevel, KovanMVCC, LocalTimestampOracle, LockInfo, MvccError, Storage,
    TimestampOracle, Value, WriteInfo,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

pub const READ_COMMITTED: IsolationLevel = IsolationLevel::ReadCommitted;
pub const REPEATABLE_READ: IsolationLevel = IsolationLevel::RepeatableRead;
pub const SERIALIZABLE: IsolationLevel = IsolationLevel::Serializable;

/// How long a test waits for another thread before it fails.
pub const DEADLINE: Duration = Duration::from_secs(60);

type Then = Box<dyn FnOnce()>;

thread_local! {
    static NEXT_TIMESTAMP: RefCell<Option<Then>> = const { RefCell::new(None) };
    static POINTS_LEFT: Cell<usize> = const { Cell::new(0) };
    static PASSED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    static AT_POINT: RefCell<Vec<(&'static str, Then)>> = const { RefCell::new(Vec::new()) };
}

/// Runs `then` on this thread's next request for a timestamp, once the service has the answer
/// and before it arrives: the service is slow, or gone (a panic: `get_timestamp` answers a plain
/// `u64`, so an implementation has no other way to say so).
pub fn next_timestamp(then: impl FnOnce() + 'static) {
    NEXT_TIMESTAMP.with(|next| *next.borrow_mut() = Some(Box::new(then)));
}

/// A timestamp service, one of the uses the document of `TimestampOracle` names.
#[derive(Default)]
pub struct Remote(LocalTimestampOracle);

impl TimestampOracle for Remote {
    fn get_timestamp(&self) -> u64 {
        let ts = self.0.get_timestamp();
        if let Some(then) = NEXT_TIMESTAMP.with(|next| next.borrow_mut().take()) {
            then();
        }
        ts
    }
}

/// Makes the device fail once, at the `n`-th point this thread reaches from now on: each call of
/// a [`Device`] has two, before it does its work and after it. 0: never.
pub fn fail_at(n: usize) {
    if n > 0 {
        PASSED.with(|passed| passed.borrow_mut().clear());
    }
    POINTS_LEFT.with(|left| left.set(n));
}

/// The points this thread passed since [`fail_at`]; the last one is where the device failed.
pub fn passed() -> Vec<String> {
    PASSED.with(|passed| passed.borrow().clone())
}

/// Runs `then` when this thread next reaches the point `at` of a [`Device`], for example
/// `after put_data(a)`: a device that takes its time.
pub fn when(at: &'static str, then: impl FnOnce() + 'static) {
    AT_POINT.with(|points| points.borrow_mut().push((at, Box::new(then))));
}

/// One call of the program's own code, with its two points.
fn call<R>(name: &str, key: &[u8], work: impl FnOnce() -> R) -> R {
    let point = |when: &str| {
        let at = format!("{when} {name}({})", String::from_utf8_lossy(key));
        let then = AT_POINT.with(|points| {
            let mut points = points.borrow_mut();
            let found = points.iter().position(|(point, _)| *point == at);
            found.map(|n| points.remove(n).1)
        });
        if let Some(then) = then {
            then();
        }
        let left = POINTS_LEFT.with(|left| left.replace(left.get().saturating_sub(1)));
        if left > 0 {
            PASSED.with(|passed| passed.borrow_mut().push(at));
        }
        assert!(left != 1, "the device failed");
    };
    point("before");
    let answer = work();
    point("after");
    answer
}

/// A storage over a device that can fail or be slow, and the timestamp service beside it:
/// `put_write` and most others answer nothing, `get_timestamp` a plain `u64`, so such an
/// implementation has only a panic to say that it failed.
#[derive(Default)]
pub struct Device(InMemoryStorage, LocalTimestampOracle);

impl TimestampOracle for Device {
    fn get_timestamp(&self) -> u64 {
        call("get_timestamp", b"", || self.1.get_timestamp())
    }
}

/// A database over a [`Device`].
pub fn on_a_device() -> KovanMVCC {
    let device = Arc::new(Device::default());
    KovanMVCC::with_storage_and_oracle(device.clone(), device)
}

impl Storage for Device {
    fn get_lock(&self, key: &[u8]) -> Option<LockInfo> {
        call("get_lock", key, || self.0.get_lock(key))
    }
    fn put_lock(&self, key: &[u8], lock: LockInfo) -> Result<(), MvccError> {
        call("put_lock", key, || self.0.put_lock(key, lock))
    }
    fn delete_lock(&self, key: &[u8]) {
        call("delete_lock", key, || self.0.delete_lock(key))
    }
    fn get_latest_write(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        call("get_latest_write", key, || self.0.get_latest_write(key, ts))
    }
    fn get_latest_commit(&self, key: &[u8], ts: u64) -> Option<(u64, WriteInfo)> {
        call("get_latest_commit", key, || {
            self.0.get_latest_commit(key, ts)
        })
    }
    fn put_write(&self, key: &[u8], commit_ts: u64, info: WriteInfo) {
        call("put_write", key, || self.0.put_write(key, commit_ts, info))
    }
    fn get_data(&self, key: &[u8], start_ts: u64) -> Option<Value> {
        call("get_data", key, || self.0.get_data(key, start_ts))
    }
    fn put_data(&self, key: &[u8], start_ts: u64, value: Value) {
        call("put_data", key, || self.0.put_data(key, start_ts, value))
    }
    fn delete_data(&self, key: &[u8], start_ts: u64) {
        call("delete_data", key, || self.0.delete_data(key, start_ts))
    }
    fn gc_writes(&self, key: &[u8], watermark: u64) -> usize {
        self.0.gc_writes(key, watermark)
    }
    fn gc_data(&self, key: &[u8], watermark: u64) -> usize {
        self.0.gc_data(key, watermark)
    }
    fn scan_write_keys(&self) -> Vec<Vec<u8>> {
        self.0.scan_write_keys()
    }
    fn gc_floor(&self, key: &[u8]) -> Option<u64> {
        self.0.gc_floor(key)
    }
}

/// The message of the panic `f` has to end with.
pub fn caught<R>(f: impl FnOnce() -> R) -> String {
    let Err(panic) = catch_unwind(AssertUnwindSafe(f)) else {
        panic!("the call returned: the case was not reached");
    };
    let text = panic.downcast_ref::<String>().cloned();
    text.or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}

/// Writes one key in a transaction of its own.
pub fn put(db: &KovanMVCC, key: &str, value: &str) -> Result<u64, MvccError> {
    let mut txn = db.begin();
    txn.write(key, value.into())?;
    txn.commit()
}

/// Reads one key in a transaction of its own.
pub fn get(db: &KovanMVCC, key: &str) -> Result<Option<String>, MvccError> {
    db.begin().read(key).map(|value| value.map(text))
}

/// A value as text.
pub fn text(value: Vec<u8>) -> String {
    String::from_utf8(value).expect("the tests write text")
}

/// The value a storage holds for a key at a timestamp, as `Txn::read` looks it up.
pub fn value_at(db: &KovanMVCC, key: &str, ts: u64) -> Option<String> {
    let (_, record) = db.storage().get_latest_commit(key.as_bytes(), ts)?;
    let value = db.storage().get_data(key.as_bytes(), record.start_ts)?;
    Some(text(value.to_vec()))
}

/// Collects one key's records and data below `watermark`; answers how many went.
pub fn collect(db: &KovanMVCC, key: &str, watermark: u64) -> usize {
    db.storage().gc_writes(key.as_bytes(), watermark)
        + db.storage().gc_data(key.as_bytes(), watermark)
}

/// A place threads leave together, again and again.
pub struct Gate {
    threads: usize,
    arrived: AtomicUsize,
}

impl Gate {
    pub fn new(threads: usize) -> Self {
        Self {
            threads,
            arrived: AtomicUsize::new(0),
        }
    }

    /// Waits until every thread is here.
    pub fn pass(&self) {
        let last = self.arrived.fetch_add(1, Ordering::AcqRel) / self.threads * self.threads
            + self.threads;
        let mut looks = 0u32;
        while self.arrived.load(Ordering::Acquire) < last {
            looks += 1;
            if looks.is_multiple_of(1 << 12) {
                std::thread::yield_now();
            }
            std::hint::spin_loop();
        }
    }
}

/// Steps threads take in turn.
#[derive(Default)]
pub struct Turns(AtomicUsize);

impl Turns {
    pub fn pass(&self) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }

    /// Waits until `n` turns have passed.
    pub fn wait(&self, n: usize) {
        assert!(self.passed_within(n, DEADLINE), "turn {n} never came");
    }

    /// Whether `n` turns pass within `time`.
    pub fn passed_within(&self, n: usize, time: Duration) -> bool {
        let start = Instant::now();
        while self.0.load(Ordering::Acquire) < n {
            if start.elapsed() > time {
                return false;
            }
            std::thread::sleep(Duration::from_micros(50));
        }
        true
    }
}

static SERIAL: Mutex<()> = Mutex::new(());

/// One test of a file at a time: the bytes held are counted for the whole process.
pub fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// The system's allocator, counting the bytes it has given out and not got back.
pub struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to `System` unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HELD.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// The bytes held now, once kovan has freed what this thread retired. Only a test file whose
/// global allocator is [`Counting`] can ask.
pub fn held() -> usize {
    kovan::flush();
    let held = HELD.load(Ordering::Relaxed);
    assert!(held > 0, "the test file does not count");
    held
}

/// A Serializable commit on a device that fails at the `n`-th point of it (0: never): where it
/// failed, and what is left of the transaction then. It read `r` and writes `a` and `b`; when it is
/// `refused`, `r` has a newer commit.
pub fn commit_failing_at(n: usize, refused: bool) -> (Option<String>, Vec<&'static str>) {
    let db = on_a_device();
    for key in ["a", "b", "r"] {
        put(&db, key, "old").expect("no rival");
    }
    let mut txn = db.begin_with_isolation(SERIALIZABLE);
    let (id, start_ts) = (txn.txn_id(), txn.start_ts());
    db.inflight_writes().register(id, start_ts);
    txn.read("r").expect("no lock");
    txn.write("a", b"new".to_vec()).expect("buffered");
    txn.write("b", b"new".to_vec()).expect("buffered");
    if refused {
        put(&db, "r", "newer").expect("no rival");
    }
    fail_at(n);
    let ended = catch_unwind(AssertUnwindSafe(|| txn.commit()));
    fail_at(0);
    let at = match ended {
        Err(_) => passed().pop(),
        Ok(Ok(_)) if !refused => None,
        Ok(Err(MvccError::SerializationFailure { .. })) if refused => None,
        Ok(other) => panic!("another case was meant: {other:?}"),
    };
    // The transaction is over. What is there of it, by the storage's own answers?
    put(&db, "other", "v").expect("no rival");
    let new = |key: &str| value_at(&db, key, u64::MAX).as_deref() == Some("new");
    let locked = |key: &str| db.storage().get_lock(key.as_bytes()).is_some();
    let unused = |key: &str| {
        let value = db.storage().get_data(key.as_bytes(), start_ts);
        value.is_some() && !new(key)
    };
    let left = [
        (locked("a") || locked("b"), "locks"),
        (db.gc_watermark() <= start_ts, "the watermark"),
        (!db.inflight_writes().is_empty(), "the in-flight entry"),
        (unused("a") || unused("b"), "values"),
        (new("a") != new("b"), "half of the commit"),
    ];
    let left = left.iter().filter_map(|(is, what)| is.then_some(*what));
    (at, left.collect())
}
