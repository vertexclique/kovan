//! Trace events for the TLA+ trace validation under `autospec/kovan-mvcc/`.
//!
//! This module is not part of kovan-mvcc. `autospec/kovan-mvcc/harness/instrument.py` adds it,
//! and the calls to it, to a private copy of the crate; see
//! `autospec/kovan-mvcc/spec/instrumentation-spec.md`.
//!
//! Each thread writes to a buffer of its own, so that tracing adds no shared write between
//! two calls of the code under test. An event carries the interval in which its one call ran
//! (`start`, `end`, nanoseconds on one monotonic clock read by every thread) and what the call
//! answered. Between two events a thread sleeps now and then (`pause`), so that the steps of
//! several transactions interleave also when a transaction takes less than a time slice.

use crate::error::MvccError;
use crate::lock_table::LockInfo;
use crate::percolator::IsolationLevel;
use crate::storage::{WriteInfo, WriteKind};
use std::cell::{Cell, RefCell};
use std::fmt::{self, Write as _};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

static DONE: Mutex<Vec<(String, String)>> = Mutex::new(Vec::new());
static BASE: OnceLock<Instant> = OnceLock::new();

/// One entry a walk of a registry met: the transaction, its timestamp, the interval of `next`.
type Met = (u128, u64, u64, u64);

thread_local! {
    static BUF: RefCell<Option<(String, String)>> = const { RefCell::new(None) };
    static WALK: RefCell<Vec<Met>> = const { RefCell::new(Vec::new()) };
    static CALLER: Cell<u128> = const { Cell::new(0) };
    static UNWOUND: Cell<u128> = const { Cell::new(0) };
    static DICE: Cell<u64> = const { Cell::new(0) };
}

/// Starts the clock. Call once, before any thread is traced.
pub fn init() {
    BASE.get_or_init(Instant::now);
}

/// Names the calling thread in the trace. A thread that is not named is not traced.
pub fn thread(name: &str) {
    init();
    BUF.with(|b| *b.borrow_mut() = Some((name.to_owned(), String::with_capacity(1 << 18))));
    let seed = name
        .bytes()
        .fold(now(), |h, b| h.rotate_left(9) ^ u64::from(b));
    DICE.with(|d| d.set(seed | 1));
}

/// One time in four, sleeps for up to 64 microseconds (and the timer's slack).
fn pause() {
    let x = DICE.with(|d| {
        let mut x = d.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        d.set(x);
        x
    });
    if x & 3 == 1 {
        std::thread::sleep(Duration::from_micros(x >> 58));
    }
}

/// Hands the calling thread's events over, before the thread ends.
pub fn finish() {
    if let Some(buf) = BUF.with(|b| b.borrow_mut().take()) {
        DONE.lock().unwrap_or_else(|e| e.into_inner()).push(buf);
    }
}

/// Nanoseconds since [`init`].
#[inline]
pub fn now() -> u64 {
    BASE.get()
        .map_or(0, |base| base.elapsed().as_nanos() as u64)
}

/// Records one event of the calling thread: its name, its interval, and `fields`, which is
/// empty or starts with a comma.
pub fn emit(event: &str, start: u64, end: u64, fields: fmt::Arguments<'_>) {
    BUF.with(|b| {
        if let Some((_, text)) = b.borrow_mut().as_mut() {
            let _ = writeln!(
                text,
                "{{\"event\":\"{event}\",\"start\":{start},\"end\":{end}{fields}}}"
            );
        }
    });
    pause();
}

/// Records an event with no width: a step of the thread's own, or what a call answered.
pub fn op(event: &str, fields: fmt::Arguments<'_>) {
    let at = now();
    emit(event, at, at, fields);
}

/// Records that the run took a path the model leaves out. A trace with such an event is not
/// validated.
pub fn unmodeled(what: &str) {
    op("Unmodeled", format_args!(",\"what\":\"{what}\""));
}

/// A transaction, as the field `x`.
pub struct X(pub u128);
impl fmt::Display for X {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ",\"x\":\"{:x}\"", self.0)
    }
}

/// A key, as the field `k`. The scenarios' keys are text.
pub struct K<'a>(pub &'a [u8]);
impl fmt::Display for K<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ",\"k\":\"{}\"", String::from_utf8_lossy(self.0))
    }
}

/// What a lookup of a lock answered: its holder (0: none) and the holder's `start_ts`.
pub struct Lock<'a>(pub &'a Option<LockInfo>);
impl fmt::Display for Lock<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (holder, start) = self.0.as_ref().map_or((0, 0), |l| (l.txn_id, l.start_ts));
        write!(f, ",\"holder\":\"{holder:x}\",\"lstart\":{start}")
    }
}

/// What a lookup of a record answered.
pub struct Rec<'a>(pub &'a Option<(u64, WriteInfo)>);
impl fmt::Display for Rec<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (ts, kind) = self
            .0
            .as_ref()
            .map_or((0, "none"), |(ts, info)| (*ts, kind(info.kind)));
        write!(f, ",\"rts\":{ts},\"rkind\":\"{kind}\"")
    }
}

/// Who held the lock `put_lock` asked for: 0 when the call took it.
pub fn taken(answer: &Result<(), MvccError>) -> u128 {
    match answer {
        Ok(()) => 0,
        Err(MvccError::LockConflict { holder_txn, .. }) => *holder_txn,
        Err(_) => {
            unmodeled("put_lock failed without a holder");
            0
        }
    }
}

pub fn kind(kind: WriteKind) -> &'static str {
    match kind {
        WriteKind::Put => "put",
        WriteKind::Delete => "del",
        WriteKind::Rollback => "rb",
    }
}

pub fn level(level: IsolationLevel) -> &'static str {
    match level {
        IsolationLevel::ReadCommitted => "RC",
        IsolationLevel::RepeatableRead => "RR",
        IsolationLevel::Serializable => "SER",
    }
}

/// The name of the error a call ended with, empty for `Ok`.
pub fn error<T>(answer: &Result<T, MvccError>) -> &'static str {
    match answer {
        Ok(_) => "",
        Err(MvccError::LockConflict { .. }) => "LockConflict",
        Err(MvccError::WriteConflict { .. }) => "WriteConflict",
        Err(MvccError::RollbackRecord { .. }) => "RollbackRecord",
        Err(MvccError::PrimaryLockMissing { .. }) => "PrimaryLockMissing",
        Err(MvccError::PrimaryLockMismatch) => "PrimaryLockMismatch",
        Err(MvccError::SerializationFailure { .. }) => "SerializationFailure",
        Err(MvccError::StorageError(_)) => "StorageError",
    }
}

/// Runs a call that may unwind: records that it did, and lets the unwinding go on.
pub fn unwinds<R>(x: u128, call: impl FnOnce() -> R) -> R {
    catch_unwind(AssertUnwindSafe(call)).unwrap_or_else(|panic| {
        op("Unwind", format_args!("{}", X(x)));
        UNWOUND.with(|u| u.set(x));
        resume_unwind(panic)
    })
}

/// Whether the transaction is dropped by the unwinding [`unwinds`] recorded, which is no
/// decision of its owner to drop it.
pub fn unwinding(x: u128) -> bool {
    UNWOUND.with(Cell::get) == x
}

/// The guard of the Serializable commits' mutex, recording its release.
pub struct Held<G> {
    guard: Option<G>,
    x: u128,
}
impl<G> Held<G> {
    pub fn new(guard: G, x: u128) -> Self {
        Self {
            guard: Some(guard),
            x,
        }
    }
}
impl<G> Drop for Held<G> {
    fn drop(&mut self) {
        let start = now();
        drop(self.guard.take());
        let end = now();
        // While unwinding, the model releases the mutex in the step `Unwind` recorded.
        if !std::thread::panicking() {
            emit("CmSunlock", start, end, format_args!("{}", X(self.x)));
        }
    }
}

/// The transaction the calling thread asks `safe_read_ts` for.
pub fn asks_for(x: u128) {
    CALLER.with(|c| c.set(x));
}
pub fn caller() -> X {
    X(CALLER.with(Cell::get))
}

/// A walk of a registry starts.
pub fn walk() {
    WALK.with(|w| w.borrow_mut().clear());
}
/// The walk met an entry.
pub fn met(txn: u128, at: u64, start: u64, end: u64) {
    WALK.with(|w| w.borrow_mut().push((txn, at, start, end)));
}
/// The walk is over: records its start, with the entries it met, then each of them.
pub fn walked(
    starts: &str,
    start: u64,
    end: u64,
    fields: fmt::Arguments<'_>,
    meets: &str,
    x: &str,
) {
    let entries = WALK.with(|w| std::mem::take(&mut *w.borrow_mut()));
    let mut met = String::new();
    for (i, (txn, ..)) in entries.iter().enumerate() {
        let _ = write!(met, "{}\"{txn:x}\"", if i == 0 { "" } else { "," });
    }
    emit(starts, start, end, format_args!("{fields},\"met\":[{met}]"));
    for (txn, at, start, end) in entries {
        emit(
            meets,
            start,
            end,
            format_args!("{x},\"u\":\"{txn:x}\",\"at\":{at}"),
        );
    }
}

/// `gc_data` found no version to keep: it removes nothing.
pub fn keeps_nothing(key: &[u8], start: u64) -> usize {
    emit(
        "GcDataKeep",
        start,
        now(),
        format_args!("{},\"keep\":0", K(key)),
    );
    op("GcDataCut", format_args!("{},\"removed\":0", K(key)));
    0
}

/// Writes every finished thread's events to `<dir>/<thread>.ndjson`.
pub fn dump(dir: &str) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for (name, text) in DONE.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        std::fs::write(format!("{dir}/{name}.ndjson"), text)?;
    }
    Ok(())
}
