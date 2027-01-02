//! Trace events for the TLA+ trace validation under `autospec/kovan/`.
//!
//! This module is not part of kovan. `autospec/kovan/harness/instrument.py` adds it, and the
//! calls to it, to a private copy of the crate; see `autospec/kovan/spec/instrumentation-spec.md`.
//!
//! Each thread writes to a buffer of its own, so that tracing adds no shared write between
//! two operations of the code under test. An event carries the interval in which its one
//! operation ran (`start`, `end`, nanoseconds on one monotonic clock read by every thread)
//! and what the operation itself observed.

use std::cell::{Cell, UnsafeCell};
use std::fmt::{self, Write as _};
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

struct Buf {
    name: String,
    text: UnsafeCell<String>,
}

// SAFETY: `text` is written by the one thread that owns the buffer and read by `dump`,
// which the harness calls after that thread has ended.
unsafe impl Sync for Buf {}

static BUFS: Mutex<Vec<&'static Buf>> = Mutex::new(Vec::new());
static BASE: OnceLock<Instant> = OnceLock::new();

thread_local! {
    // Neither has a destructor, so both stay usable while the thread's other thread-locals
    // are destroyed, which is when kovan's exit runs.
    static BUF: Cell<*const Buf> = const { Cell::new(core::ptr::null()) };
    static GROUP: Cell<usize> = const { Cell::new(0) };
}

/// Starts the clock. Call once, before any thread is traced.
pub fn init() {
    BASE.get_or_init(Instant::now);
}

/// Names the calling thread in the trace. A thread that is not named is not traced.
pub fn thread(name: &str) {
    init();
    let buf: &'static Buf = Box::leak(Box::new(Buf {
        name: name.to_owned(),
        text: UnsafeCell::new(String::with_capacity(1 << 16)),
    }));
    BUFS.lock().unwrap_or_else(|e| e.into_inner()).push(buf);
    BUF.with(|b| b.set(buf));
}

/// Fills memory of the sizes kovan allocates at its first use with a pattern and frees it,
/// so that the allocator hands the calling thread memory that is not zero.
pub fn dirty() {
    crate::slot::autospec_dirty();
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
    let buf = BUF.with(Cell::get);
    if buf.is_null() {
        return;
    }
    // SAFETY: the buffer is leaked, and this thread alone writes it.
    let text = unsafe { &mut *(*buf).text.get() };
    let _ = writeln!(
        text,
        "{{\"event\":\"{event}\",\"start\":{start},\"end\":{end}{fields}}}"
    );
}

/// How many thread IDs the copy has: `MAX_THREADS` of `slot.rs`, which `instrument.py`
/// lowers for the scenarios of a thread that finds none left.
pub const IDS: usize = crate::slot::MAX_THREADS;

/// Records the start of an operation of the thread's own code, or what that code saw: an
/// event with no width.
pub fn op(event: &str, fields: fmt::Arguments<'_>) {
    let at = now();
    emit(event, at, at, fields);
}

/// Records an event of the thread's reservation slot (`modeled`), or that the thread
/// touched a slot the model leaves out.
pub fn slot(modeled: bool, event: &str, start: u64, end: u64, fields: fmt::Arguments<'_>) {
    if modeled {
        emit(event, start, end, fields);
    } else {
        unmodeled(event);
    }
}

/// Records that the thread took a path the model leaves out (the helping slow path, an
/// escalation, a helper slot). A trace with such an event is not validated.
pub fn unmodeled(what: &str) {
    op("Unmodeled", format_args!(",\"what\":\"{what}\""));
}

/// Sets the slot group the thread writes next, for [`group`].
pub fn set_group(g: usize) {
    GROUP.with(|c| c.set(g));
}

/// Records one step of the write of a slot group of a page.
pub fn group(event: &str, start: u64, end: u64, fields: fmt::Arguments<'_>) {
    emit(
        event,
        start,
        end,
        format_args!(",\"g\":{}{fields}", GROUP.with(Cell::get)),
    );
}

/// What a list word holds: `"inv"` (INVPTR), `"empty"` (0) or `"list"`.
pub fn class(word: u64) -> &'static str {
    match word {
        0 => "empty",
        u64::MAX => "inv",
        _ => "list",
    }
}

/// The set bits of a word, as a JSON array of bit numbers.
pub struct Bits(pub u64);

impl fmt::Display for Bits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[")?;
        let mut first = true;
        for b in (0..64).filter(|b| self.0 & (1 << b) != 0) {
            if !first {
                f.write_str(",")?;
            }
            first = false;
            write!(f, "{b}")?;
        }
        f.write_str("]")
    }
}

/// The number of bytes of `*at` that are not zero.
///
/// # Safety
///
/// `at` is valid for the read of a `T`, and every byte of it has been written.
pub unsafe fn nonzero<T>(at: *const T) -> usize {
    // SAFETY: the caller's contract.
    let bytes = unsafe { core::slice::from_raw_parts(at.cast::<u8>(), core::mem::size_of::<T>()) };
    bytes.iter().filter(|b| **b != 0).count()
}

/// Whether `*a` and `*b` are the same bytes.
///
/// # Safety
///
/// Both are valid for the read of a `T`, and every byte of both has been written.
pub unsafe fn bytes_eq<T>(a: *const T, b: *const T) -> bool {
    let n = core::mem::size_of::<T>();
    // SAFETY: the caller's contract.
    unsafe {
        core::slice::from_raw_parts(a.cast::<u8>(), n)
            == core::slice::from_raw_parts(b.cast::<u8>(), n)
    }
}

/// Writes every thread's events to `<dir>/<thread>.ndjson`, and `<dir>/meta.json` with the
/// number of thread IDs of this copy, `dtor`, the number (among the values of its thread) of
/// the value whose destructor calls kovan, 0 for none, and `ops`, how many operations that
/// destructor starts. Call after the traced threads have ended.
pub fn dump(dir: &str, dtor: usize, ops: usize) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let meta = format!("{{\"ids\":{IDS},\"dtor\":{dtor},\"ops\":{ops}}}\n");
    std::fs::write(format!("{dir}/meta.json"), meta)?;
    for buf in BUFS.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        // SAFETY: the thread that wrote the buffer has ended (the caller's contract).
        let text = unsafe { &*buf.text.get() };
        std::fs::write(format!("{dir}/{}.ndjson", buf.name), text)?;
    }
    Ok(())
}
