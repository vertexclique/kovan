//! Trace events for the TLA+ trace validation under `autospec/kovan-map/`.
//!
//! This module is not part of kovan-map. `autospec/kovan-map/harness/instrument.py` adds it,
//! and the calls to it, to a private copy of the crate; see
//! `autospec/kovan-map/spec/instrumentation-spec.md`.
//!
//! Each thread writes to a buffer of its own, so that tracing adds no shared write between two
//! operations of the code under test. An event carries the interval in which its one operation
//! ran (`start`, `end`, nanoseconds on one monotonic clock read by every thread) and what the
//! operation itself observed.

extern crate std;

use core::cell::{Cell, UnsafeCell};
use core::fmt::{self, Write as _};
use core::sync::atomic::{Ordering, fence};
use std::borrow::ToOwned;
use std::boxed::Box;
use std::string::String;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;
use std::vec::Vec;

struct Buf {
    name: String,
    text: UnsafeCell<String>,
}

// SAFETY: `text` is written by the one thread that owns the buffer and read by `dump`,
// which the harness calls after that thread has ended (or from that thread).
unsafe impl Sync for Buf {}

static BUFS: Mutex<Vec<&'static Buf>> = Mutex::new(Vec::new());
static BASE: OnceLock<Instant> = OnceLock::new();

/// An event's name, how many of it are still to come, and what to run then.
type Stop = (&'static str, u32, Box<dyn FnOnce()>);

std::thread_local! {
    static BUF: Cell<*const Buf> = const { Cell::new(core::ptr::null()) };
    static STOP: Cell<Option<Stop>> = const { Cell::new(None) };
}

/// Names the calling thread in the trace. A thread that is not named is not traced.
pub fn thread(name: &str) {
    BASE.get_or_init(Instant::now);
    let buf: &'static Buf = Box::leak(Box::new(Buf {
        name: name.to_owned(),
        text: UnsafeCell::new(String::with_capacity(1 << 18)),
    }));
    BUFS.lock().unwrap_or_else(|e| e.into_inner()).push(buf);
    BUF.with(|b| b.set(buf));
}

/// Runs `then` on this thread right after its `n`th event `event` from now on: a scenario's way to
/// hold a thread between two steps of the code under test. One at a time; `then` may set the next.
pub fn after(event: &'static str, n: u32, then: impl FnOnce() + 'static) {
    STOP.set(Some((event, n, Box::new(then))));
}

/// Nanoseconds since the first [`thread`]. Fenced on both sides, so that the operation between
/// two readings takes its effect between them: a store before the reading has left the store
/// buffer, and no load after it ran ahead of it.
#[inline]
pub fn now() -> u64 {
    fence(Ordering::SeqCst);
    lfence();
    let at = BASE
        .get()
        .map_or(0, |base| base.elapsed().as_nanos() as u64);
    lfence();
    at
}

#[inline(always)]
fn lfence() {
    // SAFETY: `sse2` is part of the x86_64 baseline.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        core::arch::x86_64::_mm_lfence();
    }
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
    match STOP.take() {
        Some((name, 1, then)) if name == event => then(),
        Some((name, n, then)) => STOP.set(Some((name, n - u32::from(name == event), then))),
        None => {}
    }
}

/// Records a step of the thread's own code: an event with no width.
pub fn op(event: &str, fields: fmt::Arguments<'_>) {
    let at = now();
    emit(event, at, at, fields);
}

/// Records that the thread took a path the model leaves out. A trace with such an event is not
/// validated.
pub fn unmodeled(what: &str) {
    op("Unmodeled", format_args!(",\"what\":\"{what}\""));
}

/// Records that a planted defect acted. `preprocess.py` counts these and leaves them out of the
/// trace, so that the trace is refused for what the code did and not for the mark.
pub fn planted() {
    op("Planted", format_args!(""));
}

/// The number a key or a value of the scenarios is: their types are eight bytes, a `u64` first.
pub fn num<T>(of: &T) -> u64 {
    assert!(
        core::mem::size_of::<T>() == 8,
        "the scenarios' keys and values are u64"
    );
    // SAFETY: eight bytes long, and the scenarios' types are a `u64` or a wrapper of one.
    unsafe { core::ptr::from_ref(of).cast::<u64>().read_unaligned() }
}

/// A hopscotch home's control word as fields: the hop bits set, the guard bit, the move stamp.
pub struct Ctl(pub u64);

impl fmt::Display for Ctl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"hop\":[")?;
        let mut comma = "";
        for bit in (0..32).filter(|bit| self.0 & (1 << bit) != 0) {
            write!(f, "{comma}{bit}")?;
            comma = ",";
        }
        write!(
            f,
            "],\"g\":{},\"s\":{}",
            self.0 & (1 << 32) != 0,
            self.0 >> 33
        )
    }
}

/// Writes every thread's events to `<dir>/<thread>.ndjson`. Call after the traced threads
/// have ended.
pub fn dump(dir: &str) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for buf in BUFS.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        // SAFETY: the thread that wrote the buffer has ended, or is this one (the caller's
        // contract).
        let text = unsafe { &*buf.text.get() };
        std::fs::write(std::format!("{dir}/{}.ndjson", buf.name), text)?;
    }
    Ok(())
}
