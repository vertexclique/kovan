//! Trace events for the TLA+ trace validation under `autospec/kovan-stm/`.
//!
//! This module is not part of kovan-stm. `autospec/kovan-stm/harness/instrument.py` adds it,
//! and the calls to it, to a private copy of the crate; see
//! `autospec/kovan-stm/spec/instrumentation-spec.md`.
//!
//! Each thread writes to a buffer of its own and numbers its own nodes, so that tracing adds
//! no shared write between two operations of the code under test. An event carries the
//! interval in which its one operation ran (`start`, `end`, nanoseconds on one monotonic
//! clock read by every thread) and what the operation itself observed.

use std::cell::{Cell, UnsafeCell};
use std::fmt::{self, Write as _};
use std::sync::atomic::{Ordering, fence};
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
static RUN: OnceLock<(Instant, u64)> = OnceLock::new();

thread_local! {
    // None has a destructor, so all stay usable while the thread's other thread-locals are
    // destroyed.
    static BUF: Cell<*const Buf> = const { Cell::new(core::ptr::null()) };
    static RNG: Cell<u64> = const { Cell::new(0) };
    static NODES: Cell<u64> = const { Cell::new(0) };
}

/// Starts the clock and sets the run's seed. Call once, before any thread is traced.
pub fn init(seed: u64) {
    RUN.get_or_init(|| (Instant::now(), seed));
}

/// Names the calling thread in the trace. A thread that is not named is not traced.
pub fn thread(name: &str) {
    let seed = RUN.get().expect("init comes first").1;
    let buf: &'static Buf = Box::leak(Box::new(Buf {
        name: name.to_owned(),
        text: UnsafeCell::new(String::with_capacity(1 << 20)),
    }));
    let mut bufs = BUFS.lock().unwrap_or_else(|e| e.into_inner());
    bufs.push(buf);
    // Nodes of different threads never have one number: `preprocess.py` renames them.
    NODES.with(|n| n.set((bufs.len() as u64) << 32));
    RNG.with(|r| {
        r.set((seed + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ ((bufs.len() as u64) << 17) | 1)
    });
    BUF.with(|b| b.set(buf));
}

/// Ends the recording of the calling thread: the trace holds what it did up to here.
pub fn stop() {
    BUF.with(|b| b.set(core::ptr::null()));
}

/// The next random number of the calling thread, from the run's seed; 0 when the thread is
/// not traced.
pub fn random() -> u64 {
    let mut r = RNG.with(Cell::get);
    r ^= r << 13;
    r ^= r >> 7;
    r ^= r << 17;
    RNG.with(|c| c.set(r));
    r
}

/// One time in four, a spin of up to a few microseconds. Called before an operation, never
/// inside one, so that a run of a few dozen transactions meets interleavings in which a
/// thread is held up between two operations.
#[inline]
pub fn pause() {
    let r = random();
    if r % 4 == 1 {
        for _ in 0..(r >> 8) % 64 {
            core::hint::spin_loop();
        }
    }
}

/// Nanoseconds since [`init`]. What the thread did before is visible to every thread by the
/// time the clock is read (a plain store does not wait in the store buffer), and nothing the
/// thread does afterwards is done yet.
#[inline]
pub fn now() -> u64 {
    fence(Ordering::SeqCst);
    #[cfg(target_arch = "x86_64")]
    // SAFETY: SSE2 is part of x86-64.
    unsafe {
        core::arch::x86_64::_mm_lfence()
    };
    let at = RUN
        .get()
        .map_or(0, |(base, _)| base.elapsed().as_nanos() as u64);
    #[cfg(target_arch = "x86_64")]
    // SAFETY: SSE2 is part of x86-64.
    unsafe {
        core::arch::x86_64::_mm_lfence()
    };
    fence(Ordering::SeqCst);
    at
}

/// A number for the node a commit is about to publish. 0 is the node a variable is created
/// with.
pub fn node() -> u64 {
    NODES.with(|n| {
        n.set(n.get() + 1);
        n.get()
    })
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

/// Records something that is not one operation on shared memory: an event with no width.
pub fn op(event: &str, fields: fmt::Arguments<'_>) {
    let at = now();
    emit(event, at, at, fields);
}

/// A lock word as two JSON fields: the lock bit and the version.
pub struct Word(pub u64);

impl fmt::Display for Word {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"locked\":{},\"ver\":{}", self.0 & 1 == 1, self.0 & !1)
    }
}

/// Addresses as a JSON array.
pub fn list(addresses: impl Iterator<Item = usize>) -> String {
    let each: Vec<String> = addresses.map(|a| a.to_string()).collect();
    format!("[{}]", each.join(","))
}

/// Writes every thread's events to `<dir>/<thread>.ndjson`. Call after the traced threads
/// have ended.
pub fn dump(dir: &str) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for buf in BUFS.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        // SAFETY: the thread that wrote the buffer has ended (the caller's contract).
        let text = unsafe { &*buf.text.get() };
        std::fs::write(format!("{dir}/{}.ndjson", buf.name), text)?;
    }
    Ok(())
}
