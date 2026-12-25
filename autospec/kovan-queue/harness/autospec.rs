//! Trace events for the TLA+ trace validation under `autospec/kovan-queue/`.
//!
//! This module is not part of kovan-queue. `autospec/kovan-queue/harness/instrument.py` adds it,
//! and the calls to it, to a private copy of the crate; see
//! `autospec/kovan-queue/spec/instrumentation-spec.md`.
//!
//! Each thread writes to a buffer of its own, so that tracing adds no shared write between
//! two operations of the code under test. An event carries the interval in which its one
//! operation ran (`start`, `end`, nanoseconds on one monotonic clock read by every thread)
//! and what the operation itself observed.

use std::cell::{Cell, UnsafeCell};
use std::fmt::{self, Write as _};
use std::sync::atomic::{
    AtomicU32, AtomicU64,
    Ordering::{Relaxed, SeqCst},
    fence,
};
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
static SEED: AtomicU64 = AtomicU64::new(0);
static SEGMENTS: AtomicU32 = AtomicU32::new(0);

/// Its drop is the end of a traced thread.
struct End;

impl Drop for End {
    fn drop(&mut self) {
        settle();
    }
}

thread_local! {
    static END: End = const { End };
    // None of these has a destructor, so all stay usable while the thread's other thread-locals
    // are destroyed, which is when kovan may free a segment.
    static BUF: Cell<*const Buf> = const { Cell::new(core::ptr::null()) };
    static INDEX: Cell<usize> = const { Cell::new(0) };
    static RANDOM: Cell<u64> = const { Cell::new(0) };
    static STALL: Cell<&'static str> = const { Cell::new("") };
}

/// Starts the clock. Call once, before any thread is traced. `seed` picks the pauses that
/// [`start`] makes.
pub fn init(seed: u64) {
    BASE.get_or_init(Instant::now);
    SEED.store(seed, Relaxed);
}

/// Makes the calling thread's stores visible to every thread, and records when. A thread does
/// this at its end, where a join shows them all: `preprocess.py` ends their intervals here.
fn settle() {
    fence(SeqCst);
    op("Settled", format_args!(""));
}

/// Names the calling thread in the trace, from here on. A thread that is not named is not
/// traced.
pub fn thread(name: &str) {
    settle();
    END.with(|_| {});
    let buf: &'static Buf = Box::leak(Box::new(Buf {
        name: name.to_owned(),
        text: UnsafeCell::new(String::with_capacity(1 << 18)),
    }));
    BUFS.lock().unwrap_or_else(|e| e.into_inner()).push(buf);
    BUF.with(|b| b.set(buf));
    let mut x = SEED.load(Relaxed) | 1;
    for b in name.bytes() {
        x = (x ^ u64::from(b)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    RANDOM.with(|r| r.set(x | 1));
}

/// Nanoseconds since [`init`].
#[inline]
pub fn now() -> u64 {
    BASE.get()
        .map_or(0, |base| base.elapsed().as_nanos() as u64)
}

/// Makes the calling thread wait before each operation recorded as `event`, long enough for
/// the other threads to go past it: for the paths that a run seldom takes by itself.
pub fn stall_at(event: &'static str) {
    STALL.with(|s| s.set(event));
}

/// The clock right before the operation recorded as `event`. Now and then it pauses first,
/// so that the threads of two runs meet in different places.
#[inline]
pub fn start(event: &str) -> u64 {
    if STALL.with(Cell::get) == event {
        std::thread::sleep(std::time::Duration::from_micros(150));
    }
    let mut x = RANDOM.with(Cell::get);
    if x != 0 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        RANDOM.with(|r| r.set(x));
        match x % 64 {
            // Long enough for the other threads to get far ahead of this one.
            0 => std::thread::sleep(std::time::Duration::from_micros((x >> 8) % 40)),
            1 => std::thread::yield_now(),
            2..=8 => (0..(x >> 8) % 600).for_each(|_| std::hint::spin_loop()),
            _ => {}
        }
    }
    now()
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

/// Records the start or the answer of a call: an event with no width.
pub fn op(event: &str, fields: fmt::Arguments<'_>) {
    let at = now();
    emit(event, at, at, fields);
}

/// Records that the thread took a path the model leaves out. A trace with such an event is
/// not validated.
pub fn unmodeled(what: &str) {
    op("Unmodeled", format_args!(",\"what\":\"{what}\""));
}

/// The number of the barrier or consumer the thread works on, for the hooks further in.
pub fn set_index(k: usize) {
    INDEX.with(|c| c.set(k));
}

pub fn index() -> usize {
    INDEX.with(Cell::get)
}

/// The number of a new segment, from 1. The copy never gives a segment's memory back, so a
/// segment keeps its number and a pointer to it can always be asked for it.
pub fn new_segment() -> u32 {
    SEGMENTS.fetch_add(1, Relaxed) + 1
}

/// How many segments were allocated.
pub fn segments() -> u32 {
    SEGMENTS.load(Relaxed)
}

/// The first eight bytes of a value: the number a scenario gave it.
///
/// # Safety
///
/// `at` is valid for the read of a `T` that starts with a `u64`.
pub unsafe fn number<T>(at: *const T) -> u64 {
    const { assert!(core::mem::size_of::<T>() >= 8) };
    // SAFETY: the caller's contract.
    unsafe { at.cast::<u64>().read_unaligned() }
}

/// A claim word of the segment queue as two fields. The id is counted modulo `2^16`, which
/// the validation can hold in its integers; a run has far fewer segments.
pub struct Word(pub u64);

impl fmt::Display for Word {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "\"id\":{},\"i\":{}",
            (self.0 >> 20) & 0xffff,
            self.0 & 0xf_ffff
        )
    }
}

/// Writes every thread's events to `<dir>/<thread>.ndjson` and what the scenario says about
/// itself to `<dir>/config.json`. Call after the traced threads have ended.
pub fn dump(dir: &str, config: &str) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    std::fs::write(format!("{dir}/config.json"), config)?;
    for buf in BUFS.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        // SAFETY: the thread that wrote the buffer has ended (the caller's contract).
        let text = unsafe { &*buf.text.get() };
        std::fs::write(format!("{dir}/{}.ndjson", buf.name), text)?;
    }
    Ok(())
}
