//! Trace events for the TLA+ trace validation under `autospec/kovan-channel/`.
//!
//! This module is not part of kovan-channel. `autospec/kovan-channel/harness/instrument.py`
//! adds it, and the calls to it, to a private copy of the crate; see
//! `autospec/kovan-channel/spec/instrumentation-spec.md`.
//!
//! Each thread writes to a buffer of its own, so that tracing adds no shared write between
//! two operations of the code under test. An event carries the interval in which its one
//! operation ran (`start`, `end`, nanoseconds on one monotonic clock read by every thread)
//! and what the operation itself observed.

use std::cell::{Cell, RefCell, UnsafeCell};
use std::fmt::{self, Write as _};
use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::atomic::{AtomicBool, Ordering};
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
    static BUF: Cell<Option<&'static Buf>> = const { Cell::new(None) };
    /// The number of signals the thread made.
    static SIGNALS: Cell<u64> = const { Cell::new(0) };
    /// The value the thread sends next.
    static VALUE: Cell<i64> = const { Cell::new(0) };
    /// The channel the thread makes next, and whether it is a bounded channel's inner one.
    static CHANNEL: Cell<Chan> = const { Cell::new(Chan { c: 0, inner: false }) };
    static QUIET: Cell<bool> = const { Cell::new(false) };
    /// The task whose waker the thread woke last, and that waker's number among its wakers.
    static WOKE: RefCell<(String, i64)> = const { RefCell::new((String::new(), 0)) };
    /// The state of the generator `pause` draws from; 0: no pauses.
    static DRAW: Cell<u64> = const { Cell::new(0) };
    /// The gates the thread will stop at: after which operation, and how many of them first.
    static STOPS: RefCell<Vec<(&'static Gate, &'static str, usize)>> =
        const { RefCell::new(Vec::new()) };
}

/// Nanoseconds since the first call.
#[inline]
pub fn now() -> u64 {
    BASE.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

/// Names the calling thread in the trace. A thread that is not named is not traced.
pub fn thread(name: &str) {
    now();
    let buf: &'static Buf = Box::leak(Box::new(Buf {
        name: name.to_owned(),
        text: UnsafeCell::new(String::with_capacity(1 << 16)),
    }));
    BUFS.lock().unwrap_or_else(|e| e.into_inner()).push(buf);
    BUF.set(Some(buf));
}

/// From now on the calling thread stops for up to 20 microseconds after one operation in
/// eight, so that the threads of a scenario meet in more ways.
pub fn pauses() {
    DRAW.set(RandomState::new().build_hasher().finish() | 1);
}

fn pause() {
    let mut x = DRAW.get();
    if x == 0 {
        return;
    }
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    DRAW.set(x);
    if x.is_multiple_of(8) {
        let until = now() + (x >> 32) % 20_000;
        while now() < until {
            std::hint::spin_loop();
        }
    }
}

/// Records one event of the calling thread: its name, its interval, and `fields`, which is
/// empty or starts with a comma.
fn emit(event: &str, start: u64, end: u64, fields: &str) {
    if let Some(buf) = BUF.get() {
        // SAFETY: the buffer is leaked, and this thread alone writes it.
        let text = unsafe { &mut *buf.text.get() };
        let _ = writeln!(
            text,
            "{{\"event\":\"{event}\",\"start\":{start},\"end\":{end}{fields}}}"
        );
    }
}

/// Runs `f`, one operation of the code under test, and records it as `event` with the fields
/// that `show` makes of its result, unless `on` is false; then waits at a gate set here.
pub fn step<R>(
    on: bool,
    event: &'static str,
    f: impl FnOnce() -> R,
    show: impl FnOnce(&R) -> String,
) -> R {
    let start = now();
    let result = f();
    let end = now();
    if on && !QUIET.get() {
        emit(event, start, end, &show(&result));
        pass(event);
        pause();
    }
    result
}

/// Records the start or the end of an operation of a scenario: an event with no width.
pub fn op(event: &'static str, fields: String) {
    let at = now();
    emit(event, at, at, &fields);
}

/// Runs `f` without recording what it does.
pub fn quietly<R>(f: impl FnOnce() -> R) -> R {
    QUIET.set(true);
    let result = f();
    QUIET.set(false);
    result
}

/// Said by a scenario's waker when it is woken: whose it is, and which of its wakers.
pub fn woke(task: &str, w: i64) {
    WOKE.replace((task.to_owned(), w));
}

/// The fields of a wake: the waker that said it was woken.
pub fn woken() -> String {
    let (task, w) = WOKE.take();
    format!(",\"p\":\"{task}\",\"w\":{w}")
}

/// A place where a thread stops, right after an operation it chose, until another lets it go
/// on. Gates order the threads of a scenario; what the threads do stays their own.
#[derive(Default)]
struct Gate {
    reached: AtomicBool,
    open: AtomicBool,
}

/// The gates by name: a process runs one scenario.
static NAMED: Mutex<Vec<(&'static str, &'static Gate)>> = Mutex::new(Vec::new());

fn gate(name: &'static str) -> &'static Gate {
    let mut named = NAMED.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, gate)) = named.iter().find(|(n, _)| *n == name) {
        return gate;
    }
    let gate: &'static Gate = Box::leak(Box::default());
    named.push((name, gate));
    gate
}

/// The calling thread stops at the gate after its next operation recorded as `event`, `skip`
/// of them passed over first. It meets its gates in the order it sets them.
pub fn stop(name: &'static str, event: &'static str, skip: usize) {
    STOPS.with_borrow_mut(|s| s.push((gate(name), event, skip)));
}

/// Waits until a thread stands at the gate.
pub fn reached(name: &'static str) {
    spin(&gate(name).reached);
}

/// Lets the thread at the gate go on, or the one that will come to it.
pub fn open(name: &'static str) {
    gate(name).open.store(true, Ordering::Release);
}

/// Waits until the gate is open.
pub fn opened(name: &'static str) {
    spin(&gate(name).open);
}

/// Waits until a thread stands at the gate and lets it go on.
pub fn through(name: &'static str) {
    reached(name);
    open(name);
}

fn pass(event: &str) {
    let gate = STOPS.with_borrow_mut(|stops| match stops.first_mut() {
        Some((_, e, skip)) if *e == event && *skip > 0 => {
            *skip -= 1;
            None
        }
        Some((_, e, _)) if *e == event => Some(stops.remove(0).0),
        _ => None,
    });
    if let Some(gate) = gate {
        gate.reached.store(true, Ordering::Release);
        spin(&gate.open);
    }
}

/// Waits until `flag` is set.
pub fn spin(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
}

/// A channel as a trace names it: its number, from 1; and whether this is the unbounded
/// channel inside a bounded one, whose handles and wait list the model leaves out.
#[derive(Clone, Copy)]
pub struct Chan {
    pub c: usize,
    pub inner: bool,
}

impl Chan {
    /// The channel under construction.
    pub fn here() -> Self {
        CHANNEL.get()
    }
}

/// Numbers the channel that the calling thread makes next.
pub fn channel(c: usize) {
    CHANNEL.set(Chan { c, inner: false });
}

/// Runs `make`, which makes a bounded channel's inner one.
pub fn inner<R>(make: impl FnOnce() -> R) -> R {
    let here = CHANNEL.get();
    CHANNEL.set(Chan {
        inner: true,
        ..here
    });
    let result = make();
    CHANNEL.set(here);
    result
}

/// A wait list as a trace names it: its channel, and "R" (receivers), "S" (senders) or "A"
/// (the sends of a rendezvous that wait to be taken).
#[derive(Clone, Copy)]
pub struct List {
    pub on: bool,
    c: usize,
    side: &'static str,
}

impl List {
    pub const NONE: Self = Self {
        on: false,
        c: 0,
        side: "",
    };

    pub fn here(side: &'static str) -> Self {
        let Chan { c, inner } = Chan::here();
        Self {
            on: !inner,
            c,
            side,
        }
    }
}

impl fmt::Display for List {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{},\"{}\"]", self.c, self.side)
    }
}

/// A signal as a trace names it: the thread that made it, and its number among those that
/// thread made, from 1.
#[derive(Clone, Copy, Default)]
pub struct Sig {
    owner: &'static str,
    n: u64,
}

impl Sig {
    pub fn fresh() -> Self {
        let n = SIGNALS.get() + 1;
        SIGNALS.set(n);
        Self {
            owner: BUF.get().map_or("", |b| &b.name),
            n,
        }
    }
}

impl fmt::Display for Sig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[\"{}\",{}]", self.owner, self.n)
    }
}

/// The value the calling thread sends next: the name of the node that will carry it.
pub fn send_next(v: i64) {
    VALUE.set(v);
}

/// The name of a new node: the value it carries, or 0 for a queue's first sentinel.
pub fn node(carries: bool) -> i64 {
    if carries { VALUE.get() } else { 0 }
}

/// The clock of the scenario: its start, first due time and period.
static CLOCK: OnceLock<(Instant, u64, Option<u64>)> = OnceLock::new();

/// Called as an `after` or a `tick` is made: the times of the trace count from its start.
pub fn clock(start: Instant, first: u64, period: Option<u64>) {
    let _ = CLOCK.set((start, first, period));
}

/// Nanoseconds from the clock's start to `at`.
pub fn since(at: Instant) -> i64 {
    let start = CLOCK.get().expect("no clock").0;
    ns(at.saturating_duration_since(start).as_nanos() as u64)
}

/// A due time as a trace shows it: the clock's NEVER and DONE, which are the two largest of
/// 64 bits, become the two largest of the 31 that TLC counts with.
pub fn ns(t: u64) -> i64 {
    const TOP: i64 = i32::MAX as i64;
    let left = u64::MAX - t;
    if left < 2 {
        return TOP - left as i64;
    }
    assert!((t as i64) < TOP - 1, "a time past the trace's range");
    t as i64
}

/// The clock as `header` gives it: its first due time and its period (0: none).
pub fn clock_header() -> String {
    let (_, first, period) = CLOCK.get().expect("no clock");
    let period = period.map_or(0, ns);
    format!(
        "{{\"clock\":{{\"first\":{},\"period\":{period}}}}}\n",
        ns(*first)
    )
}

/// Writes every thread's events to `<dir>/<thread>.ndjson`, and `header` (the channels) to
/// `<dir>/header.json`. Call after the traced threads have ended.
pub fn dump(dir: &str, header: &str) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    std::fs::write(format!("{dir}/header.json"), header)?;
    for buf in BUFS.lock().unwrap_or_else(|e| e.into_inner()).iter() {
        // SAFETY: the thread that wrote the buffer has ended (the caller's contract).
        let text = unsafe { &*buf.text.get() };
        std::fs::write(format!("{dir}/{}.ndjson", buf.name), text)?;
    }
    Ok(())
}
