//! What the reproductions share: a call with a deadline, a thread's CPU time, a child process,
//! a way to hand out every thread ID, an event that is logged, and what a consumer behind another
//! one waits for.

#![allow(dead_code)]

use kovan_queue::disruptor::{EventHandler, Sequence, Sequencer};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// The thread IDs kovan can hand out (`MAX_PAGES * SLOTS_PER_PAGE`, `kovan/src/slot.rs`).
pub const MAX_IDS: usize = 65_536;

/// How long a test waits for something that takes microseconds, before it says that it does not
/// happen. Nothing in the code under test has a timeout of its own.
pub const LONG: Duration = Duration::from_secs(3);

/// Runs `f` on a thread of its own. `None`: it did not come back within `limit`.
pub fn within<R: Send + 'static>(
    limit: Duration,
    f: impl FnOnce() -> R + Send + 'static,
) -> Option<R> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(limit) {
        Ok(r) => Some(r),
        Err(RecvTimeoutError::Timeout) => None,
        Err(RecvTimeoutError::Disconnected) => panic!("the thread that was waited for panicked"),
    }
}

/// Waits until `done`, at most [`LONG`]. False: it did not happen.
pub fn soon(done: impl Fn() -> bool) -> bool {
    let start = std::time::Instant::now();
    while !done() {
        if start.elapsed() > LONG {
            return false;
        }
        thread::sleep(Duration::from_millis(1));
    }
    true
}

/// Where Linux keeps the calling thread's times.
pub fn this_thread() -> PathBuf {
    PathBuf::from("/proc").join(std::fs::read_link("/proc/thread-self").expect("Linux"))
}

/// The time a thread spent on a processor so far.
pub fn cpu_time(thread: &std::path::Path) -> Duration {
    let stat = std::fs::read_to_string(thread.join("schedstat")).expect("the thread runs");
    let nanos = stat.split(' ').next().expect("three numbers");
    Duration::from_nanos(nanos.parse().expect("a number"))
}

/// The threads of this process.
pub fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").expect("Linux").count()
}

/// Is this process one that [`child`] started?
pub fn is_child() -> bool {
    std::env::var_os("REPRO_CHILD").is_some()
}

/// Runs the test `name` of this file in a process of its own, where [`is_child`] is true.
/// `limits`: shell commands before it, such as a `ulimit`.
pub fn child(name: &str, limits: &str) -> Output {
    let exe = std::env::current_exe().expect("the test's program");
    Command::new("sh")
        .arg("-c")
        .arg(format!(
            "{limits} exec timeout -k 5s 60s \"$0\" --exact {name} --nocapture"
        ))
        .arg(exe)
        .env("REPRO_CHILD", "1")
        .output()
        .expect("the child ran")
}

/// Keeps a thread ID from a thread-local's destructor: such a section "keeps the reservation and
/// the ID for the rest of the process" (`kovan::Guard`'s docs).
struct Keep;

impl Drop for Keep {
    fn drop(&mut self) {
        std::mem::forget(kovan::pin());
    }
}

thread_local! {
    static KEEP: Keep = const { Keep };
}

fn keep_one() {
    thread::spawn(|| {
        // Registered before kovan's own thread-local, so destroyed after it.
        KEEP.with(|_| {});
        drop(kovan::pin());
    })
    .join()
    .expect("an ID was left");
}

/// Hands out `n` thread IDs for the rest of the process.
pub fn keep_ids(n: usize) {
    // The last ones alone: each of these threads needs an ID while it runs.
    let (at_once, last) = (n.saturating_sub(64) / 8, n - n.saturating_sub(64) / 8 * 8);
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| (0..at_once).for_each(|_| keep_one()));
        }
    });
    (0..last).for_each(|_| keep_one());
}

/// The message of a caught panic.
pub fn message(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}

pub fn is_no_id(message: &str) -> bool {
    message.contains("exceeded maximum thread count")
}

/// How far the consumer in front got, as what the consumer behind it waits for.
pub struct Progress(pub Arc<Sequence>);

impl Sequencer for Progress {
    fn next(&self) -> i64 {
        unreachable!("only the ring's sequencer hands out sequences")
    }

    fn publish(&self, _sequence: i64) {}

    fn get_cursor(&self) -> i64 {
        self.0.get()
    }

    fn add_gating_sequences(&self, _sequences: Vec<Arc<Sequence>>) {}

    fn get_highest_published_sequence(&self, _next: i64, available: i64) -> i64 {
        available
    }
}

/// An event of the ring: the number its publisher wrote, 0 for one nobody wrote.
pub struct Event {
    pub v: u64,
}

/// A handler that keeps the numbers it was given.
#[derive(Clone, Default)]
pub struct Log(Arc<Mutex<Vec<u64>>>);

impl Log {
    pub fn seen(&self) -> Vec<u64> {
        self.0.lock().unwrap().clone()
    }
}

impl EventHandler<Event> for Log {
    fn on_event(&self, event: &Event, _sequence: u64, _end_of_batch: bool) {
        self.0.lock().unwrap().push(event.v);
    }
}
