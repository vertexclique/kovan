//! What the reproductions share: a stop at which a thread waits until the test lets it go, calls
//! that get a deadline, a key whose comparisons a thread can watch, hashers that put a key where
//! a test wants it, and ways to hand out thread IDs.

#![allow(dead_code)]

use kovan::{RetiredNode, flush, pin, retire};
use std::cell::{Cell, RefCell};
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{Condvar, Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

/// How long a test waits for another thread to reach its place before the test gives up.
pub const DEADLINE: Duration = Duration::from_secs(120);

/// How long a call that has nothing to wait for gets to return.
pub const GRACE: Duration = Duration::from_secs(5);

static SERIAL: Mutex<()> = Mutex::new(());

/// One test of a file at a time: a retired value is freed once every guard that covers it is
/// dropped, and the guards of a test running beside this one are such guards.
pub fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Default)]
struct Seen {
    arrived: bool,
    open: bool,
}

/// A place in user code (a comparison, a clone, a destructor, a closure) where a thread waits
/// until the test lets it go.
pub struct Stop {
    seen: Mutex<Seen>,
    changed: Condvar,
}

impl Stop {
    pub const fn new() -> Self {
        Self {
            seen: Mutex::new(Seen {
                arrived: false,
                open: false,
            }),
            changed: Condvar::new(),
        }
    }

    /// Says that a thread came here, and goes on.
    pub fn arrive(&self) {
        self.seen.lock().unwrap().arrived = true;
        self.changed.notify_all();
    }

    /// Says that a thread came here, and waits until the test opens the stop.
    pub fn wait_here(&self) {
        self.arrive();
        self.until(|seen| seen.open, "nobody opened the stop");
    }

    /// Waits until a thread came here.
    pub fn reached(&self) {
        self.until(|seen| seen.arrived, "no thread came to the stop");
    }

    pub fn open(&self) {
        self.seen.lock().unwrap().open = true;
        self.changed.notify_all();
    }

    fn until(&self, holds: impl Fn(&Seen) -> bool, otherwise: &str) {
        let (seen, waited) = self
            .changed
            .wait_timeout_while(self.seen.lock().unwrap(), DEADLINE, |seen| !holds(seen))
            .unwrap();
        drop(seen);
        assert!(!waited.timed_out(), "{otherwise}: the case was not reached");
    }
}

/// Runs `call` on a thread of its own: its answer, or `None` when it has not returned after
/// `limit` (the thread is then left behind, and ends with the process).
pub fn returns_within<R: Send + 'static>(
    limit: Duration,
    call: impl FnOnce() -> R + Send + 'static,
) -> Option<R> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(call());
    });
    match rx.recv_timeout(limit) {
        Ok(answer) => Some(answer),
        Err(mpsc::RecvTimeoutError::Timeout) => None,
        Err(mpsc::RecvTimeoutError::Disconnected) => panic!("the call panicked"),
    }
}

/// Whether `holds` comes to hold within `limit`.
pub fn holds_within(limit: Duration, holds: impl Fn() -> bool) -> bool {
    let end = Instant::now() + limit;
    while !holds() {
        if Instant::now() > end {
            return false;
        }
        thread::yield_now();
    }
    true
}

type OnEq = Box<dyn FnMut(u64, u64)>;

thread_local! {
    static ON_EQ: RefCell<Option<OnEq>> = const { RefCell::new(None) };
}

/// Has every comparison this thread makes of two [`Key`]s call `hook` first, with the key in the
/// map and the key looked for.
pub fn on_eq(hook: impl FnMut(u64, u64) + 'static) {
    ON_EQ.set(Some(Box::new(hook)));
}

/// A key that hashes as its number and tells the comparing thread's [`on_eq`] hook.
#[derive(Clone, Debug)]
pub struct Key(pub u64);

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        // Taken out while it runs: what it calls may compare keys too.
        if let Some(mut hook) = ON_EQ.take() {
            hook(self.0, other.0);
            ON_EQ.set(Some(hook));
        }
        self.0 == other.0
    }
}

impl Eq for Key {}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.0);
    }
}

/// The hash of a number is its low 32 bits: a key's home is the number modulo the capacity, and
/// two keys [`SAME_HASH`] apart have one hash.
#[derive(Clone, Default)]
pub struct Identity;

pub const SAME_HASH: u64 = 1 << 32;

/// Every key has the same hash.
#[derive(Clone, Default)]
pub struct Constant;

pub struct Number(u64);

impl BuildHasher for Identity {
    type Hasher = Number;

    fn build_hasher(&self) -> Number {
        Number(0)
    }
}

impl Hasher for Number {
    fn write(&mut self, _: &[u8]) {
        unreachable!("the tests hash numbers");
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = n % SAME_HASH;
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

pub struct Nothing;

impl BuildHasher for Constant {
    type Hasher = Nothing;

    fn build_hasher(&self) -> Nothing {
        Nothing
    }
}

impl Hasher for Nothing {
    fn write(&mut self, _: &[u8]) {}

    fn finish(&self) -> u64 {
        0
    }
}

/// The thread IDs kovan can hand out (`MAX_PAGES * SLOTS_PER_PAGE`, `kovan/src/slot.rs`).
pub const MAX_IDS: usize = 65_536;

struct AfterExit(Cell<bool>);

impl Drop for AfterExit {
    fn drop(&mut self) {
        // After kovan's own exit such a section claims an ID for itself, and a guard that is
        // never dropped "keeps the reservation and the ID for the rest of the process"
        // (`kovan::Guard`'s docs).
        if self.0.get() {
            std::mem::forget(pin());
        }
    }
}

thread_local! {
    // Registered before the thread's first use of kovan, so its destructor runs after kovan's.
    static AFTER_EXIT: AfterExit = const { AfterExit(Cell::new(false)) };
}

/// Hands out `n` thread IDs for the rest of the process.
fn keep_ids(n: usize) {
    for _ in 0..n {
        thread::spawn(|| {
            AFTER_EXIT.with(|after| after.0.set(true));
            drop(pin());
        })
        .join()
        .expect("a thread that keeps an ID panicked");
    }
}

/// Threads that hold a thread ID each until [`release`](Self::release).
pub struct Holders(Vec<(mpsc::Sender<()>, thread::JoinHandle<()>)>);

/// Hands out every thread ID: one to the calling thread, `held` to threads that give them back at
/// [`Holders::release`], the others for good.
pub fn hand_out_every_id(held: usize) -> Holders {
    #[repr(C)]
    struct Node(RetiredNode);

    drop(pin());
    let holders = (0..held)
        .map(|_| {
            let (ready_tx, ready_rx) = mpsc::channel();
            let (end_tx, end_rx) = mpsc::channel::<()>();
            let holder = thread::spawn(move || {
                drop(pin());
                ready_tx.send(()).expect("the test is gone");
                let _ = end_rx.recv();
                // The sections that keep an ID for good reserve the epoch they pinned at, for
                // good too: moved on, they hold back nothing born from here on.
                // SAFETY: never shared, a `RetiredNode` first, retired once.
                unsafe { retire(Box::into_raw(Box::new(Node(RetiredNode::new())))) };
                flush();
            });
            ready_rx
                .recv_timeout(DEADLINE)
                .expect("a holder did not pin");
            (end_tx, holder)
        })
        .collect();
    keep_ids(MAX_IDS - held - 1);
    Holders(holders)
}

impl Holders {
    /// Ends the holders: their exits give their IDs back.
    pub fn release(self) {
        for (end, holder) in self.0 {
            let _ = end.send(());
            holder.join().expect("a holder panicked");
        }
    }
}

/// The message of a caught panic.
pub fn message(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}
