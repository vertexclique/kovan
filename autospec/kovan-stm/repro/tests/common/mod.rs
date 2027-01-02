//! What the reproductions share: a transaction that gives up in place of retrying for good, the
//! schedule that makes a commit's retire run destructors, and a way to hand out every thread
//! ID.

#![allow(dead_code)]

use kovan_stm::{Stm, StmError, TVar, Transaction};
use std::cell::Cell;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

/// How long a transaction is retried before the test calls it stuck. Nothing the tests wait
/// for takes longer than a few milliseconds when it happens at all.
pub const PATIENCE: Duration = Duration::from_secs(2);

/// How long a test waits for another thread before it fails.
pub const DEADLINE: Duration = Duration::from_secs(120);

/// The attempts of a transaction that gave up.
#[derive(Debug, PartialEq, Eq)]
pub struct Stuck(pub u64);

/// `stm.atomically(f)`, except that it gives up once it has been retried for `patience`: a
/// transaction that `atomically` would retry for good ends a test in place of hanging it.
pub fn within<T>(
    patience: Duration,
    stm: &Stm,
    mut f: impl FnMut(&mut Transaction) -> Result<T, StmError>,
) -> Result<T, Stuck> {
    let start = Instant::now();
    let mut attempts = 0;
    stm.try_atomically(|tx| {
        attempts += 1;
        if attempts > 1 && start.elapsed() > patience {
            return Err(StmError::User("retried for too long".into()));
        }
        f(tx)
    })
    .map_err(|_| Stuck(attempts))
}

/// One test of a file at a time: a batch of retired values is freed at once when no section
/// of any thread needs it, and a section of another test running beside this one would.
pub fn serial() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// How many variables [`replace_all`] stores to. kovan submits a batch every 64 retires, so
/// the 64th variable published frees the values of the first 64 with half of the variables
/// still locked.
pub const SLOTS: usize = 128;

/// The commit of [`replace_all`] has released every lock: its commit hook has run.
pub static COMMITTED: AtomicBool = AtomicBool::new(false);

/// On a fresh thread, one transaction that stores `ours(i)` to every variable of `slots` and
/// reads nothing. After it began and before it stores, another thread commits `theirs(i)` to
/// all of them. The values this transaction replaces were then born after the reservation
/// its guard made, no other thread holds a guard, and so no section needs them: the retire
/// that completes a batch of them frees it before it returns, inside the commit.
///
/// The transaction runs once: nothing it touches is changed after its commit began. What
/// `atomically` does (returns or panics) is what the returned thread does.
pub fn replace_all<V: Send + Sync + 'static>(
    stm: &'static Stm,
    slots: &'static [TVar<V>],
    theirs: impl Fn(usize) -> V + Copy + Send + 'static,
    ours: impl Fn(usize) -> V + Send + 'static,
) -> thread::JoinHandle<()> {
    assert_eq!(slots.len(), SLOTS);
    COMMITTED.store(false, Ordering::SeqCst);
    thread::spawn(move || {
        let mut first = true;
        stm.atomically(|tx| {
            tx.on_commit(|| COMMITTED.store(true, Ordering::SeqCst));
            if std::mem::take(&mut first) {
                thread::spawn(move || {
                    // A thread's first retire moves kovan's epoch on, so what the second
                    // transaction allocates is born after the reservation above.
                    let spare = TVar::new(0);
                    stm.atomically(|tx| tx.store(&spare, 1));
                    stm.atomically(|tx| {
                        slots
                            .iter()
                            .enumerate()
                            .try_for_each(|(i, slot)| tx.store(slot, theirs(i)))
                    });
                })
                .join()
                .expect("the thread that stores first panicked");
            }
            slots
                .iter()
                .enumerate()
                .try_for_each(|(i, slot)| tx.store(slot, ours(i)))
        });
    })
}

/// The thread IDs kovan can hand out (`MAX_PAGES * SLOTS_PER_PAGE`, `kovan/src/slot.rs`).
pub const MAX_IDS: usize = 65_536;

/// A thread that holds a thread ID until it is told to end.
pub struct Holder(mpsc::Sender<()>, thread::JoinHandle<()>);

impl Holder {
    pub fn new() -> Self {
        let (ready_tx, ready_rx) = mpsc::channel();
        let (end_tx, end_rx) = mpsc::channel();
        let t = thread::spawn(move || {
            drop(kovan::pin());
            ready_tx.send(()).expect("the test is gone");
            let _ = end_rx.recv();
        });
        ready_rx
            .recv_timeout(DEADLINE)
            .expect("the holder did not pin");
        Self(end_tx, t)
    }

    /// Ends the thread: its exit gives its ID back.
    pub fn release(self) {
        drop(self.0);
        self.1.join().expect("the holder panicked");
    }
}

/// A thread-local whose destructor, when it runs after kovan's own (the thread's exit is
/// over), pins and forgets the guard: such a section "keeps the reservation and the ID for
/// the rest of the process" (`kovan::Guard`'s documentation). Destructors of thread-locals run
/// in the reverse order of their registration: `KEEPER` is registered before kovan's first use
/// and `PROBE` after it, so `PROBE`'s having run says that kovan's exit is over.
struct Keeper;

impl Drop for Keeper {
    fn drop(&mut self) {
        assert!(PROBED.with(Cell::get), "kovan's exit has not run yet");
        std::mem::forget(kovan::pin());
    }
}

struct Probe;

impl Drop for Probe {
    fn drop(&mut self) {
        PROBED.with(|p| p.set(true));
    }
}

thread_local! {
    static KEEPER: Keeper = const { Keeper };
    static PROBE: Probe = const { Probe };
    static PROBED: Cell<bool> = const { Cell::new(false) };
}

/// Hands out every thread ID, before anything else in the process has used kovan: one to a
/// thread that gives it back when it is told to, the others for good.
pub fn hand_out_every_id() -> Holder {
    let holder = Holder::new();
    for _ in 1..MAX_IDS {
        thread::spawn(|| {
            KEEPER.with(|_| {});
            drop(kovan::pin());
            PROBE.with(|_| {});
        })
        .join()
        .expect("a thread that keeps an ID panicked");
    }
    holder
}
