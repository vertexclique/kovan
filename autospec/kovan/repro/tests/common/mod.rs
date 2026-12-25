//! What the reproductions share: a value whose drop is seen from outside, a thread that
//! replaces and retires it, code that runs after a thread's exit, and ways to hand out IDs.

#![allow(dead_code)]

use kovan::{Atomic, Guard, RetiredNode, Shared, flush, pin, retire};
use std::cell::{Cell, RefCell};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::Duration;

/// The thread IDs kovan can hand out (`MAX_PAGES * SLOTS_PER_PAGE`, `kovan/src/slot.rs`).
pub const MAX_IDS: usize = 65_536;

/// How long a test waits for another thread before it fails.
pub const DEADLINE: Duration = Duration::from_secs(120);

static SERIAL: Mutex<()> = Mutex::new(());

/// One test of a file at a time: a value is freed when every reservation that covers it has
/// ended, and a section of another test running beside this one is such a reservation.
pub fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// A value kovan reclaims, whose drop sets a flag kept outside its memory.
#[repr(C)]
pub struct Node {
    retired: RetiredNode,
    freed: Arc<AtomicBool>,
}

impl Node {
    pub fn boxed(freed: &Arc<AtomicBool>) -> *mut Self {
        Box::into_raw(Box::new(Self {
            retired: RetiredNode::new(),
            freed: freed.clone(),
        }))
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.freed.store(true, Ordering::SeqCst);
    }
}

/// A shared pointer to one value, and the flag that value's drop sets.
pub fn cell() -> (Arc<Atomic<Node>>, Arc<AtomicBool>) {
    let freed = Arc::new(AtomicBool::new(false));
    (Arc::new(Atomic::new(Node::boxed(&freed))), freed)
}

/// On a thread of its own: replaces the value `atomic` points to, retires the one it replaced
/// and flushes. When this returns, the replaced value is freed unless a reservation holds it.
pub fn replace_retire_flush(atomic: &Arc<Atomic<Node>>) {
    let atomic = atomic.clone();
    thread::spawn(move || {
        let fresh = Node::boxed(&Arc::new(AtomicBool::new(false)));
        let guard = pin();
        // SAFETY: `fresh` is a live box of a `Node`.
        let old = atomic.swap(unsafe { Shared::from_raw(fresh) }, Ordering::SeqCst, &guard);
        // SAFETY: the value is unlinked by the swap, has a `RetiredNode` first, is retired once.
        unsafe { retire(old.as_raw()) };
        drop(guard);
        flush();
    })
    .join()
    .expect("the thread that retires panicked");
}

type Body = Box<dyn FnOnce(Option<Guard>, bool)>;

struct Keeper {
    kept: Option<Guard>,
    body: Option<Body>,
}

impl Drop for Keeper {
    fn drop(&mut self) {
        if let Some(body) = self.body.take() {
            body(self.kept.take(), PROBED.with(Cell::get));
        }
    }
}

struct Probe;

impl Drop for Probe {
    fn drop(&mut self) {
        PROBED.with(|p| p.set(true));
    }
}

thread_local! {
    static KEEP: RefCell<Option<Keeper>> = const { RefCell::new(None) };
    static PROBE: Probe = const { Probe };
    static PROBED: Cell<bool> = const { Cell::new(false) };
}

/// On a fresh thread: runs `before` (the thread's first use of kovan), keeps the guard it
/// returns in a thread-local, and runs `body` with that guard in that thread-local's
/// destructor, which runs after kovan's own (the thread's exit is over). Thread-local
/// destructors run in the reverse order of their registration: the keeper is registered
/// before kovan's first use and a probe after it, and the probe's destructor having run tells
/// `body` the order held. Returns what `body` returns.
pub fn after_exit<R: Send + 'static>(
    before: impl FnOnce() -> Option<Guard> + Send + 'static,
    body: impl FnOnce(Option<Guard>) -> R + Send + 'static,
) -> R {
    let (tx, rx) = mpsc::channel::<Option<R>>();
    thread::spawn(move || {
        KEEP.with(|keep| {
            *keep.borrow_mut() = Some(Keeper {
                kept: None,
                body: Some(Box::new(move |kept, probed| {
                    let _ = tx.send(probed.then(|| body(kept)));
                })),
            });
        });
        let kept = before();
        KEEP.with(|keep| keep.borrow_mut().as_mut().expect("the keeper is set").kept = kept);
        PROBE.with(|_| {});
    })
    .join()
    .expect("the thread whose destructor runs after its exit panicked");
    rx.recv_timeout(DEADLINE)
        .expect("the destructor that runs after the thread's exit reported nothing")
        .expect("thread-local destructors ran out of registration order: the case was not reached")
}

/// Hands out `n` thread IDs for the rest of the process, one after the other. Each comes from
/// a thread whose destructor, after its exit, pins and forgets the guard: such a section
/// "keeps the reservation and the ID for the rest of the process" (`kovan::Guard`'s docs).
pub fn keep_ids(n: usize) {
    for _ in 0..n {
        after_exit(
            || {
                drop(pin());
                None
            },
            |_| std::mem::forget(pin()),
        );
    }
}

/// What a holder is told to do.
enum Tell {
    /// Retire a value and flush: the global epoch moves on.
    Advance(mpsc::Sender<()>),
    /// End: the exit releases the ID.
    Exit,
}

/// Threads that each hold a thread ID (they pinned once) until [`release`](Self::release).
pub struct Holders(Vec<(mpsc::Sender<Tell>, thread::JoinHandle<()>)>);

impl Holders {
    pub fn hold(n: usize) -> Self {
        let mut holders = Vec::new();
        for _ in 0..n {
            let (ready_tx, ready_rx) = mpsc::channel::<()>();
            let (tell_tx, tell_rx) = mpsc::channel::<Tell>();
            let t = thread::spawn(move || {
                drop(pin());
                ready_tx.send(()).expect("the test is gone");
                while let Ok(Tell::Advance(done)) = tell_rx.recv() {
                    let value = Node::boxed(&Arc::new(AtomicBool::new(false)));
                    // SAFETY: never shared, a `RetiredNode` first, retired once.
                    unsafe { retire(value) };
                    flush();
                    let _ = done.send(());
                }
            });
            ready_rx
                .recv_timeout(DEADLINE)
                .expect("a holder did not pin");
            holders.push((tell_tx, t));
        }
        Self(holders)
    }

    /// Moves the global epoch on, from a thread that holds an ID: a thread's first retire
    /// advances it, and so does a flush that places a batch (`kovan/src/lib.rs`).
    pub fn advance_epoch(&self) {
        let (done_tx, done_rx) = mpsc::channel::<()>();
        self.0[0]
            .0
            .send(Tell::Advance(done_tx))
            .expect("the holder is gone");
        done_rx
            .recv_timeout(DEADLINE)
            .expect("the holder did not advance the epoch");
    }

    /// Ends the holders: their exits release their IDs.
    pub fn release(self) {
        for (tell, t) in self.0 {
            let _ = tell.send(Tell::Exit);
            t.join().expect("a holder panicked");
        }
    }
}

/// Hands out every thread ID: `held` of them (one at least) to threads that give them back at
/// [`Holders::release`], the others for good. The sections that keep those IDs for good
/// reserve the epoch they pinned at, for good too, so the epoch is moved on before this
/// returns: a value made from here on is born after every one of those reservations, and
/// none of them holds it back.
pub fn hand_out_every_id(held: usize) -> Holders {
    let holders = Holders::hold(held);
    keep_ids(MAX_IDS - held);
    holders.advance_epoch();
    holders
}

const CHILD: &str = "KOVAN_AUTOSPEC_CHILD";

/// Whether this process is the one [`in_a_process_of_its_own`] started.
pub fn is_child() -> bool {
    std::env::var_os(CHILD).is_some()
}

/// Runs the ignored test `name` of this file in a process of its own, which a panic inside a
/// thread-local destructor may end, and fails with what it printed when it does not succeed.
pub fn in_a_process_of_its_own(name: &str) {
    let out = Command::new(std::env::current_exe().expect("the test's own path"))
        .args(["--exact", name, "--ignored", "--nocapture"])
        .env(CHILD, "1")
        .output()
        .expect("the child process did not start");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let tail: Vec<&str> = stderr.lines().rev().take(8).collect();
    assert!(
        out.status.success(),
        "the process ended with {:?}; the end of its stderr, last line first: {:#?}",
        out.status,
        tail
    );
}

/// The message of a caught panic.
pub fn message(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}
