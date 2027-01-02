//! A program without `std` keeps a `kovan::Local` a thread and names it with
//! `kovan::local!`. Here the `Local`s are a static table and a thread's
//! index into it is its own, as a kernel's task number would be: every kovan
//! call of a thread reaches its `Local`, `Local::exit` is the thread's exit,
//! a guard that is live at the exit still protects what it loaded, a `Local`
//! that a later thread takes over after an exit still works, and
//! `kovan::yield_now` runs the function named after `yield:`.

#![cfg(all(
    feature = "no-std",
    not(feature = "std"),
    not(feature = "single-thread")
))]

use kovan::{Atomic, Local, RetiredNode, flush, pin, retire};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::{Duration, Instant};

const TASKS: usize = 64;

static LOCALS: [Local; TASKS] = [const { Local::new() }; TASKS];
static NEXT_TASK: AtomicUsize = AtomicUsize::new(0);
static YIELDS: AtomicUsize = AtomicUsize::new(0);

std::thread_local! {
    /// This thread's index into `LOCALS`; none until `task` gives it one.
    static TASK: Cell<usize> = const { Cell::new(usize::MAX) };
}

fn counted_yield() {
    YIELDS.fetch_add(1, Ordering::SeqCst);
}

// SAFETY: a thread keeps the index `task` gave it, and no two threads that
// run at the same time have one index (`task`, `take_over`).
kovan::local!(unsafe &LOCALS[TASK.with(Cell::get)], yield: counted_yield);

/// Gives this thread a `Local` no thread had before, and returns its index.
fn task() -> usize {
    let index = NEXT_TASK.fetch_add(1, Ordering::SeqCst);
    assert!(index < TASKS, "the test program ran out of `Local`s");
    TASK.with(|task| task.set(index));
    index
}

/// Gives this thread the `Local` of a thread that has ended.
fn take_over(index: usize) {
    TASK.with(|task| task.set(index));
}

static LOCK: Mutex<()> = Mutex::new(());

/// The tests run one at a time: the sections of every thread in the process
/// decide what a retire can free.
fn serial() -> MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

const DEADLINE: Duration = Duration::from_secs(60);

fn eventually(done: impl Fn() -> bool) -> bool {
    let end = Instant::now() + DEADLINE;
    while !done() {
        if Instant::now() > end {
            return false;
        }
        thread::yield_now();
    }
    true
}

/// A value kovan reclaims, whose drop is counted outside its memory.
#[repr(C)]
struct Node {
    retired: RetiredNode,
    value: usize,
    drops: Arc<AtomicUsize>,
}

impl Node {
    fn boxed(value: usize, drops: &Arc<AtomicUsize>) -> *mut Self {
        Box::into_raw(Box::new(Self {
            retired: RetiredNode::new(),
            value,
            drops: drops.clone(),
        }))
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn counter() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

#[test]
fn an_exit_frees_what_its_thread_retired() {
    let _serial = serial();
    let drops = counter();
    let seen = drops.clone();
    thread::spawn(move || {
        task();
        drop(pin());
        // SAFETY: never shared, a `RetiredNode` first, retired once.
        unsafe { retire(Node::boxed(1, &seen)) };
        assert_eq!(seen.load(Ordering::SeqCst), 0, "one retire fills no batch");
        Local::exit();
        assert_eq!(seen.load(Ordering::SeqCst), 1, "the exit frees the batch");
    })
    .join()
    .unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn a_guard_live_at_the_exit_still_protects_what_it_loaded() {
    let _serial = serial();
    // This thread makes a node, which reads the thread's birth epoch.
    task();
    let drops = counter();
    let shared = Arc::new(Atomic::new(Node::boxed(7, &drops)));

    let (loaded, wait_loaded) = mpsc::channel::<()>();
    let (retired, wait_retired) = mpsc::channel::<()>();
    let reader = {
        let shared = shared.clone();
        let drops = drops.clone();
        thread::spawn(move || {
            task();
            let guard = pin();
            let node = shared.load(Ordering::Acquire, &guard);
            Local::exit();
            loaded.send(()).unwrap();
            wait_retired.recv().unwrap();
            assert_eq!(drops.load(Ordering::SeqCst), 0, "freed under a live guard");
            // SAFETY: loaded under `guard`, which is live.
            assert_eq!(unsafe { node.deref() }.value, 7);
            drop(guard);
        })
    };

    wait_loaded.recv().unwrap();
    let writer = {
        let shared = shared.clone();
        let drops = drops.clone();
        thread::spawn(move || {
            task();
            let guard = pin();
            let old = shared
                .swap(
                    // SAFETY: a fresh allocation, owned by the atomic from here.
                    unsafe { kovan::Shared::from_raw(Node::boxed(8, &drops)) },
                    Ordering::AcqRel,
                    &guard,
                )
                .as_raw();
            drop(guard);
            // SAFETY: unlinked by the swap, retired once.
            unsafe { retire(old) };
            flush();
            retired.send(()).unwrap();
            // The reader's guard is gone at some point: the value follows.
            assert!(
                eventually(|| {
                    flush();
                    drops.load(Ordering::SeqCst) == 1
                }),
                "the value was never freed"
            );
            Local::exit();
        })
    };
    reader.join().unwrap();
    writer.join().unwrap();

    // The value still in the atomic is the test's own.
    let guard = thread::spawn(move || {
        task();
        let guard = pin();
        let last = shared.load(Ordering::Acquire, &guard).as_raw();
        drop(guard);
        // SAFETY: the only reference left, never retired.
        drop(unsafe { Box::from_raw(last) });
        Local::exit();
    });
    guard.join().unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    Local::exit();
}

#[test]
fn a_local_taken_over_after_an_exit_still_works() {
    let _serial = serial();
    let drops = counter();
    let index = thread::spawn(|| {
        let index = task();
        drop(pin());
        Local::exit();
        index
    })
    .join()
    .unwrap();

    let seen = drops.clone();
    thread::spawn(move || {
        take_over(index);
        for round in 0..200 {
            let guard = pin();
            // SAFETY: never shared, a `RetiredNode` first, retired once.
            unsafe { retire(Node::boxed(round, &seen)) };
            drop(guard);
        }
        flush();
        assert_eq!(seen.load(Ordering::SeqCst), 200);
    })
    .join()
    .unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 200);
}

#[test]
fn a_wait_runs_the_function_named_after_yield() {
    let before = YIELDS.load(Ordering::SeqCst);
    kovan::yield_now();
    kovan::yield_now();
    assert!(YIELDS.load(Ordering::SeqCst) >= before + 2);
}
