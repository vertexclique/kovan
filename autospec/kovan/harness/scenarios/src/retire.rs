//! The scenarios that retire: a retire beside readers, a guard that outlives its thread's
//! exit, a guard a destructor keeps, and a thread that finds no thread ID left.
//!
//! A value names itself in the trace by the thread that made it and its number among that
//! thread's values, and records `Freed` when it is dropped.

use crate::{join_all, op, op_g, wait, wait_for};
use kovan::autospec as trace;
use kovan::{Atomic, Guard, RetiredNode, Shared, flush, pin};
use std::cell::{Cell, RefCell};
use std::mem::ManuallyDrop;
use std::panic::catch_unwind;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

#[repr(C)]
struct Value {
    retired: RetiredNode,
    /// The number of the thread that made it, 0 for the scenario's own, and its number.
    name: (usize, usize),
    /// What its destructor does with kovan.
    then: Option<fn()>,
}

thread_local! {
    // Neither has a destructor: a destructor that runs after kovan's exit makes values too.
    static ME: Cell<usize> = const { Cell::new(0) };
    static MADE: Cell<usize> = const { Cell::new(0) };
}

fn node((by, n): (usize, usize)) -> String {
    match by {
        0 => "[\"init\",0]".to_owned(),
        _ => format!("[\"t{by}\",{n}]"),
    }
}

impl Value {
    fn boxed(then: Option<fn()>) -> *mut Self {
        let by = ME.with(Cell::get);
        let n = MADE.with(|made| {
            made.set(made.get() + 1);
            made.get()
        });
        Box::into_raw(Box::new(Self {
            retired: RetiredNode::new(),
            name: (by, n),
            then,
        }))
    }
}

impl Drop for Value {
    fn drop(&mut self) {
        trace::op("Freed", format_args!(",\"n\":{}", node(self.name)));
        if let Some(then) = self.then {
            then();
            op("DtorEnd");
        }
    }
}

type Shared0 = Arc<Atomic<Value>>;

/// The shared pointer, and the first value it points to (the model's `InitNode`).
fn shared() -> Shared0 {
    Arc::new(Atomic::new(Value::boxed(None)))
}

/// Starts thread `i` of a scenario: named, on memory that is not zero.
fn start(i: usize, body: impl FnOnce() + Send + 'static) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        trace::thread(&format!("t{i}"));
        ME.with(|me| me.set(i));
        trace::dirty();
        body();
    })
}

/// A protected load through the thread's guard number `g`, and which value it returned.
fn load(shared: &Atomic<Value>, guard: &Guard, g: usize) {
    op_g("OpLoad", g);
    let value = shared.load(Ordering::Acquire, guard).as_raw();
    // SAFETY: loaded through a live guard, and the pointer is never null here.
    let name = unsafe { (*value).name };
    trace::op("Loaded", format_args!(",\"g\":{g},\"n\":{}", node(name)));
}

fn retire(value: *mut Value) {
    // SAFETY: a box of a `#[repr(C)]` type with a `RetiredNode` first, reached by no new
    // reader, retired once.
    unsafe { kovan::retire(value) };
}

/// A new value in, the old one out, through guard number `g`; what is given is retired by
/// another thread.
fn swap(shared: &Atomic<Value>, guard: &Guard, g: usize, give: bool) -> *mut Value {
    trace::op("OpReplace", format_args!(",\"g\":{g},\"give\":{give}"));
    // SAFETY: a live box.
    let new = unsafe { Shared::from_raw(Value::boxed(None)) };
    let start = trace::now();
    let old = shared.swap(new, Ordering::AcqRel, guard).as_raw();
    let end = trace::now();
    // SAFETY: unlinked by this thread and not retired yet.
    let name = unsafe { (*old).name };
    trace::emit(
        "ReplaceSwap",
        start,
        end,
        format_args!(",\"old\":{}", node(name)),
    );
    old
}

fn retire_own(then: Option<fn()>) {
    op("OpRetireOwn");
    retire(Value::boxed(then));
}

fn retire_given(value: usize) {
    let value = value as *mut Value;
    // SAFETY: unlinked, and retired by nobody else.
    let name = unsafe { (*value).name };
    trace::op("OpRetireGiven", format_args!(",\"n\":{}", node(name)));
    retire(value);
}

fn flushed() {
    op("OpFlush");
    flush();
}

fn dropped(guard: Guard, g: usize) {
    op_g("OpDrop", g);
    drop(guard);
}

/// A pin and the drop of its guard, number `g` of the thread.
fn pinned(g: usize) {
    op("OpPin");
    let guard = pin();
    dropped(guard, g);
}

/// Frees the last value of the scenario, once its threads have ended.
fn empty(shared: &Atomic<Value>) {
    let guard = pin();
    // SAFETY: null.
    let null = unsafe { Shared::from_raw(ptr::null_mut()) };
    let last = shared.swap(null, Ordering::AcqRel, &guard).as_raw();
    // SAFETY: every other thread has ended: the value is this thread's alone.
    drop(unsafe { Box::from_raw(last) });
}

/// One thread replaces the value twice and retires what it replaced, then retires values of
/// its own until a batch is full and submitted, flushes and exits, beside `readers`
/// threads that each load in two sections.
pub fn replace(readers: usize) {
    let shared = shared();
    let (go, ready) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let mut threads = Vec::new();
    for i in 1..=readers + 1 {
        let (shared, go, ready) = (shared.clone(), go.clone(), ready.clone());
        threads.push(start(i, move || {
            ready.fetch_add(1, Ordering::AcqRel);
            wait(&go);
            for g in 1..=2 {
                op("OpPin");
                let guard = pin();
                load(&shared, &guard, g);
                if i == 1 {
                    let old = swap(&shared, &guard, g, false);
                    retire(old);
                    if g == 1 {
                        flushed();
                    }
                }
                dropped(guard, g);
            }
            if i == 1 {
                for _ in 0..63 {
                    retire_own(None);
                }
                flushed();
            }
            op("OpExit");
        }));
    }
    wait_for(&ready, readers + 1);
    go.store(true, Ordering::Release);
    join_all(threads);
    empty(&shared);
}

type Body = Box<dyn FnOnce(Option<Guard>)>;

/// Runs when it is destroyed, with the guard kept in it. A thread registers it before its
/// first use of kovan, so it is destroyed after kovan's own exit.
struct After(RefCell<(Option<Guard>, Option<Body>)>);

impl Drop for After {
    fn drop(&mut self) {
        let (guard, body) = self.0.take();
        if let Some(body) = body {
            body(guard);
        }
    }
}

thread_local! {
    static AFTER: After = const { After(RefCell::new((None, None))) };
}

fn after_exit(body: impl FnOnce(Option<Guard>) + 'static) {
    AFTER.with(|a| a.0.borrow_mut().1 = Some(Box::new(body)));
}

fn keep(guard: Guard) {
    AFTER.with(|a| a.0.borrow_mut().0 = Some(guard));
}

/// Thread 1 loads through a guard and keeps it past its exit; then thread 2 replaces the
/// value, retires and flushes; then thread 1 loads through the kept guard, pins again beside
/// it, drops the kept one, waits for thread 2 to replace and flush once more, loads, and
/// drops its last guard, which ends its exit. Thread 3 takes an ID after that exit began.
pub fn kept_guard() {
    let shared = shared();
    let step = Arc::new(AtomicUsize::new(0));
    let first = {
        let (shared, step) = (shared.clone(), step.clone());
        start(1, move || {
            let after = (shared.clone(), step.clone());
            after_exit(move |kept| {
                let (shared, step) = after;
                let kept = kept.expect("the guard was kept");
                step.store(1, Ordering::Release);
                wait_for(&step, 2);
                load(&shared, &kept, 1);
                op("OpPin");
                let beside = pin();
                load(&shared, &beside, 2);
                dropped(kept, 1);
                step.store(3, Ordering::Release);
                wait_for(&step, 4);
                load(&shared, &beside, 2);
                dropped(beside, 2);
            });
            op("OpPin");
            let guard = pin();
            load(&shared, &guard, 1);
            keep(guard);
            op("OpExit");
        })
    };
    let second = {
        let (shared, step) = (shared.clone(), step.clone());
        start(2, move || {
            for (g, turn) in [(1, 1), (2, 3)] {
                wait_for(&step, turn);
                op("OpPin");
                let guard = pin();
                let old = swap(&shared, &guard, g, false);
                retire(old);
                dropped(guard, g);
                flushed();
                step.store(turn + 1, Ordering::Release);
            }
            op("OpExit");
        })
    };
    let third = {
        let (shared, step) = (shared.clone(), step.clone());
        start(3, move || {
            wait_for(&step, 1);
            op("OpPin");
            let guard = pin();
            load(&shared, &guard, 1);
            dropped(guard, 1);
            op("OpExit");
        })
    };
    join_all(vec![first, second, third]);
    empty(&shared);
}

/// Thread 1 exits with a retired value whose destructor pins and keeps the guard: the exit
/// leaves the thread its ID. Thread 2 then replaces the value the pointer had, retires and
/// flushes, and a later destructor of thread 1 loads through the guard and drops it.
pub fn kept_by_destructor() {
    let shared = shared();
    let step = Arc::new(AtomicUsize::new(0));
    let first = {
        let (shared, step) = (shared.clone(), step.clone());
        start(1, move || {
            after_exit(move |kept| {
                let kept = kept.expect("the destructor kept its guard");
                load(&shared, &kept, 1);
                step.store(1, Ordering::Release);
                wait_for(&step, 2);
                dropped(kept, 1);
            });
            retire_own(Some(|| {
                op("OpPin");
                keep(pin());
            }));
            op("OpExit");
        })
    };
    let second = {
        let (shared, step) = (shared.clone(), step.clone());
        start(2, move || {
            wait_for(&step, 1);
            op("OpPin");
            let guard = pin();
            // The number of the first value of a thread is the one whose destructor calls
            // kovan in the model; this one only ends.
            let old = swap(&shared, &guard, 1, false);
            retire(old);
            dropped(guard, 1);
            flushed();
            step.store(2, Ordering::Release);
            op("OpExit");
        })
    };
    join_all(vec![first, second]);
    empty(&shared);
}

thread_local! {
    /// A guard for a destructor to drop. It has no destructor of its own, so it is there after
    /// kovan's exit.
    static STASH: RefCell<ManuallyDrop<Option<Guard>>> =
        const { RefCell::new(ManuallyDrop::new(None)) };
}

/// Thread 1 pins in a destructor that runs after its exit, and flushes a value into that
/// section's slot, which moves the epoch on. No slot holds the next value it retires, so its
/// second flush runs that value's destructor, which drops the guard of the section, the
/// thread's last: the exit this owes runs at the end of the flush. What the thread retires
/// after that takes a handle of its own. Thread 2 loads meanwhile.
pub fn owed_exit() {
    let shared = shared();
    let (go, ready) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let first = {
        let (shared, go, ready) = (shared.clone(), go.clone(), ready.clone());
        start(1, move || {
            let late = shared.clone();
            after_exit(move |_| {
                op("OpPin");
                let guard = pin();
                load(&late, &guard, 2);
                STASH.with(|stash| **stash.borrow_mut() = Some(guard));
                retire_own(None);
                flushed();
                retire_own(Some(|| {
                    let guard = STASH.with(|stash| stash.borrow_mut().take());
                    dropped(guard.expect("the guard of the section"), 2);
                }));
                flushed();
                retire_own(None);
            });
            ready.fetch_add(1, Ordering::AcqRel);
            wait(&go);
            pinned(1);
            op("OpExit");
        })
    };
    let second = {
        let (shared, go, ready) = (shared.clone(), go.clone(), ready.clone());
        start(2, move || {
            ready.fetch_add(1, Ordering::AcqRel);
            wait(&go);
            for g in 1..=8 {
                op("OpPin");
                let guard = pin();
                load(&shared, &guard, g);
                dropped(guard, g);
            }
            op("OpExit");
        })
    };
    wait_for(&ready, 2);
    go.store(true, Ordering::Release);
    join_all(vec![first, second]);
    empty(&shared);
}

/// The scenarios with every ID in use run against a copy with one page of them (`PAGES=1`).
fn every_id() -> usize {
    let ids = trace::IDS;
    assert!(
        ids <= 1 << 10,
        "run this scenario against a copy with PAGES=1"
    );
    ids
}

/// Every ID is in use. A thread with none retires a value and exits; the value's destructor,
/// which that exit runs, waits until one of the other threads has given its ID back, and
/// pins. The exit gives that ID back and owes nothing, so the value a later destructor of the
/// thread retires takes a handle of its own.
pub fn id_in_exit() {
    static ASKED: AtomicBool = AtomicBool::new(false);
    static GIVEN: AtomicBool = AtomicBool::new(false);
    let ids = every_id();
    let (ready, turn) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let mut holders = Vec::new();
    for i in 1..=ids {
        let (my_ready, turn) = (ready.clone(), turn.clone());
        holders.push(start(i, move || {
            pinned(1);
            my_ready.fetch_add(1, Ordering::AcqRel);
            wait_for(&turn, i);
            op("OpExit");
        }));
        wait_for(&ready, i);
    }
    let without = start(ids + 1, move || {
        after_exit(|_| retire_own(None));
        retire_own(Some(|| {
            ASKED.store(true, Ordering::Release);
            wait(&GIVEN);
            pinned(1);
        }));
        op("OpExit");
    });
    wait(&ASKED);
    let mut without = Some(without);
    for (i, t) in holders.into_iter().enumerate() {
        turn.store(i + 1, Ordering::Release);
        t.join().expect("a scenario thread panicked");
        if let Some(t) = without.take() {
            GIVEN.store(true, Ordering::Release);
            t.join().expect("a scenario thread panicked");
        }
    }
}

/// A pin that finds no ID left, its panic caught.
fn pin_without_id() -> Option<Guard> {
    op("OpPin");
    match catch_unwind(pin) {
        Ok(guard) => Some(guard),
        Err(_) => {
            op("Panicked");
            None
        }
    }
}

/// Every ID is in use. Thread 1 holds a guard and what it loaded; thread 2 replaces that value
/// and gives it away. A thread with no ID pins, which panics, retires that value and one of
/// its own, flushes, retires another and exits. Then two more threads with no ID pin until
/// they get one, while two of the threads that hold the IDs exit.
pub fn no_id() {
    let held = every_id();
    std::panic::set_hook(Box::new(|_| {}));
    let shared = shared();
    let given = Arc::new(AtomicUsize::new(0));
    let (ready, turn) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let mut holders = Vec::new();
    for i in 1..=held {
        let (shared, given, my_ready, turn) =
            (shared.clone(), given.clone(), ready.clone(), turn.clone());
        holders.push(start(i, move || {
            op("OpPin");
            let guard = pin();
            load(&shared, &guard, 1);
            match i {
                1 => {
                    my_ready.fetch_add(1, Ordering::AcqRel);
                    wait_for(&turn, 1);
                }
                2 => {
                    let old = swap(&shared, &guard, 1, true);
                    given.store(old as usize, Ordering::Release);
                }
                _ => {}
            }
            dropped(guard, 1);
            if i != 1 {
                my_ready.fetch_add(1, Ordering::AcqRel);
            }
            wait_for(&turn, i.max(3));
            op("OpExit");
        }));
        wait_for(&ready, i);
    }
    let value = given.load(Ordering::Acquire);
    let panicked_again = Arc::new(AtomicBool::new(false));
    let again = panicked_again.clone();
    start(held + 1, move || {
        assert!(pin_without_id().is_none(), "an ID was left");
        retire_given(value);
        retire_own(None);
        flushed();
        // Not asserted: with the defect `pin_count_kept` this pin returns, and the run has to
        // end for the validation to refuse its trace.
        match pin_without_id() {
            Some(guard) => dropped(guard, 1),
            None => again.store(true, Ordering::Release),
        }
        retire_own(None);
        op("OpExit");
    })
    .join()
    .expect("a scenario thread panicked");
    turn.store(1, Ordering::Release);
    let last = match panicked_again.load(Ordering::Acquire) {
        true => held + 3,
        false => held + 1,
    };
    let mut late = Vec::new();
    for i in held + 2..=last {
        let (shared, my_ready) = (shared.clone(), ready.clone());
        late.push(start(i, move || {
            my_ready.fetch_add(1, Ordering::AcqRel);
            let guard = loop {
                if let Some(guard) = pin_without_id() {
                    break guard;
                }
                thread::yield_now();
            };
            load(&shared, &guard, 1);
            dropped(guard, 1);
            op("OpExit");
        }));
    }
    wait_for(&ready, last - 1);
    turn.store(4, Ordering::Release);
    join_all(late);
    for (i, t) in holders.into_iter().enumerate() {
        turn.fetch_max(i + 1, Ordering::AcqRel);
        t.join().expect("a scenario thread panicked");
    }
    empty(&shared);
}
