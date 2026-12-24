//! Scenarios for the trace validation of kovan (`autospec/kovan/`).
//!
//! `kovan-autospec-harness <scenario> <directory>` runs one scenario against the
//! instrumented copy of kovan and writes each thread's events to
//! `<directory>/<thread>.ndjson`. One scenario a process: the table kovan builds at its
//! first use is built once in a process.
//!
//! Every thread first fills memory of the sizes kovan allocates with a pattern and frees
//! it, so the allocator hands kovan memory that is not zero: what kovan publishes then
//! shows whether it wrote every byte.
//!
//! The harness records the start of each operation its threads make (`OpPin`, `OpLoad`,
//! `OpDrop`, `OpReplace`, `OpRetireOwn`, `OpRetireGiven`, `OpFlush`, `OpExit`) and what its
//! code saw (`Loaded`, `Freed`, `Panicked`); the instrumented copy records every step inside
//! the operations. The scenarios that retire are in `retire.rs`.

mod retire;

use kovan::autospec as trace;
use kovan::{Atomic, pin};
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};

type Cell = Arc<Atomic<u64>>;

fn cell() -> Cell {
    Arc::new(Atomic::new(Box::into_raw(Box::new(7u64))))
}

fn op(event: &str) {
    trace::op(event, format_args!(""));
}

fn op_g(event: &str, g: usize) {
    trace::op(event, format_args!(",\"g\":{g}"));
}

/// One section: a pin, a protected load, the drop of the guard. `g` is the guard's number
/// among the guards its thread has made, from 1.
fn section(cell: &Atomic<u64>, g: usize) {
    op("OpPin");
    let guard = pin();
    op_g("OpLoad", g);
    let _ = cell.load(Ordering::Acquire, &guard);
    op_g("OpDrop", g);
    drop(guard);
}

fn wait(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        std::hint::spin_loop();
    }
}

fn wait_for(count: &AtomicUsize, n: usize) {
    while count.load(Ordering::Acquire) < n {
        std::hint::spin_loop();
    }
}

fn join_all(threads: Vec<JoinHandle<()>>) {
    for t in threads {
        t.join().expect("a scenario thread panicked");
    }
}

/// `n` threads use kovan for the first time at once: they race to build and publish the
/// table and its first page, and for their IDs.
fn first_use(n: usize) {
    let (cell, go, ready) = (
        cell(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let threads = (1..=n)
        .map(|i| {
            let (cell, go, ready) = (cell.clone(), go.clone(), ready.clone());
            thread::spawn(move || {
                trace::thread(&format!("t{i}"));
                trace::dirty();
                ready.fetch_add(1, Ordering::AcqRel);
                wait(&go);
                section(&cell, 1);
                op("OpExit");
            })
        })
        .collect();
    wait_for(&ready, n);
    go.store(true, Ordering::Release);
    join_all(threads);
}

/// A first wave of threads exits, each releasing its ID, while a second wave claims IDs.
fn id_reuse(n: usize) {
    let cell = cell();
    let (go1, go2) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (ready, done) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let mut threads = Vec::new();
    for i in 1..=n {
        let (cell, go1, go2, ready, done) = (
            cell.clone(),
            go1.clone(),
            go2.clone(),
            ready.clone(),
            done.clone(),
        );
        threads.push(thread::spawn(move || {
            trace::thread(&format!("t{i}"));
            trace::dirty();
            ready.fetch_add(1, Ordering::AcqRel);
            wait(&go1);
            section(&cell, 1);
            done.fetch_add(1, Ordering::AcqRel);
            wait(&go2);
            op("OpExit");
        }));
    }
    for i in n + 1..=2 * n {
        let (cell, go2, ready) = (cell.clone(), go2.clone(), ready.clone());
        threads.push(thread::spawn(move || {
            trace::thread(&format!("t{i}"));
            trace::dirty();
            ready.fetch_add(1, Ordering::AcqRel);
            wait(&go2);
            section(&cell, 1);
            op("OpExit");
        }));
    }
    wait_for(&ready, 2 * n);
    go1.store(true, Ordering::Release);
    wait_for(&done, n);
    go2.store(true, Ordering::Release);
    join_all(threads);
}

/// `held` threads pin one after the other and keep their guards, which takes the first
/// `held` IDs; then `racers` threads use kovan for the first time at once. With 127 held
/// the racers take the last ID of the first page and race to build the second page.
fn second_page(held: usize, racers: usize) {
    let cell = cell();
    let turn = Arc::new(AtomicUsize::new(0));
    let (pinned, ready, done) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    let go = Arc::new(AtomicBool::new(false));
    let mut threads = Vec::new();
    for i in 1..=held {
        let (my_turn, my_pinned) = (turn.clone(), pinned.clone());
        threads.push(thread::spawn(move || {
            trace::thread(&format!("t{i}"));
            trace::dirty();
            op("OpPin");
            let guard = pin();
            my_pinned.fetch_add(1, Ordering::AcqRel);
            while my_turn.load(Ordering::Acquire) < i {
                thread::park();
            }
            op_g("OpDrop", 1);
            drop(guard);
            op("OpExit");
        }));
        wait_for(&pinned, i);
    }
    for i in held + 1..=held + racers {
        let (cell, turn, go, ready, done) = (
            cell.clone(),
            turn.clone(),
            go.clone(),
            ready.clone(),
            done.clone(),
        );
        threads.push(thread::spawn(move || {
            trace::thread(&format!("t{i}"));
            trace::dirty();
            ready.fetch_add(1, Ordering::AcqRel);
            wait(&go);
            section(&cell, 1);
            done.fetch_add(1, Ordering::AcqRel);
            while turn.load(Ordering::Acquire) < i {
                thread::park();
            }
            op("OpExit");
        }));
    }
    wait_for(&ready, racers);
    go.store(true, Ordering::Release);
    wait_for(&done, racers);
    // The exits, one after the other.
    for (i, t) in threads.into_iter().enumerate() {
        turn.store(i + 1, Ordering::Release);
        t.thread().unpark();
        t.join().expect("a scenario thread panicked");
    }
}

/// Runs a section when it is destroyed. A thread registers it before its first use of
/// kovan, so it is destroyed after kovan's own exit.
struct AfterExit(RefCell<Option<Cell>>);

impl Drop for AfterExit {
    fn drop(&mut self) {
        if let Some(cell) = self.0.borrow_mut().take() {
            section(&cell, 2);
        }
    }
}

thread_local! {
    static AFTER_EXIT: AfterExit = const { AfterExit(RefCell::new(None)) };
}

/// `late` threads run a section from a thread-local destructor that runs after kovan's
/// exit (a section that starts late and ends as an exit does), beside `plain` threads.
fn late_section(late: usize, plain: usize) {
    let (cell, go, ready) = (
        cell(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let threads = (1..=late + plain)
        .map(|i| {
            let (cell, go, ready) = (cell.clone(), go.clone(), ready.clone());
            thread::spawn(move || {
                trace::thread(&format!("t{i}"));
                trace::dirty();
                if i <= late {
                    AFTER_EXIT.with(|a| *a.0.borrow_mut() = Some(cell.clone()));
                }
                ready.fetch_add(1, Ordering::AcqRel);
                wait(&go);
                section(&cell, 1);
                op("OpExit");
            })
        })
        .collect();
    wait_for(&ready, late + plain);
    go.store(true, Ordering::Release);
    join_all(threads);
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let (scenario, dir) = match args.as_slice() {
        [_, scenario, dir] => (scenario.as_str(), dir.as_str()),
        _ => {
            eprintln!("usage: kovan-autospec-harness <scenario> <directory>");
            std::process::exit(2);
        }
    };
    trace::init();
    match scenario {
        "first_use" => first_use(3),
        "id_reuse" => id_reuse(3),
        "second_page" => second_page(127, 4),
        "late_section" => late_section(2, 1),
        "replace" => retire::replace(2),
        "kept_guard" => retire::kept_guard(),
        "kept_by_destructor" => retire::kept_by_destructor(),
        "owed_exit" => retire::owed_exit(),
        "no_id" => retire::no_id(),
        "id_in_exit" => retire::id_in_exit(),
        _ => {
            eprintln!(
                "unknown scenario {scenario}: first_use, id_reuse, second_page, late_section, \
                 replace, kept_guard, kept_by_destructor, owed_exit, no_id, id_in_exit"
            );
            std::process::exit(2);
        }
    }
    // Which of the values its thread made has a destructor that calls kovan (0: none), and
    // how many operations that destructor starts.
    let (dtor, ops) = match scenario {
        "kept_by_destructor" => (1, 1),
        "owed_exit" => (2, 1),
        "id_in_exit" => (1, 2),
        _ => (0, 0),
    };
    if let Err(e) = trace::dump(dir, dtor, ops) {
        eprintln!("could not write the trace to {dir}: {e}");
        std::process::exit(1);
    }
}
