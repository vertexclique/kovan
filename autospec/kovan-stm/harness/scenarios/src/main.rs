//! Scenarios for the trace validation of kovan-stm (`autospec/kovan-stm/`).
//!
//! `kovan-stm-autospec-harness <scenario> <directory> <seed>` runs one scenario against the
//! instrumented copy of kovan-stm and writes each thread's events to
//! `<directory>/<thread>.ndjson`. One scenario a process, so that the engine's clock starts
//! at 0. The seed decides what each thread does and where it is held up for a moment.
//!
//! The instrumented copy records every operation of a transaction. The closures record what
//! only they know: that a hook ran, that the closure ended with `Err` or a panic, that a
//! transaction starts inside another one. A scenario also checks its own result; the program
//! ends with 3 when that is wrong, after it has written the trace.

use kovan::{RetiredNode, alloc_node, retire_node};
use kovan_stm::autospec as trace;
use kovan_stm::{STM, Stm, StmError, TVar, Transaction};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

mod findings;

/// Rounds of a scenario: in each, every thread runs one transaction, and all start at once.
const ROUNDS: usize = 24;
/// Attempts after which a closure gives up, and the scenario with it, so that a run of a copy
/// with a seeded defect ends.
const LIMIT: usize = 60;

static GAVE_UP: AtomicBool = AtomicBool::new(false);
static WRONG: AtomicBool = AtomicBool::new(false);

fn check(right: bool, what: &str) {
    if !right && !WRONG.swap(true, Ordering::Relaxed) {
        eprintln!("{what}");
    }
}

/// Records that the closure it belongs to ended with `Err` or a panic, unless it is forgotten.
struct Failed;

impl Drop for Failed {
    fn drop(&mut self) {
        trace::op("EndFail", format_args!(""));
    }
}

/// Runs `body` as a transaction of `stm`. Its first act is to register one hook of each kind.
/// After `limit` attempts it gives up, and calls `give_up` first.
fn run_on<T>(
    stm: &Stm,
    limit: usize,
    give_up: impl Fn(),
    mut body: impl FnMut(&mut Transaction) -> Result<T, StmError>,
) -> Result<T, StmError> {
    let mut attempts = 0;
    stm.try_atomically(|tx| {
        tx.on_commit(|| trace::op("CommitHook", format_args!("")));
        tx.on_rollback(|| trace::op("RollbackHook", format_args!("")));
        let failed = Failed;
        attempts += 1;
        let ended = if attempts > limit {
            give_up();
            Err(StmError::User("given up".into()))
        } else {
            body(tx)
        };
        if ended.is_ok() {
            std::mem::forget(failed);
        }
        ended
    })
}

/// Runs `body` as a transaction of the global engine.
fn run<T>(body: impl FnMut(&mut Transaction) -> Result<T, StmError>) -> Result<T, StmError> {
    run_on(&STM, LIMIT, || GAVE_UP.store(true, Ordering::Relaxed), body)
}

/// Records that a transaction starts where another one of the same thread is under way:
/// `Nest` inside a closure, `Destructor` inside a commit.
fn inside(place: &str) {
    trace::op(place, format_args!(""));
}

fn wait(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        std::hint::spin_loop();
    }
}

/// `n` threads, `t1` to `tn`, each running `body(i, round)` once a round, all at once, until
/// a transaction gives up.
fn rounds(n: usize, body: impl Fn(usize, usize) + Sync) {
    let arrived = AtomicUsize::new(0);
    thread::scope(|s| {
        for i in 1..=n {
            let (arrived, body) = (&arrived, &body);
            s.spawn(move || {
                trace::thread(&format!("t{i}"));
                for round in 0..ROUNDS {
                    arrived.fetch_add(1, Ordering::AcqRel);
                    while arrived.load(Ordering::Acquire) < n * (round + 1) {
                        if GAVE_UP.load(Ordering::Relaxed) {
                            return;
                        }
                        std::hint::spin_loop();
                    }
                    body(i, round);
                }
            });
        }
    });
}

fn below(n: usize) -> usize {
    (trace::random() >> 20) as usize % n
}

/// Three threads move amounts between three accounts: every transaction reads and stores the
/// same two variables.
fn transfer() {
    let accounts = [100i64, 100, 100].map(TVar::new);
    rounds(3, |_, _| {
        let from = below(3);
        let to = (from + 1 + below(2)) % 3;
        let _ = run(|tx| {
            let (a, b) = (tx.load(&accounts[from])?, tx.load(&accounts[to])?);
            tx.store(&accounts[from], a - 1)?;
            tx.store(&accounts[to], b + 1)
        });
    });
    let total = run(|tx| accounts.iter().map(|a| tx.load(a)).sum::<Result<i64, _>>());
    check(matches!(total, Ok(300)), "transfer: the total changed");
}

/// Two threads read both variables and each stores one: 0 if both are set, 1 otherwise. A
/// third reads both, twice.
fn skew() {
    let on_call = [1i64, 1].map(TVar::new);
    rounds(3, |i, _| {
        let _ = run(|tx| {
            let (a, b) = (tx.load(&on_call[0])?, tx.load(&on_call[1])?);
            check(a + b > 0, "skew: nobody is on call");
            if i < 3 {
                return tx.store(&on_call[i - 1], i64::from(a + b < 2));
            }
            let again = (tx.load(&on_call[1])?, tx.load(&on_call[0])?);
            check(again == (b, a), "skew: a repeated load differs");
            Ok(())
        });
    });
}

/// Three threads store pairs of three variables without reading them, a different pair each,
/// so that a commit meets a held lock with a lock of its own taken; a fourth reads all three.
fn overlap() {
    let vars = [0i64, 0, 0].map(TVar::new);
    rounds(4, |i, round| {
        let _ = run(|tx| {
            if i == 4 {
                let seen = [tx.load(&vars[0])?, tx.load(&vars[1])?, tx.load(&vars[2])?];
                // Each of the last stores wrote two variables: some two are equal.
                check(
                    seen[0] == seen[1] || seen[1] == seen[2] || seen[0] == seen[2],
                    "overlap: a pair is torn",
                );
                return Ok(());
            }
            let value = (100 * round + i) as i64;
            tx.store(&vars[i - 1], value)?;
            tx.store(&vars[i % 3], value)
        });
    });
}

/// The ways a closure can end, against one thread that stores: `Err(Retry)` of its own,
/// `Err(User)`, a panic, a load that failed and is ignored, a load of a stored variable, a
/// second store, a repeated load.
fn ends() {
    let vars = [0i64, 0].map(TVar::new);
    rounds(3, |i, round| {
        if i == 3 {
            let _ = run(|tx| {
                let a = tx.load(&vars[round % 2])?;
                tx.store(&vars[0], a + 1)?;
                tx.store(&vars[1], a + 1)
            });
            return;
        }
        let mut first = true;
        match (round + 3 * i) % 6 {
            0 => {
                let _ = run(|tx| {
                    tx.load(&vars[0])?;
                    if std::mem::take(&mut first) {
                        return Err(StmError::Retry);
                    }
                    Ok(())
                });
            }
            1 => {
                let refused = run(|tx| -> Result<(), _> {
                    let a = tx.load(&vars[1])?;
                    tx.store(&vars[0], a)?;
                    Err(StmError::User("no".into()))
                });
                check(refused.is_err(), "ends: Err(User) committed");
            }
            2 => {
                let ended = catch_unwind(AssertUnwindSafe(|| {
                    run(|tx| -> Result<(), StmError> {
                        let a = tx.load(&vars[0])?;
                        tx.store(&vars[1], a)?;
                        panic!("the closure panics")
                    })
                }));
                check(!matches!(ended, Ok(Ok(()))), "ends: a panic committed");
            }
            3 => {
                let _ = run(|tx| {
                    let a = tx.load(&vars[0]).unwrap_or(-1);
                    let b = tx.load(&vars[1]).unwrap_or(-1);
                    tx.store(&vars[i - 1], a + b)
                });
            }
            4 => {
                let _ = run(|tx| {
                    tx.store(&vars[1], 7)?;
                    let own = tx.load(&vars[1])?;
                    check(own == 7, "ends: a transaction does not see its own store");
                    tx.store(&vars[1], own + 1)?;
                    tx.load(&vars[0])
                });
            }
            _ => {
                let _ = run(|tx| {
                    let a = tx.load(&vars[1])?;
                    check(tx.load(&vars[1])? == a, "ends: a repeated load differs");
                    Ok(())
                });
            }
        }
    });
}

/// A value whose destructor calls a function.
struct OnDrop(Option<Box<dyn FnOnce() + Send + Sync>>);

impl Drop for OnDrop {
    fn drop(&mut self) {
        if let Some(f) = self.0.take() {
            f();
        }
    }
}

/// A node with nothing in it but kovan's header.
#[repr(C)]
struct Filler(RetiredNode);

fn filler() -> *mut Filler {
    alloc_node(Filler(RetiredNode::new()))
}

/// A commit inside which kovan drops a value. `t1` stores to `holder`, whose value has the
/// destructor `dropped`, and the retire inside that commit frees the value: `t1` first retires
/// 63 nodes of its own, so the value is the 64th of a batch, which kovan submits at once, and
/// the 64 are newer than `t1`'s section, so kovan has nobody to wait for. `t2` stored the value
/// and made the nodes; `beside` is what it does once the destructor runs. `t1`'s commit is
/// answered as `run` does, or `Err` when it panicked.
fn drop_in_a_commit(
    holder: &'static TVar<OnDrop>,
    dropped: impl FnOnce() + Send + Sync + 'static,
    beside: impl FnOnce() + Send,
) -> thread::Result<Result<(), StmError>> {
    let dropping: &'static AtomicBool = Box::leak(Box::new(AtomicBool::new(false)));
    let (inside, ready) = (AtomicBool::new(false), AtomicBool::new(false));
    let fillers = Mutex::new(Vec::new());
    thread::scope(|s| {
        let commit = s.spawn(|| {
            trace::thread("t1");
            let stored = catch_unwind(AssertUnwindSafe(|| {
                run(|tx| {
                    inside.store(true, Ordering::Release);
                    wait(&ready);
                    for node in fillers.lock().expect("no thread panicked").drain(..) {
                        // SAFETY: the node came from `alloc_node`, and nothing else has it.
                        unsafe { retire_node(node as *mut Filler) };
                    }
                    check(
                        !dropping.load(Ordering::Acquire),
                        "the value was dropped before the commit",
                    );
                    tx.store(holder, OnDrop(None))
                })
            }));
            check(
                dropping.swap(true, Ordering::AcqRel),
                "the value was not dropped inside the commit",
            );
            stored
        });
        s.spawn(|| {
            trace::thread("t2");
            wait(&inside);
            // A thread's first retire advances kovan's epoch: what is made after it is newer
            // than the section `t1` is in.
            // SAFETY: a fresh node, which nothing else has.
            unsafe { retire_node(filler()) };
            let mut dropped = Some(dropped);
            let _ = run(|tx| {
                let dropped = dropped.take();
                let value = OnDrop(Some(Box::new(move || {
                    dropping.store(true, Ordering::Release);
                    dropped.expect("the first attempt commits")();
                })));
                tx.store(holder, value)
            });
            let guard = kovan::pin();
            *fillers.lock().expect("no thread panicked") =
                (0..63).map(|_| filler() as usize).collect();
            drop(guard);
            ready.store(true, Ordering::Release);
            wait(dropping);
            beside();
        });
        commit.join().expect("its panic is caught")
    })
}

/// Transactions inside transactions, on variables the outer ones do not touch. `t1`'s commit
/// runs a destructor that runs transactions. Meanwhile `t3` starts transactions inside a
/// closure, on a variable of its own, and `t2` reads.
fn inner() {
    static DROPPING: AtomicBool = AtomicBool::new(false);
    let holder: &'static TVar<OnDrop> = Box::leak(Box::new(TVar::new(OnDrop(None))));
    let count: &'static TVar<i64> = Box::leak(Box::new(TVar::new(0)));
    let own = TVar::new(0i64);
    let add_six = || {
        DROPPING.store(true, Ordering::Release);
        for _ in 0..6 {
            inside("Destructor");
            let _ = run(|tx| {
                let n = tx.load(count)?;
                tx.store(count, n + 1)
            });
        }
    };
    thread::scope(|s| {
        s.spawn(|| {
            trace::thread("t3");
            wait(&DROPPING);
            for _ in 0..6 {
                let _ = run(|tx| {
                    let n = tx.load(count)?;
                    inside("Nest");
                    let _ = run(|tx| {
                        let m = tx.load(&own)?;
                        tx.store(&own, m + 1)
                    });
                    tx.store(count, n + 1)
                });
            }
        });
        let stored = drop_in_a_commit(holder, add_six, || {
            for _ in 0..12 {
                let _ = run(|tx| tx.load(count));
            }
        });
        check(matches!(stored, Ok(Ok(()))), "inner: the commit failed");
    });
    let total = run(|tx| tx.load(count));
    check(matches!(total, Ok(12)), "inner: an addition was lost");
}

fn main() {
    let mut args = std::env::args().skip(1);
    let (Some(scenario), Some(dir), Some(seed)) = (args.next(), args.next(), args.next()) else {
        eprintln!("usage: kovan-stm-autospec-harness <scenario> <directory> <seed>");
        std::process::exit(2);
    };
    trace::init(seed.parse().expect("the seed is a number"));
    std::panic::set_hook(Box::new(|info| {
        if !info.to_string().contains(" panics") {
            eprintln!("{info}");
        }
    }));
    match scenario.as_str() {
        "transfer" => transfer(),
        "skew" => skew(),
        "overlap" => overlap(),
        "ends" => ends(),
        "inner" => inner(),
        "blocked" => findings::blocked(),
        "panics" => findings::panics(),
        "engines" => findings::engines(),
        "undone" => findings::undone(),
        other => {
            eprintln!("no scenario {other}");
            std::process::exit(2);
        }
    }
    trace::dump(&dir).expect("the trace could not be written");
    if WRONG.load(Ordering::Relaxed) {
        std::process::exit(3);
    }
}
