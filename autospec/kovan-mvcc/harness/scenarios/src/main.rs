//! Scenarios for the trace validation of kovan-mvcc (`autospec/kovan-mvcc/`).
//!
//! `kovan-mvcc-autospec-harness <scenario> <directory>` runs one scenario against the
//! instrumented copy of kovan-mvcc and writes each thread's events to
//! `<directory>/<thread>.ndjson`. The main thread's one event, `Final`, is the whole state, read
//! once every other thread has ended.
//!
//! The instrumented copy records every step inside the crate's calls. The harness records what
//! only a caller knows: what a read answered (`Got`), a draw of its own from the oracle, the
//! apply of external-apply mode, the call and the answer of `safe_read_ts`.
//!
//! A value is the `start_ts` of the transaction that wrote it, as text, so that an answer names
//! the version it came from.

mod turns;

use kovan_mvcc::autospec::{self as trace, K, X};
use kovan_mvcc::{
    BackoffAction, BackoffStrategy, IsolationLevel, KovanMVCC, LocalTimestampOracle, LockInfo,
    LockTable, LockType, MvccError, TimestampOracle, Txn,
};
use std::cell::Cell;
use std::fmt::Write as _;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use IsolationLevel::{ReadCommitted, RepeatableRead, Serializable};

const KEYS: [&str; 3] = ["a", "b", "c"];

type Body<'a> = Box<dyn FnOnce() + Send + 'a>;

/// Runs the threads, each under its name, from one starting point.
fn run(threads: Vec<(&str, Body<'_>)>) {
    let (n, ready) = (threads.len(), AtomicUsize::new(0));
    std::thread::scope(|s| {
        for (name, body) in threads {
            let ready = &ready;
            s.spawn(move || {
                trace::thread(name);
                ready.fetch_add(1, Ordering::AcqRel);
                while ready.load(Ordering::Acquire) < n {
                    std::hint::spin_loop();
                }
                body();
                trace::finish();
            });
        }
    });
}

/// Waits until `count` is at least `n`: how one thread of a scenario follows another.
fn wait_for(count: &AtomicUsize, n: usize) {
    while count.load(Ordering::Acquire) < n {
        std::thread::yield_now();
    }
}

// ---------------------------------------------------------------- one transaction's calls

/// Reads a key the transaction has not written, and records what the read answered.
fn read(txn: &Txn, key: &str) {
    let answer = txn.read(key);
    let val: u64 = match &answer {
        Ok(Some(v)) => std::str::from_utf8(v)
            .expect("text")
            .parse()
            .expect("a start_ts"),
        _ => 0,
    };
    trace::op(
        "Got",
        format_args!(
            "{}{},\"err\":\"{}\",\"val\":{val}",
            X(txn.txn_id()),
            K(key.as_bytes()),
            trace::error(&answer)
        ),
    );
}

fn write(txn: &mut Txn, key: &str) {
    let value = txn.start_ts().to_string().into_bytes();
    txn.write(key, value).expect("a write is buffered");
}

/// One transaction: `ops` is a list of `r<key>`, `w<key>`, `d<key>`, ended by `!` to drop it
/// instead of committing it.
fn transaction(mvcc: &KovanMVCC, level: IsolationLevel, ops: &str) -> Result<u64, MvccError> {
    let mut txn = mvcc.begin_with_isolation(level);
    for op in ops.split(' ') {
        match op.split_at(1) {
            ("r", key) => read(&txn, key),
            ("w", key) => write(&mut txn, key),
            ("d", key) => txn.delete(key).expect("a delete is buffered"),
            ("o", key) => drop(txn.read(key)), // its own write
            _ => return Ok(0),
        }
    }
    txn.commit()
}

// ---------------------------------------------------------------- an embedder's calls

/// Registers a writer in flight: its first write intent.
fn register(mvcc: &KovanMVCC, txn: &Txn) {
    mvcc.inflight_writes()
        .register(txn.txn_id(), txn.start_ts());
}

/// External apply: makes a commit's effects visible in the embedder's own store, then marks it.
fn apply(mvcc: &KovanMVCC, id: u128, store: &Mutex<Vec<u64>>, at: u64) {
    let start = trace::now();
    store.lock().expect("the store").push(at);
    trace::emit("ApApply", start, trace::now(), format_args!("{}", X(id)));
    mvcc.mark_txn_applied(id);
}

/// The horizon a transaction may read the embedder's store at.
fn horizon(mvcc: &KovanMVCC, txn: &Txn) -> u64 {
    let id = txn.txn_id();
    trace::asks_for(id);
    trace::op("OpHorizon", format_args!("{}", X(id)));
    let now = if txn.isolation_level() == ReadCommitted {
        let start = trace::now();
        let ts = mvcc.ts_oracle().get_timestamp();
        trace::emit(
            "Ts",
            start,
            trace::now(),
            format_args!("{},\"ts\":{ts}", X(id)),
        );
        ts
    } else {
        txn.start_ts()
    };
    let horizon = mvcc.safe_read_ts(now);
    trace::op("Horizon", format_args!("{},\"hz\":{horizon}", X(id)));
    horizon
}

/// Collects every key below a watermark.
fn collect_below(mvcc: &KovanMVCC, watermark: u64) {
    for key in KEYS {
        mvcc.storage().gc_writes(key.as_bytes(), watermark);
        mvcc.storage().gc_data(key.as_bytes(), watermark);
    }
}

// ---------------------------------------------------------------- the last event

/// Records the whole state of the instance, once every other thread has ended. `max_age` is what
/// the run's collector gave `min_active_ts_bounded`, -1 when it took `gc_watermark`.
fn last(mvcc: &KovanMVCC, external: bool, max_age: i64) {
    // Not traced: this thread has no name yet.
    let watermark = mvcc.gc_watermark();
    let ts = mvcc.ts_oracle().get_timestamp();
    let mut keys = String::new();
    for (i, key) in KEYS.iter().enumerate() {
        let key = key.as_bytes();
        let (mut recs, mut data) = (String::new(), String::new());
        let mut below = Some(u64::MAX);
        while let Some((at, info)) = below.and_then(|b| mvcc.storage().get_latest_write(key, b)) {
            let comma = if recs.is_empty() { "" } else { "," };
            let kind = trace::kind(info.kind);
            let _ = write!(recs, "{comma}[{at},{},\"{kind}\"]", info.start_ts);
            below = at.checked_sub(1);
        }
        for start in 1..ts {
            if let Some(value) = mvcc.storage().get_data(key, start) {
                assert_eq!(*value, start.to_string().into_bytes());
                let _ = write!(data, "{}{start}", if data.is_empty() { "" } else { "," });
            }
        }
        let holder = mvcc.storage().get_lock(key).map_or(0, |l| l.txn_id);
        let _ = write!(
            keys,
            "{}\"{}\":{{\"lock\":\"{holder:x}\",\"recs\":[{recs}],\"data\":[{data}]}}",
            if i == 0 { "" } else { "," },
            KEYS[i]
        );
    }
    let entries = |of: Vec<(u128, u64)>| {
        let texts: Vec<_> = of.iter().map(|(t, ts)| format!("\"{t:x}\":{ts}")).collect();
        texts.join(",")
    };
    trace::thread("main");
    trace::op(
        "Final",
        format_args!(
            ",\"external\":{external},\"max_age\":{max_age},\"state\":{{{keys}}},\"active\":{{{}}},\"inflight\":{{{}}},\
             \"watermark\":{watermark},\"ts\":{ts},\"free\":{}",
            entries(mvcc.active_txns().autospec_entries()),
            entries(mvcc.inflight_writes().autospec_entries()),
            mvcc.autospec_mutex_free()
        ),
    );
    trace::finish();
}

/// Gives up at its third look, so that a read that is refused is common.
struct Impatient;
impl BackoffStrategy for Impatient {
    fn backoff(&self, attempt: u32) -> BackoffAction {
        match attempt {
            0 => BackoffAction::Retry,
            1 => BackoffAction::Yield,
            _ => BackoffAction::Abort,
        }
    }
}

// ---------------------------------------------------------------- the scenarios

/// Runs each thread's list of transactions, over and over, `n` transactions a thread.
fn programs(mvcc: &KovanMVCC, n: usize, threads: &[(&'static str, &[(IsolationLevel, &str)])]) {
    run(threads
        .iter()
        .map(|&(name, list)| {
            let body: Body<'_> = Box::new(move || {
                for i in 0..n {
                    let (level, ops) = list[i % list.len()];
                    let _ = transaction(mvcc, level, ops);
                }
            });
            (name, body)
        })
        .collect());
}

/// Snapshot isolation: three threads read two of three accounts and write both back.
fn transfer() {
    let mvcc = KovanMVCC::new();
    let rr = RepeatableRead;
    programs(
        &mvcc,
        8,
        &[
            ("w1", &[(rr, "ra rb wa wb"), (rr, "rb rc wc wb")]),
            ("w2", &[(rr, "rb rc wb wc"), (rr, "rc ra wa wc")]),
            ("w3", &[(rr, "rc ra wc wa"), (rr, "ra rb wb wa")]),
        ],
    );
    last(&mvcc, false, -1);
}

/// Every transaction Serializable: write skew, blind writes, readers of both keys.
fn skew() {
    let mvcc = KovanMVCC::new();
    let ser = Serializable;
    programs(
        &mvcc,
        8,
        &[
            ("s1", &[(ser, "ra rb wa"), (ser, "ra rb")]),
            ("s2", &[(ser, "ra rb wb"), (ser, "wa wb")]),
            (
                "s3",
                &[(ser, "rb ra wa oa"), (ser, "rb wc da"), (ser, "rc ra")],
            ),
        ],
    );
    last(&mvcc, false, -1);
}

/// The three levels together, with deletes, dropped transactions, reads that give up, and
/// (without external apply) in-flight registrations: one writer's, and one of a transaction that
/// writes nothing.
fn levels() {
    let mut mvcc = KovanMVCC::new();
    mvcc.set_backoff(Arc::new(Impatient));
    let mvcc = &mvcc;
    let registered = |ops: &[&str]| {
        for ops in ops {
            let mut txn = mvcc.begin_with_isolation(RepeatableRead);
            register(mvcc, &txn);
            for key in ops.split_terminator(' ') {
                write(&mut txn, key);
            }
            let _ = txn.commit();
        }
    };
    let list = |n: usize, list: &'static [(IsolationLevel, &'static str)]| -> Body<'_> {
        Box::new(move || {
            for i in 0..n {
                let (level, ops) = list[i % list.len()];
                let _ = transaction(mvcc, level, ops);
            }
        })
    };
    run(vec![
        (
            "rc",
            list(
                7,
                &[(ReadCommitted, "ra wa rb"), (ReadCommitted, "rb rc ra")],
            ),
        ),
        (
            "rr",
            list(
                6,
                &[(RepeatableRead, "wb da wc"), (RepeatableRead, "wa wb !")],
            ),
        ),
        (
            "ser",
            list(6, &[(Serializable, "ra wb"), (Serializable, "rb ra wc")]),
        ),
        (
            "reg",
            Box::new(move || registered(&["a c", "", "b", "c a"])),
        ),
    ]);
    last(mvcc, false, -1);
}

/// Two writers make versions, a reader keeps its snapshot across several collections, and a
/// collector takes watermarks and collects every key.
fn collect() {
    let mvcc = &KovanMVCC::new();
    let (rounds, over) = (&AtomicUsize::new(0), &AtomicUsize::new(0));
    let writer = |ops: &'static [&'static str]| -> Body<'_> {
        Box::new(move || {
            for i in 0..8 {
                let _ = transaction(mvcc, RepeatableRead, ops[i % ops.len()]);
            }
            over.fetch_add(1, Ordering::AcqRel);
        })
    };
    run(vec![
        ("w1", writer(&["wa", "wa wb", "da"])),
        ("w2", writer(&["wb", "wc wa !", "rc wc"])),
        (
            "old",
            Box::new(move || {
                for _ in 0..3 {
                    let txn = mvcc.begin_with_isolation(RepeatableRead);
                    for key in ["a", "b", "a"] {
                        let seen = rounds.load(Ordering::Acquire);
                        read(&txn, key);
                        if over.load(Ordering::Acquire) < 2 {
                            wait_for(rounds, seen + 1);
                        }
                    }
                    drop(txn);
                }
                over.fetch_add(1, Ordering::AcqRel);
            }),
        ),
        (
            "gc",
            Box::new(move || {
                // One round after everything has ended, and as many as it takes before.
                loop {
                    let last = over.load(Ordering::Acquire) == 3;
                    collect_below(mvcc, mvcc.gc_watermark());
                    rounds.fetch_add(1, Ordering::AcqRel);
                    if last {
                        break;
                    }
                }
            }),
        ),
    ]);
    last(mvcc, false, -1);
}

/// External apply: writers register in flight, commit, apply in a store of the embedder's, and
/// are marked; readers ask for the horizon they may read at. One writer stays in flight until a
/// reader that began after it was answered: the reader waits in vain and is pinned below it.
fn external() {
    let mut mvcc = KovanMVCC::new();
    mvcc.set_external_apply(true);
    let mvcc = &mvcc;
    let store = &Mutex::new(Vec::new());
    let (stays, answered) = (&AtomicUsize::new(0), &AtomicUsize::new(0));
    let write_out = |ops: &str| {
        let mut txn = mvcc.begin_with_isolation(RepeatableRead);
        let id = txn.txn_id();
        register(mvcc, &txn);
        for op in ops.split(' ') {
            match op {
                "!" => return,
                "..." => {
                    stays.store(1, Ordering::Release);
                    wait_for(answered, 1);
                }
                key => write(&mut txn, key),
            }
        }
        if let Ok(at) = txn.commit() {
            apply(mvcc, id, store, at);
        }
    };
    let ask = |level: IsolationLevel| {
        let txn = mvcc.begin_with_isolation(level);
        horizon(mvcc, &txn);
        let _ = txn.commit();
    };
    let writer = |list: &'static [&'static str]| -> Body<'_> {
        Box::new(move || list.iter().for_each(|ops| write_out(ops)))
    };
    let reader = |list: &'static [IsolationLevel]| -> Body<'_> {
        Box::new(move || list.iter().for_each(|level| ask(*level)))
    };
    run(vec![
        ("w1", writer(&["a", "b a", "a !", "c", "a b", "b"])),
        ("w2", writer(&["b", "c ...", "c b", "a"])),
        (
            "r1",
            reader(&[RepeatableRead, ReadCommitted, RepeatableRead]),
        ),
        ("r2", reader(&[ReadCommitted, RepeatableRead])),
        (
            "r3",
            Box::new(move || {
                wait_for(stays, 1);
                ask(RepeatableRead);
                answered.store(1, Ordering::Release);
            }),
        ),
    ]);
    last(mvcc, true, -1);
}

/// What the oracle does with the calling thread's next call.
#[derive(Clone, Copy)]
enum Next {
    Answers,
    /// It cannot answer, and says so by a panic: `get_timestamp` has no error to answer.
    Panics,
    /// The timestamp is taken, and the answer arrives only at the given turn (`turns.rs`).
    AnswersAt(usize),
    /// The same, or after a while when that turn does not come.
    AnswersBy(usize),
}
thread_local! {
    static NEXT: Cell<Next> = const { Cell::new(Next::Answers) };
}
fn oracle_next(next: Next) {
    NEXT.with(|n| n.set(next));
}

/// An oracle as one behind a network may behave.
struct Remote(LocalTimestampOracle);
impl TimestampOracle for Remote {
    fn get_timestamp(&self) -> u64 {
        match NEXT.with(|n| n.replace(Next::Answers)) {
            Next::Answers => self.0.get_timestamp(),
            Next::Panics => panic!("no timestamp"),
            Next::AnswersAt(turn) => {
                let ts = self.0.get_timestamp();
                turns::pass();
                turns::await_turn(turn);
                ts
            }
            Next::AnswersBy(turn) => {
                let ts = self.0.get_timestamp();
                turns::pass();
                turns::await_turn_a_while(turn);
                ts
            }
        }
    }
}

/// The oracle panics in a begin, a read and a commit of one thread, while two others go on.
fn unwind() {
    std::panic::set_hook(Box::new(|_| {}));
    let mut mvcc = KovanMVCC::with_oracle(Arc::new(Remote(LocalTimestampOracle::new())));
    mvcc.set_backoff(Arc::new(Impatient));
    let mvcc = &mvcc;
    let fails = |call: &dyn Fn()| {
        assert!(catch_unwind(AssertUnwindSafe(call)).is_err());
    };
    run(vec![
        (
            "p",
            Box::new(move || {
                let _ = transaction(mvcc, RepeatableRead, "wa wb");
                fails(&|| {
                    oracle_next(Next::Panics);
                    let _ = mvcc.begin();
                });
                fails(&|| {
                    let mut txn = mvcc.begin();
                    write(&mut txn, "c");
                    oracle_next(Next::Panics);
                    let _ = txn.read("a");
                });
                // The commit may fail before it asks for its timestamp: a rival holds a lock.
                loop {
                    let mut txn = mvcc.begin_with_isolation(Serializable);
                    write(&mut txn, "b");
                    write(&mut txn, "a");
                    oracle_next(Next::Panics);
                    if catch_unwind(AssertUnwindSafe(|| txn.commit())).is_err() {
                        break;
                    }
                    oracle_next(Next::Answers);
                }
                let _ = transaction(mvcc, RepeatableRead, "wc");
            }),
        ),
        (
            "w1",
            Box::new(move || {
                for ops in ["ra wa", "wc wb", "rb rc", "ra wa", "wb"] {
                    let _ = transaction(mvcc, RepeatableRead, ops);
                }
            }),
        ),
        (
            "s1",
            Box::new(move || {
                for ops in ["ra rc wc", "rc wc", "rb wa", "rc wc"] {
                    let _ = transaction(mvcc, Serializable, ops);
                }
            }),
        ),
    ]);
    last(mvcc, false, -1);
}

/// The lock table: two transactions with a thread each, and one that two threads serve, one of
/// which locks and unlocks while the other only locks. They go on until a holder has found the
/// lock of another transaction in the place of its own (finding D-6).
fn locks() {
    let table = &LockTable::new();
    let overwritten = &AtomicBool::new(false);
    let lock = |txn: u128| LockInfo {
        txn_id: txn,
        start_ts: txn as u64,
        primary_key: Arc::from(&b"a"[..]),
        lock_type: LockType::Put,
        short_value: None,
    };
    let goes_on = |i: &usize| *i < 40 || (*i < 5000 && !overwritten.load(Ordering::Relaxed));
    let holder = |txn: u128| -> Body<'_> {
        Box::new(move || {
            for i in (0..).take_while(goes_on) {
                let key = KEYS[i % 2].as_bytes();
                if table.try_lock(key, lock(txn)).is_ok() {
                    // Not traced: a lookup changes nothing.
                    if !table.is_locked_by(key, txn) {
                        overwritten.store(true, Ordering::Relaxed);
                    }
                    table.unlock(key);
                }
            }
        })
    };
    run(vec![
        ("l1", holder(1)),
        ("l2", holder(2)),
        ("l3", holder(3)),
        (
            "l4",
            Box::new(move || {
                for i in (0..).take_while(goes_on) {
                    let _ = table.try_lock(KEYS[i % 2].as_bytes(), lock(3));
                }
            }),
        ),
    ]);
    trace::thread("main");
    let at = |key: &str| table.get_lock(key.as_bytes()).map_or(0, |l| l.txn_id);
    trace::op(
        "Final",
        format_args!(
            ",\"locks\":{{\"a\":\"{:x}\",\"b\":\"{:x}\"}}",
            at("a"),
            at("b")
        ),
    );
    trace::finish();
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let [_, scenario, dir] = args.as_slice() else {
        eprintln!("usage: kovan-mvcc-autospec-harness <scenario> <directory>");
        std::process::exit(2);
    };
    trace::init();
    match scenario.as_str() {
        "transfer" => transfer(),
        "skew" => skew(),
        "levels" => levels(),
        "collect" => collect(),
        "external" => external(),
        "unwind" => unwind(),
        "locks" => locks(),
        "queued" => turns::queued(),
        "late" => turns::late(),
        "pinned" => turns::pinned(),
        "aged" => turns::aged(),
        other => {
            eprintln!("unknown scenario {other}");
            std::process::exit(2);
        }
    }
    trace::dump(dir).expect("the trace could not be written");
}
