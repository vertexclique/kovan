//! Whole commits under shuttle: the programs of `proofs/tla/mvcc/MC_Mvcc.tla` on a
//! `KovanMVCC`, each transaction on a thread of its own.
//!
//! The crate takes no blocking lock, and every atomic of its own, of the maps and of kovan
//! is shuttle's under the `shuttle` feature: shuttle places a change of thread at each load
//! and store of a commit.
//!
//! # What is checked
//!
//! After every execution:
//!
//! - the history has a serial order (`support::serial`): every read answered its snapshot,
//!   two writers of a key did not overlap, and nobody committed a key a Serializable
//!   transaction read between its two timestamps (`SnapshotRead`, `FirstCommitterWins`,
//!   `SerialReads`);
//! - every write was made under its key's lock, above every record, the primary first
//!   (`support::stage`: `HolderWrites`, `AddsNewest`, `PrimaryHeld`);
//! - a commit that failed names a key another transaction of the program writes
//!   (`RefusedForCause`);
//! - of the transactions that write, one commits (`OneCommits`);
//! - nothing is left: no lock, no data without its record, both registries empty (`NoLeak`).
//!
//! A read that meets a lock it has to wait for yields to shuttle and tries again, so a call
//! that does not end runs into the step limit (`CommitEnds`, `ReadersEnd`).
//!
//! # Replaying a failure
//!
//! On failure shuttle prints the schedule. A transaction's id is random and decides where
//! its registry entry lies, so a replay of that schedule may take other steps: run the test
//! again with `SHUTTLE_COMMIT_RUNS` raised when it does.

#![cfg(feature = "shuttle")]

mod support;

use kovan_mvcc::{
    BackoffAction, BackoffStrategy, IsolationLevel, KovanMVCC, LocalTimestampOracle, MvccError,
    Storage, TimestampOracle,
};
use shuttle::scheduler::{PctScheduler, RandomScheduler};
use std::sync::Arc;
use support::serial::{Did, serial};
use support::stage::Stage;
use support::{Acting, seed};

use IsolationLevel::{ReadCommitted, RepeatableRead, Serializable};

const X: &[u8] = b"x";
const Y: &[u8] = b"y";
const Z: &[u8] = b"z";

/// A read that has to wait lets the holder run.
struct Waits;

impl BackoffStrategy for Waits {
    fn backoff(&self, _attempt: u32) -> BackoffAction {
        shuttle::thread::yield_now();
        BackoffAction::Retry
    }
}

/// One transaction of a program: its reads, then its writes, then its commit.
struct Plan {
    level: IsolationLevel,
    reads: &'static [&'static [u8]],
    writes: &'static [&'static [u8]],
}

const fn plan(
    level: IsolationLevel,
    reads: &'static [&'static [u8]],
    writes: &'static [&'static [u8]],
) -> Plan {
    Plan {
        level,
        reads,
        writes,
    }
}

type Program = [Plan];

/// The error names a key that another transaction of the program writes.
fn has_cause(program: &Program, at: usize, error: &MvccError) -> bool {
    let written_by_another = |key: &[u8]| {
        program
            .iter()
            .enumerate()
            .any(|(other, plan)| other != at && plan.writes.contains(&key))
    };
    let own = &program[at];
    match error {
        MvccError::WriteConflict { key, .. } | MvccError::LockConflict { key, .. } => {
            own.writes.contains(&key.as_slice()) && written_by_another(key)
        }
        MvccError::SerializationFailure { key, .. } => {
            own.level == Serializable
                && own.reads.contains(&key.as_slice())
                && written_by_another(key)
        }
        _ => false,
    }
}

/// Runs the program once, with a thread that collects below the watermark if `collected`.
fn run(program: &'static Program, collected: bool) {
    let stage = Stage::new();
    let mut db = stage.db();
    db.set_backoff(Arc::new(Waits));
    let db = Arc::new(db);
    let mut history = vec![seed(&db, &[X, Y, Z])];

    let collector = collected.then(|| {
        let (db, storage) = (db.clone(), stage.clone());
        shuttle::thread::spawn(move || {
            for _ in 0..2 {
                let watermark = db.gc_watermark();
                for key in [X, Y, Z] {
                    storage.gc_writes(key, watermark);
                    storage.gc_data(key, watermark);
                }
            }
        })
    });
    let threads: Vec<_> = program
        .iter()
        .map(|plan| {
            let db = db.clone();
            shuttle::thread::spawn(move || {
                let mut txn = Acting::begin(&db, plan.level);
                for key in plan.reads {
                    // Read twice: the snapshot holds while others commit.
                    txn.read(key);
                    txn.read(key);
                }
                for key in plan.writes {
                    txn.write(key);
                }
                txn.commit()
            })
        })
        .collect();

    let mut committed = 0;
    for (at, thread) in threads.into_iter().enumerate() {
        let (answer, did): (Result<u64, MvccError>, Did) =
            thread.join().expect("a transaction panicked");
        match &answer {
            Ok(_) => committed += usize::from(!program[at].writes.is_empty()),
            Err(error) => assert!(
                has_cause(program, at, error),
                "transaction {at} failed for nothing another one does: {error}"
            ),
        }
        history.push(did);
    }
    if let Some(collector) = collector {
        collector.join().expect("the collector panicked");
    }
    serial(&history).unwrap_or_else(|broken| panic!("{broken}\n{history:#?}"));
    assert!(
        committed > 0 || program.iter().all(|plan| plan.writes.is_empty()),
        "every transaction that writes failed: {history:#?}"
    );
    stage.finish(&[&db]);
    drop(db);
    drop(stage);
    kovan::flush();
}

/// A call that does not end is a failure: far more steps than any run of these programs.
const STEPS: usize = 500_000;

/// The number of runs of each scheduler: `SHUTTLE_COMMIT_RUNS`, or 5,000. With `recycle` a
/// shuttle build keeps what each execution leaves in its depots, measured at about 185 KB an
/// execution of these programs: 5,000 runs of the two schedulers stay under 2 GB a test.
fn runs() -> usize {
    std::env::var("SHUTTLE_COMMIT_RUNS")
        .ok()
        .and_then(|runs| runs.parse().ok())
        .unwrap_or(5_000)
}

/// The program under random schedules, and under schedules with few changes of thread at
/// chosen steps, which reach the long stops a random one almost never makes.
fn explore(work: impl Fn() + Send + Sync + 'static) {
    let work = Arc::new(work);
    let mut config = shuttle::Config::new();
    config.max_steps = shuttle::MaxSteps::FailAfter(STEPS);
    let random = work.clone();
    shuttle::Runner::new(RandomScheduler::new(runs()), config.clone()).run(move || random());
    shuttle::Runner::new(PctScheduler::new(3, runs()), config).run(move || work());
}

macro_rules! programs {
    ($($(#[$doc:meta])* $name:ident $([$collected:ident])?: $($plan:expr),+;)+) => {
        $(
            $(#[$doc])*
            #[test]
            fn $name() {
                static PROGRAM: &Program = &[$($plan),+];
                explore(|| run(PROGRAM, programs!(@collected $($collected)?)));
            }
        )+
    };
    (@collected) => {
        false
    };
    (@collected collected) => {
        true
    };
}

programs! {
    /// The write skew: each reads the key the other writes.
    skew:
        plan(Serializable, &[X], &[Y]),
        plan(Serializable, &[Y], &[X]);

    /// The write skew of three: each reads the key the next one writes.
    ring:
        plan(Serializable, &[X], &[Y]),
        plan(Serializable, &[Y], &[Z]),
        plan(Serializable, &[Z], &[X]);

    /// The levels mixed: a Serializable transaction that reads the key a ReadCommitted one
    /// writes, and a Serializable reader of what both write.
    mixed:
        plan(Serializable, &[X], &[Y]),
        plan(ReadCommitted, &[], &[X]),
        plan(Serializable, &[X, Y], &[]);

    /// A writer of two keys, and a Serializable transaction that reads the first and writes
    /// the second: they meet in a prewrite and in a validation.
    tangled:
        plan(RepeatableRead, &[], &[X, Y]),
        plan(Serializable, &[X], &[Y]);

    /// The same between two Serializable transactions, and a third that writes the key
    /// both read.
    tangled_three:
        plan(Serializable, &[Z], &[X, Y]),
        plan(Serializable, &[X, Z], &[Y]),
        plan(ReadCommitted, &[], &[Z]);

    /// Serializable transactions that read what they write, and one that only writes.
    own:
        plan(Serializable, &[X], &[X]),
        plan(Serializable, &[X], &[X, Y]),
        plan(Serializable, &[], &[Y, X]);

    /// Two read-modify-writes of one key, and a ReadCommitted one of another key from it.
    lost_update:
        plan(RepeatableRead, &[X], &[X]),
        plan(RepeatableRead, &[X], &[X]),
        plan(ReadCommitted, &[X, Y], &[Y]);

    /// Three writers of one key, each with a key of its own beside it: a key has one lock
    /// holder at a time.
    one_lock_holder:
        plan(RepeatableRead, &[], &[X]),
        plan(RepeatableRead, &[], &[X, Y]),
        plan(ReadCommitted, &[], &[Z, X]);

    /// A chain of failures: the first reads what the second writes, the second what the
    /// third writes.
    chain:
        plan(Serializable, &[X], &[Z]),
        plan(Serializable, &[Y], &[X]),
        plan(RepeatableRead, &[], &[Y]);

    /// A Serializable transaction that reads a key two writers commit one after the other,
    /// beside collections below the watermark.
    behind [collected]:
        plan(Serializable, &[X], &[Y]),
        plan(RepeatableRead, &[], &[X]),
        plan(RepeatableRead, &[], &[X]);

    /// Readers at each level beside a writer of both keys and collections.
    readers [collected]:
        plan(RepeatableRead, &[], &[X, Y]),
        plan(RepeatableRead, &[Y, X], &[]),
        plan(ReadCommitted, &[X, Y], &[]);
}

/// `TsIncreasing`: no timestamp is answered twice, and a thread's own grow.
#[test]
fn timestamps_are_unique_and_grow() {
    explore(|| {
        let oracle = Arc::new(LocalTimestampOracle::new());
        let threads: Vec<_> = (0..3)
            .map(|_| {
                let oracle = oracle.clone();
                shuttle::thread::spawn(move || [(); 3].map(|()| oracle.get_timestamp()))
            })
            .collect();
        let mut all = Vec::new();
        for thread in threads {
            let taken = thread.join().expect("a thread panicked");
            assert!(taken.is_sorted_by(|a, b| a < b), "{taken:?}");
            all.extend(taken);
        }
        all.sort_unstable();
        assert!(all.windows(2).all(|pair| pair[0] != pair[1]), "{all:?}");
        assert!(all.iter().all(|ts| *ts != 0 && *ts != u64::MAX));
    });
}

/// `WatermarkSound`: a watermark is at or below the `start_ts` of every transaction that is
/// open when it is answered, of one that begins while the registry is walked too.
#[test]
fn a_watermark_stays_below_a_transaction_that_begins_beside_it() {
    explore(|| {
        let db = Arc::new(KovanMVCC::new());
        let beginning: Vec<_> = (0..3)
            .map(|_| {
                let db = db.clone();
                shuttle::thread::spawn(move || db.begin())
            })
            .collect();
        let watermarks = [db.gc_watermark(), db.gc_watermark()];
        let open: Vec<_> = beginning
            .into_iter()
            .map(|thread| thread.join().expect("a begin panicked"))
            .collect();
        for txn in &open {
            assert!(
                watermarks
                    .iter()
                    .all(|watermark| *watermark <= txn.start_ts()),
                "watermarks {watermarks:?} and an open transaction of {}",
                txn.start_ts()
            );
        }
        assert_eq!(
            db.gc_watermark(),
            open.iter().map(|txn| txn.start_ts()).min().unwrap_or(0)
        );
        drop(open);
        assert!(db.active_txns().is_empty());
        drop(db);
        kovan::flush();
    });
}

/// `TsIncreasing` through a database: begins and commits on three threads.
#[test]
fn transactions_take_their_timestamps_in_order() {
    explore(|| {
        let db = Arc::new(KovanMVCC::new());
        let threads: Vec<_> = [X, Y, Z]
            .into_iter()
            .map(|key| {
                let db = db.clone();
                shuttle::thread::spawn(move || {
                    let mut txn = db.begin();
                    let start_ts = txn.start_ts();
                    txn.write(key, key.to_vec()).expect("a write is buffered");
                    let commit_ts = txn.commit().expect("nobody else writes the key");
                    assert!(commit_ts > start_ts);
                    assert!(db.begin().start_ts() > commit_ts);
                    [start_ts, commit_ts]
                })
            })
            .collect();
        let mut all: Vec<u64> = threads
            .into_iter()
            .flat_map(|thread| thread.join().expect("a transaction panicked"))
            .collect();
        all.sort_unstable();
        assert!(all.windows(2).all(|pair| pair[0] != pair[1]), "{all:?}");
        assert!(db.active_txns().is_empty() && db.inflight_writes().is_empty());
        drop(db);
        kovan::flush();
    });
}
