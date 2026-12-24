//! Runs whose threads take turns, so that each reaches one interleaving for certain: two
//! Serializable commits at once (`queued`), and those of the findings D-3, D-4 and D-8
//! (`autospec/kovan-mvcc/confirmed-bugs.md`), whose recorded runs break the property the finding
//! names, as the model defines it (`spec/findings.sh`).

use super::*;
use std::time::{Duration, Instant};

static TURN: AtomicUsize = AtomicUsize::new(0);

/// Waits until it is turn `n`.
pub fn await_turn(n: usize) {
    wait_for(&TURN, n);
}
/// The same, for 50 milliseconds at most.
pub fn await_turn_a_while(n: usize) {
    let start = Instant::now();
    while TURN.load(Ordering::Acquire) < n && start.elapsed() < Duration::from_millis(50) {
        std::thread::yield_now();
    }
}
/// Ends the turn.
pub fn pass() {
    TURN.fetch_add(1, Ordering::AcqRel);
}

/// D-3: a writer at ReadCommitted has its `commit_ts`, and no record yet, while a Serializable
/// transaction that read the key validates and commits. A Serializable reader that began between
/// the two commits sees the first and not the second.
pub fn late() {
    let mvcc = &KovanMVCC::with_oracle(Arc::new(Remote(LocalTimestampOracle::new())));
    run(vec![
        (
            "t",
            Box::new(move || {
                let mut txn = mvcc.begin_with_isolation(Serializable);
                read(&txn, "a");
                write(&mut txn, "b");
                pass();
                await_turn(3);
                txn.commit()
                    .expect("its read of a is stale, and it commits");
                pass();
            }),
        ),
        (
            "u",
            Box::new(move || {
                await_turn(1);
                let mut txn = mvcc.begin_with_isolation(ReadCommitted);
                write(&mut txn, "a");
                oracle_next(Next::AnswersAt(4));
                txn.commit().expect("no rival");
                pass();
            }),
        ),
        (
            "r",
            Box::new(move || {
                await_turn(2);
                let txn = mvcc.begin_with_isolation(Serializable);
                pass();
                await_turn(5);
                read(&txn, "a");
                read(&txn, "b");
                txn.commit().expect("a reader");
            }),
        ),
    ]);
    last(mvcc, false, -1);
}

/// Write skew, for certain: each of two Serializable transactions reads the key the other writes,
/// and the second commits while the first has the mutex and waits for its timestamp. The mutex
/// makes the second wait, find the first's commit and roll back.
pub fn queued() {
    let mvcc = &KovanMVCC::with_oracle(Arc::new(Remote(LocalTimestampOracle::new())));
    run(vec![
        (
            "s1",
            Box::new(move || {
                let mut txn = mvcc.begin_with_isolation(Serializable);
                read(&txn, "c");
                write(&mut txn, "b");
                await_turn(1);
                oracle_next(Next::AnswersBy(3));
                let _ = txn.commit();
            }),
        ),
        (
            "s2",
            Box::new(move || {
                let mut txn = mvcc.begin_with_isolation(Serializable);
                read(&txn, "b");
                write(&mut txn, "c");
                pass();
                await_turn(2);
                let _ = txn.commit();
                pass();
            }),
        ),
    ]);
    last(mvcc, false, -1);
}

/// D-4: external apply. A reader is pinned below a writer that has committed and is not applied
/// yet, and a collection removes the version the reader needs at its horizon.
pub fn pinned() {
    let mut mvcc = KovanMVCC::new();
    mvcc.set_external_apply(true);
    let mvcc = &mvcc;
    let store = &Mutex::new(Vec::new());
    let commit = |key: &str| {
        let mut txn = mvcc.begin_with_isolation(RepeatableRead);
        register(mvcc, &txn);
        write(&mut txn, key);
        (txn.txn_id(), txn.commit().expect("no rival"))
    };
    run(vec![
        (
            "w",
            Box::new(move || {
                let (id, at) = commit("a");
                apply(mvcc, id, store, at);
                let (id, at) = commit("a");
                pass();
                await_turn(3);
                apply(mvcc, id, store, at);
            }),
        ),
        (
            "r",
            Box::new(move || {
                await_turn(1);
                let txn = mvcc.begin_with_isolation(RepeatableRead);
                let at = horizon(mvcc, &txn);
                let there = || mvcc.storage().get_latest_commit(b"a", at).is_some();
                assert!(there());
                pass();
                await_turn(3);
                assert!(!there(), "its version is collected");
                txn.commit().expect("a reader");
            }),
        ),
        (
            "gc",
            Box::new(move || {
                await_turn(2);
                collect_below(mvcc, mvcc.gc_watermark());
                pass();
            }),
        ),
    ]);
    last(mvcc, true, -1);
}

/// D-8: the collector's watermark is `min_active_ts_bounded`, which leaves out a transaction
/// older than `MAX_AGE` that still reads.
pub fn aged() {
    const MAX_AGE: u64 = 2;
    let mvcc = &KovanMVCC::new();
    let put = || transaction(mvcc, RepeatableRead, "wa").expect("no rival");
    run(vec![
        (
            "w",
            Box::new(move || {
                put();
                pass();
                await_turn(2);
                put();
                put();
                pass();
            }),
        ),
        (
            "old",
            Box::new(move || {
                await_turn(1);
                let txn = mvcc.begin_with_isolation(RepeatableRead);
                pass();
                await_turn(4);
                read(&txn, "a");
            }),
        ),
        (
            "gc",
            Box::new(move || {
                await_turn(3);
                let start = trace::now();
                let now = mvcc.ts_oracle().get_timestamp();
                let end = trace::now();
                let least = mvcc.active_txns().min_active_ts_bounded(now, MAX_AGE);
                let watermark = least.map_or(now, |ts| ts.min(now));
                let bound = format_args!(",\"bound\":{now}");
                trace::walked("GcLoad", start, end, bound, "GcWalk", "");
                trace::op("GcMark", format_args!(",\"w\":{watermark}"));
                collect_below(mvcc, watermark);
                pass();
            }),
        ),
    ]);
    last(mvcc, false, MAX_AGE as i64);
}
