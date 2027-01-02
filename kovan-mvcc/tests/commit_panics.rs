//! A panic of the storage or of the oracle at each call of a commit, before the call and
//! after it: the panic goes on to the caller, and the transaction is whole or gone.
//!
//! `AllOrNothing` and `NoLeak` of `proofs/tla/mvcc/Mvcc.tla` with a transaction that may
//! panic (`MV_panic`, `MV_panic_skew`); the wrong rules are `panic_leaves_locks` and
//! `panic_rolls_back` there.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

mod support;

use kovan_mvcc::{IsolationLevel, KovanMVCC, LockInfo, LockType, Storage, Txn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use support::stage::{Call, Injected, Stage, after, after_call, before, before_call, inject};
use support::{seed, value_of};

const X: &[u8] = b"x";
const Y: &[u8] = b"y";
const Z: &[u8] = b"z";

/// A commit that a panic may strike.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Case {
    /// Two Puts and a Delete, with no validation.
    Plain,
    /// A Serializable commit whose validation passes.
    Validated,
    /// A Serializable commit that is refused: the panic can strike its rollback.
    Refused,
    /// A commit whose prewrite meets another's lock: the panic can strike its unlocking.
    Blocked,
}

struct Ready {
    txn: Txn,
    start_ts: u64,
    wrote: &'static [&'static [u8]],
    /// Whether the commit succeeds when nothing panics.
    commits: bool,
}

/// The lock of a transaction nobody knows, on `y`.
fn foreign() -> LockInfo {
    LockInfo {
        txn_id: 7,
        start_ts: 1,
        primary_key: Arc::from(Y),
        lock_type: LockType::Put,
        short_value: None,
    }
}

fn ready(case: Case, stage: &Stage, db: &KovanMVCC) -> Ready {
    seed(db, &[X, Y, Z]);
    let level = match case {
        Case::Plain | Case::Blocked => IsolationLevel::RepeatableRead,
        Case::Validated | Case::Refused => IsolationLevel::Serializable,
    };
    let mut txn = db.begin_with_isolation(level);
    let start_ts = txn.start_ts();
    txn.write(X, value_of(start_ts)).unwrap();
    txn.write(Y, value_of(start_ts)).unwrap();
    let wrote: &[&[u8]] = match case {
        Case::Plain => {
            txn.delete(Z).unwrap();
            &[X, Y, Z]
        }
        Case::Validated | Case::Refused => {
            assert!(txn.read(Z).unwrap().is_some());
            &[X, Y]
        }
        Case::Blocked => &[X, Y],
    };
    match case {
        Case::Refused => {
            seed(db, &[Z]);
        }
        Case::Blocked => stage.put_lock(Y, foreign()).unwrap(),
        Case::Plain | Case::Validated => {}
    }
    Ready {
        txn,
        start_ts,
        wrote,
        commits: matches!(case, Case::Plain | Case::Validated),
    }
}

/// Whether the transaction that began at `start_ts` is whole: a record of it on each key it
/// wrote, all at one `commit_ts`. Else it is gone: no record and no data of it anywhere.
fn whole(stage: &Stage, start_ts: u64, wrote: &[&[u8]]) -> bool {
    let stamps: Vec<Option<u64>> = wrote
        .iter()
        .map(|key| {
            stage
                .records(key)
                .iter()
                .find(|(_, info)| info.start_ts == start_ts)
                .map(|(commit_ts, _)| *commit_ts)
        })
        .collect();
    if stamps.iter().all(Option::is_none) {
        for key in wrote {
            assert!(
                stage.get_data(key, start_ts).is_none(),
                "the data of key {key:?} is left by a commit that is gone"
            );
        }
        return false;
    }
    assert!(
        stamps.iter().all(|stamp| *stamp == stamps[0]),
        "half a commit: {stamps:?}"
    );
    true
}

fn whole_or_gone(case: Case) {
    let (calls, commits) = {
        let stage = Stage::new();
        let db = stage.db();
        let ready = ready(case, &stage, &db);
        let before = stage.calls();
        assert_eq!(ready.txn.commit().is_ok(), ready.commits);
        (stage.calls() - before, ready.commits)
    };
    let (mut kept, mut lost) = (0, 0);
    for nth in 1..=calls {
        for late in [false, true] {
            let stage = Stage::new();
            let db = stage.db();
            let Ready {
                txn,
                start_ts,
                wrote,
                ..
            } = ready(case, &stage, &db);
            let step = if late {
                after_call(nth)
            } else {
                before_call(nth)
            };
            stage.at(step, || inject());
            let panic = catch_unwind(AssertUnwindSafe(move || txn.commit()))
                .expect_err("the panic goes on to the caller of commit");
            assert!(panic.is::<Injected>(), "another panic took its place");
            let is_whole = whole(&stage, start_ts, wrote);
            assert!(
                commits || !is_whole,
                "call {nth}, after it: {late}: a commit that must fail is there"
            );
            if is_whole {
                kept += 1;
            } else {
                lost += 1;
            }
            if case == Case::Blocked {
                assert_eq!(stage.get_lock(Y), Some(foreign()), "another's lock went");
                stage.delete_lock(Y);
            }
            // The keys take the next writer: nothing of the transaction holds them.
            let mut next = db.begin_with_isolation(IsolationLevel::Serializable);
            for key in wrote {
                next.read(key).expect("a key is left locked");
                next.write(key, value_of(next.start_ts())).unwrap();
            }
            next.commit().expect("a key is left locked");
            stage.finish(&[&db]);
        }
    }
    assert!(lost > 0, "no panic struck before the commit point");
    assert_eq!(
        kept > 0,
        commits,
        "{kept} of {} commits are whole",
        kept + lost
    );
}

#[test]
fn a_commit_is_whole_or_gone_at_every_call() {
    whole_or_gone(Case::Plain);
}

#[test]
fn a_validated_commit_is_whole_or_gone_at_every_call() {
    whole_or_gone(Case::Validated);
}

#[test]
fn a_refused_commit_is_gone_at_every_call() {
    whole_or_gone(Case::Refused);
}

#[test]
fn a_commit_that_met_a_lock_is_gone_at_every_call() {
    whole_or_gone(Case::Blocked);
}

/// A commit that a panic struck ends its writer's registration as a whole one or a refused
/// one does: gone, but for a commit that is whole in external-apply mode, which is the
/// embedder's to end.
#[test]
fn a_struck_commit_ends_its_writer() {
    for external in [false, true] {
        let calls = {
            let stage = Stage::new();
            let db = stage.db();
            let ready = ready(Case::Plain, &stage, &db);
            let before = stage.calls();
            ready.txn.commit().unwrap();
            stage.calls() - before
        };
        for nth in 1..=calls {
            let stage = Stage::new();
            let mut db = stage.db();
            db.set_external_apply(external);
            let Ready {
                txn,
                start_ts,
                wrote,
                ..
            } = ready(Case::Plain, &stage, &db);
            let id = txn.txn_id();
            db.inflight_writes().register(id, start_ts);
            stage.at(after_call(nth), || inject());
            catch_unwind(AssertUnwindSafe(move || txn.commit()))
                .expect_err("the panic goes on to the caller of commit");
            let kept = external && whole(&stage, start_ts, wrote);
            assert_eq!(
                db.inflight_writes().is_empty(),
                !kept,
                "call {nth}, external apply: {external}"
            );
            db.mark_txn_applied(id);
            stage.finish(&[&db]);
        }
    }
}

/// A storage that keeps panicking strikes the cleanup too: that second panic ends inside
/// the drop, the first one reaches the caller, and the transaction is no longer registered.
///
/// With `std` only: without it the crate has nothing to catch the second panic with, and
/// the program ends, as the crate docs say.
#[cfg(any(feature = "std", not(feature = "no-std")))]
#[test]
fn a_storage_that_keeps_panicking_ends_no_process() {
    let calls = {
        let stage = Stage::new();
        let db = stage.db();
        let ready = ready(Case::Plain, &stage, &db);
        let before = stage.calls();
        ready.txn.commit().unwrap();
        stage.calls() - before
    };
    for nth in 1..=calls {
        let stage = Stage::new();
        let db = stage.db();
        let txn = ready(Case::Plain, &stage, &db).txn;
        let gone = stage.clone();
        stage.at(before_call(nth), move || {
            gone.break_for_good();
            inject()
        });
        let panic = catch_unwind(AssertUnwindSafe(move || txn.commit()))
            .expect_err("the panic goes on to the caller of commit");
        assert!(panic.is::<Injected>());
        stage.mend();
        assert!(
            db.active_txns().is_empty(),
            "call {nth}: the transaction is left registered"
        );
    }
}

/// An oracle that panics inside `begin` leaves no entry behind: nothing holds the
/// watermark back.
#[test]
fn a_begin_whose_oracle_panics_leaves_no_entry() {
    let stage = Stage::new();
    let db = stage.db();
    seed(&db, &[X]);
    for step in [before(Call::Oracle), after(Call::Oracle)] {
        stage.at(step, || inject());
        let panic = catch_unwind(AssertUnwindSafe(|| db.begin()))
            .err()
            .expect("begin panics with its oracle");
        assert!(panic.is::<Injected>());
        assert!(
            db.active_txns().is_empty(),
            "the entry of a begin that panicked"
        );
    }
    let last = db.begin().start_ts();
    assert_eq!(db.gc_watermark(), last, "the watermark follows the oracle");
    stage.finish(&[&db]);
}
