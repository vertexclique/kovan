//! One schedule for each way a commit can go wrong: a step of one transaction placed between
//! two steps of another, by a hook of the storage or of the oracle (`support::stage`).
//!
//! T is the Serializable transaction that validates: it read `x` and writes `y`. W writes
//! what T read. Each test says which rule of `proofs/tla/mvcc/Mvcc.tla` it pins; the wrong
//! rule it catches is the mutation of that name there.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

mod support;

use kovan_mvcc::{
    BackoffAction, BackoffStrategy, IsolationLevel, KovanMVCC, LockInfo, LockType, MvccError,
    Storage,
};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::thread;
use support::serial::serial;
use support::stage::{Call, DEADLINE, Out, Stage, after, after_call, before, before_call, pause};
use support::{Acting, GiveUp, acting, seed};

use IsolationLevel::{ReadCommitted, RepeatableRead, Serializable};

const X: &[u8] = b"x";
const Y: &[u8] = b"y";
const Z: &[u8] = b"z";

fn world() -> (Arc<Stage>, Arc<KovanMVCC>) {
    let stage = Stage::new();
    let db = Arc::new(stage.db());
    (stage, db)
}

/// T: it read `x` and writes `y`.
fn validating(db: &KovanMVCC) -> Acting {
    acting(db, Serializable, &[X], &[Y])
}

#[track_caller]
fn refused_for(answer: &Result<u64, MvccError>, key: &[u8], ts: u64) {
    match answer {
        Err(MvccError::SerializationFailure {
            key: named,
            conflicting_ts,
        }) => {
            assert_eq!(named, key);
            assert_eq!(*conflicting_ts, ts);
        }
        other => panic!("the commit was not refused for key {key:?} at {ts}: {other:?}"),
    }
}

/// The lock of a transaction no database knows, taken at `start_ts`.
fn foreign(key: &[u8], start_ts: u64) -> LockInfo {
    LockInfo {
        txn_id: 7,
        start_ts,
        primary_key: Arc::from(key),
        lock_type: LockType::Put,
        short_value: None,
    }
}

#[track_caller]
fn locked_by_the_foreigner(answer: &Result<impl std::fmt::Debug, MvccError>, at: &[u8]) {
    match answer {
        Err(MvccError::LockConflict { key, holder_txn }) => {
            assert_eq!(key, at);
            assert_eq!(*holder_txn, 7);
        }
        other => panic!("the lock on key {at:?} was not what stopped it: {other:?}"),
    }
}

/// `lock_not_looked_at`: a writer that has its `commit_ts` and not yet its record is found
/// by its lock, whatever its level.
#[test]
fn a_writer_without_its_record_is_seen_by_its_lock() {
    for level in [ReadCommitted, RepeatableRead, Serializable] {
        let (stage, db) = world();
        let start = seed(&db, &[X, Y]);
        let t = validating(&db);
        let w = acting(&db, level, &[], &[X]);
        let inside = Out::new();
        let out = inside.clone();
        stage.at(before(Call::PutWrite).of(X), move || out.put(t.commit()));
        let (w_answer, w_did) = w.commit();
        let w_ts = w_answer.expect("the writer commits");
        let (t_answer, t_did) = inside.take();
        refused_for(&t_answer, X, w_ts);
        serial(&[start, t_did, w_did]).unwrap();
        stage.finish(&[&db]);
    }
}

/// `records_before_lock`: the lock is looked at before the records. Looked at after them, a
/// writer that puts its record and unlocks between the two looks is behind both.
#[test]
fn a_commit_between_the_two_looks_is_seen() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let t = validating(&db);
    let w = acting(&db, RepeatableRead, &[], &[X]);
    let (at_record, hold) = pause();
    stage.at(before(Call::PutWrite).of(X), move || at_record.here());
    let writing = Mutex::new(Some(thread::spawn(move || w.commit())));
    hold.wait();
    // The writer goes on, to its end, once the validation has looked at the records of `x`,
    // if that is its first look; else when the validation is over.
    let ended = Out::new();
    let let_go: Arc<dyn Fn() + Send + Sync> = {
        let ended = ended.clone();
        Arc::new(move || {
            hold.release();
            if let Some(writing) = writing.lock().unwrap().take() {
                ended.put(writing.join().expect("the writer panicked"));
            }
        })
    };
    let early = let_go.clone();
    stage.maybe_at(after(Call::LatestCommit).of(X), move || early());
    let (t_answer, t_did) = t.commit();
    let_go();
    let (w_answer, w_did) = ended.take();
    refused_for(&t_answer, X, w_answer.expect("the writer commits"));
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// `looks_before_ts`: the looks come after `commit_ts` is taken, so a commit made while it
/// is taken is below it and is seen.
#[test]
fn a_commit_made_while_commit_ts_is_taken_is_seen() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let t = validating(&db);
    let w = acting(&db, RepeatableRead, &[], &[X]);
    let inside = Out::new();
    let out = inside.clone();
    stage.at(before(Call::Oracle), move || out.put(w.commit()));
    let (t_answer, t_did) = t.commit();
    let (w_answer, w_did) = inside.take();
    refused_for(&t_answer, X, w_answer.expect("the writer commits"));
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// `stamp_after_ts`, `stamping_passed_over`, `given_ts_ignored`, `stamping_refused`: a
/// holder that the oracle has answered and that has not stored its `commit_ts` is given one
/// above the validation's own, and commits with that one. Both commit.
#[test]
fn a_holder_that_is_taking_its_commit_ts_goes_above() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let t = validating(&db);
    let w = acting(&db, RepeatableRead, &[], &[X]);
    let inside = Out::new();
    let out = inside.clone();
    stage.at(after(Call::Oracle), move || out.put(t.commit()));
    let (w_answer, w_did) = w.commit();
    let w_ts = w_answer.expect("the writer commits");
    let (t_answer, t_did) = inside.take();
    let t_ts = t_answer.expect("the holder had no commit_ts below: nothing refuses");
    assert!(
        w_ts > t_ts,
        "the holder committed at {w_ts}, below the validation at {t_ts} that passed it"
    );
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// `lost_race_passed_over`: a holder that stores its own `commit_ts` while the validation
/// takes one for it is judged by the one it stored.
#[test]
fn a_holder_that_was_quicker_is_judged_by_its_own() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let t = validating(&db);
    let w = acting(&db, RepeatableRead, &[], &[X]);
    let (answered, hold_answered) = pause();
    let (stored, hold_stored) = pause();
    stage.at(after(Call::Oracle), move || answered.here());
    stage.at(before(Call::PutWrite).of(X), move || stored.here());
    let writing = thread::spawn(move || w.commit());
    hold_answered.wait();
    // The validation's second oracle call is the timestamp it takes for the holder: the
    // holder stores its own before that one is offered, and stops before its record.
    let until_stored = hold_stored.clone();
    stage.at(after(Call::Oracle).nth(2), move || {
        hold_answered.release();
        until_stored.wait();
    });
    let (t_answer, t_did) = t.commit();
    hold_stored.release();
    let (w_answer, w_did) = writing.join().expect("the writer panicked");
    refused_for(&t_answer, X, w_answer.expect("the writer commits"));
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// `undecided_passed_over`: a Serializable holder with a smaller `commit_ts` refuses, though
/// its own validation still runs.
#[test]
fn an_undecided_holder_below_refuses() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y, Z]);
    let t = validating(&db);
    let w = acting(&db, Serializable, &[Z], &[X]);
    let inside = Out::new();
    let out = inside.clone();
    stage.at(before(Call::GetLock).of(Z), move || out.put(t.commit()));
    let (w_answer, w_did) = w.commit();
    let (t_answer, t_did) = inside.take();
    refused_for(&t_answer, X, w_answer.expect("the holder commits"));
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// `foreign_passed_over`: the lock of a transaction this database does not know, one of
/// another database over the same storage, refuses with the lock's own error.
#[test]
fn a_lock_of_another_database_refuses() {
    let stage = Stage::new();
    let (db, other) = (Arc::new(stage.db()), stage.db());
    let start = seed(&db, &[X, Y]);
    let t = validating(&db);
    let w = acting(&other, RepeatableRead, &[], &[X]);
    let w_id = w.txn.txn_id();
    let inside = Out::new();
    let out = inside.clone();
    stage.at(before(Call::PutWrite).of(X), move || out.put(t.commit()));
    let (w_answer, w_did) = w.commit();
    w_answer.expect("the writer commits");
    let (t_answer, t_did) = inside.take();
    match t_answer {
        Err(MvccError::LockConflict { key, holder_txn }) => {
            assert_eq!(key, X);
            assert_eq!(holder_txn, w_id);
        }
        other => panic!("a lock of nobody this database knows was passed over: {other:?}"),
    }
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db, &other]);
}

/// `one_look_at_records`: a commit above `commit_ts` hides what is under it, and a
/// collection may have taken that: nothing under the bound is a conflict.
#[test]
fn a_collection_hides_no_commit() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let t = validating(&db);
    let (first, first_did) = acting(&db, RepeatableRead, &[], &[X]).commit();
    first.expect("the first writer commits");
    let inside = Out::new();
    let (out, storage, again) = (inside.clone(), stage.clone(), db.clone());
    // The validation has its commit_ts: a second writer commits above it, and a collection
    // at a watermark of the embedder's own takes the first one's record.
    stage.at(after(Call::Oracle), move || {
        let (second, did) = acting(&again, RepeatableRead, &[], &[X]).commit();
        let taken = (storage.gc_writes(X, u64::MAX), storage.gc_data(X, u64::MAX));
        out.put((second, did, taken));
    });
    let (t_answer, t_did) = t.commit();
    let (second, second_did, taken) = inside.take();
    assert_eq!(
        taken,
        (2, 2),
        "the seed's and the first writer's versions go"
    );
    refused_for(&t_answer, X, second.expect("the second writer commits"));
    serial(&[start, t_did, first_did, second_did]).unwrap();
    stage.finish(&[&db]);
}

/// `floor_before_look`: the floor is read after the second look. A collection between the
/// two looks takes the commit the second one is for, and raises the floor before it does.
#[test]
fn a_collection_between_the_two_looks_hides_no_commit() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let t = validating(&db);
    let (first, first_did) = acting(&db, RepeatableRead, &[], &[X]).commit();
    let first = first.expect("the first writer commits");
    let inside = Out::new();
    let (out, again) = (inside.clone(), db.clone());
    // The validation has its commit_ts: a second writer commits above it.
    stage.at(after(Call::Oracle), move || {
        out.put(acting(&again, RepeatableRead, &[], &[X]).commit());
    });
    // The first look found the second writer's commit: the collection comes before the
    // second, at a watermark of the embedder's own.
    let (taken, storage) = (Out::new(), stage.clone());
    let took = taken.clone();
    stage.at(before(Call::LatestCommit).of(X).nth(2), move || {
        took.put((storage.gc_writes(X, u64::MAX), storage.gc_data(X, u64::MAX)));
    });
    let (t_answer, t_did) = t.commit();
    let (second, second_did) = inside.take();
    let second = second.expect("the second writer commits");
    assert_eq!(
        taken.take(),
        (2, 2),
        "the seed's and the first writer's versions go"
    );
    assert_eq!(db.storage().gc_floor(X), Some(second));
    assert!(first < second);
    refused_for(&t_answer, X, second);
    serial(&[start, t_did, first_did, second_did]).unwrap();
    stage.finish(&[&db]);
}

/// `second_look_passes`: a commit between the two timestamps is a conflict under a newer
/// commit too. The first look finds the newer one, above `commit_ts`; the second, under the
/// bound, finds the conflict and names it.
#[test]
fn a_commit_under_a_newer_one_is_a_conflict() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let t = validating(&db);
    let (first, first_did) = acting(&db, RepeatableRead, &[], &[X]).commit();
    let first = first.expect("the first writer commits");
    let inside = Out::new();
    let (out, again) = (inside.clone(), db.clone());
    // The validation has its commit_ts: a second writer commits above it.
    stage.at(after(Call::Oracle), move || {
        out.put(acting(&again, RepeatableRead, &[], &[X]).commit());
    });
    let (t_answer, t_did) = t.commit();
    let (second, second_did) = inside.take();
    assert!(first < second.expect("the second writer commits"));
    refused_for(&t_answer, X, first);
    serial(&[start, t_did, first_did, second_did]).unwrap();
    stage.finish(&[&db]);
}

/// `none_refused`: a key that had no commit when T read it, committed for the first time
/// after T took its `commit_ts`, is no conflict. No collection took a record of it, which
/// its floor says, and T commits.
#[test]
fn a_key_first_committed_above_commit_ts_is_good() {
    let (stage, db) = world();
    let start = seed(&db, &[Y]);
    let t = acting(&db, Serializable, &[Z], &[Y]);
    let inside = Out::new();
    let (out, again) = (inside.clone(), db.clone());
    stage.at(after(Call::Oracle), move || {
        out.put(acting(&again, RepeatableRead, &[], &[Z]).commit());
    });
    let (t_answer, t_did) = t.commit();
    let (w_answer, w_did) = inside.take();
    let committed = t_answer.expect("a key first committed above commit_ts refuses nobody");
    assert!(committed < w_answer.expect("the writer commits"));
    assert_eq!(db.storage().gc_floor(Z), Some(0));
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// The same over a storage that names no floor: nothing says that no collection took a
/// commit of the key, and T is refused, as it was before the storage could say.
#[test]
fn a_key_first_committed_above_commit_ts_is_refused_where_no_floor_is_named() {
    let (stage, db) = world();
    stage.name_no_floor();
    let start = seed(&db, &[Y]);
    let t = acting(&db, Serializable, &[Z], &[Y]);
    let inside = Out::new();
    let (out, again) = (inside.clone(), db.clone());
    stage.at(after(Call::Oracle), move || {
        out.put(acting(&again, RepeatableRead, &[], &[Z]).commit());
    });
    let (t_answer, t_did) = t.commit();
    let (w_answer, w_did) = inside.take();
    refused_for(&t_answer, Z, w_answer.expect("the writer commits"));
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// `failed_word_kept`, `unregister_first`: a transaction that is refused says so before it
/// unlocks, and stays known until its keys are settled, so that it refuses nobody.
#[test]
fn a_refused_transaction_refuses_nobody() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y, Z]);
    let t = validating(&db);
    let w = acting(&db, Serializable, &[Z], &[X]);
    let (other, other_did) = acting(&db, RepeatableRead, &[], &[Z]).commit();
    other.expect("the writer of what W read commits");
    let inside = Out::new();
    let out = inside.clone();
    // Inside W's rollback: its data is still there, and so is its lock.
    stage.at(before(Call::DeleteData).of(X), move || out.put(t.commit()));
    let (w_answer, w_did) = w.commit();
    assert!(
        matches!(w_answer, Err(MvccError::SerializationFailure { ref key, .. }) if key == Z),
        "{w_answer:?}"
    );
    let (t_answer, t_did) = inside.take();
    t_answer.expect("a refused holder refuses nobody");
    serial(&[start, t_did, w_did, other_did]).unwrap();
    stage.finish(&[&db]);
}

/// `own_lock_refused`: a key the transaction read and wrote is under its own lock.
#[test]
fn a_key_read_and_written_commits() {
    let (stage, db) = world();
    let start = seed(&db, &[X]);
    let mut t = Acting::begin(&db, Serializable);
    t.read(X);
    t.write(X);
    let (answer, did) = t.commit();
    answer.expect("its own lock is no conflict");
    serial(&[start, did]).unwrap();
    stage.finish(&[&db]);
}

/// The write skew: each reads the key the other writes.
fn skew(db: &KovanMVCC) -> (Acting, Acting) {
    (
        acting(db, Serializable, &[X], &[Y]),
        acting(db, Serializable, &[Y], &[X]),
    )
}

/// `OneCommits`, `SerialReads`: with one transaction's whole commit before or after any
/// call of the other's, exactly one of the write skew's two commits.
#[test]
fn one_whole_commit_inside_each_step_of_another() {
    let calls = {
        let (stage, db) = world();
        seed(&db, &[X, Y]);
        let (first, second) = skew(&db);
        let before = stage.calls();
        first.commit().0.expect("alone it commits");
        drop(second);
        stage.calls() - before
    };
    assert!(calls >= 9, "a commit of {calls} calls is not the one meant");
    for nth in 1..=calls {
        for late in [false, true] {
            let (stage, db) = world();
            let start = seed(&db, &[X, Y]);
            let (first, second) = skew(&db);
            let inside = Out::new();
            let out = inside.clone();
            let step = if late {
                after_call(nth)
            } else {
                before_call(nth)
            };
            stage.at(step, move || out.put(second.commit()));
            let (outer, first_did) = first.commit();
            let (inner, second_did) = inside.take();
            assert!(
                outer.is_ok() != inner.is_ok(),
                "call {nth}, after it: {late}: {outer:?} and {inner:?}"
            );
            serial(&[start, first_did, second_did]).unwrap();
            stage.finish(&[&db]);
        }
    }
}

/// `refuse_any_lock`, `OneCommits`: two validations that each find the other's lock. The
/// one with the smaller `commit_ts` commits; a rule that refuses for any lock refuses both.
#[test]
fn of_two_that_find_each_others_lock_one_commits() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let (first, second) = skew(&db);
    // The first has its lock on `y` and its commit_ts, and stops before it looks at `x`.
    let (looking, hold) = pause();
    stage.at(before(Call::GetLock).of(X), move || looking.here());
    let committing = thread::spawn(move || first.commit());
    hold.wait();
    // The second finds the first's lock on `y`; before it judges it, the first looks at
    // `x`, finds the second's lock, and runs to its end.
    let ended = Out::new();
    let out = ended.clone();
    stage.at(after(Call::GetLock).of(Y), move || {
        hold.release();
        out.put(committing.join().expect("the first panicked"));
    });
    let (second_answer, second_did) = second.commit();
    let (first_answer, first_did) = ended.take();
    let first_ts = first_answer.expect("the smaller commit_ts commits");
    refused_for(&second_answer, Y, first_ts);
    serial(&[start, first_did, second_did]).unwrap();
    stage.finish(&[&db]);
}

/// `wait_any_lock`, `undecided_waited_for`, `CommitEnds`: a commit answers while the holder
/// of a lock it meets is stopped in the middle of its own validation.
#[test]
fn a_commit_ends_beside_a_stopped_one() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y, Z]);
    let t = validating(&db);
    let w = acting(&db, Serializable, &[Z], &[X]);
    let (stopped, hold) = pause();
    stage.at(before(Call::GetLock).of(Z), move || stopped.here());
    let writing = thread::spawn(move || w.commit());
    hold.wait();
    let (answer, answered) = channel();
    let committing = thread::spawn(move || {
        let _ = answer.send(t.commit());
    });
    let (t_answer, t_did) = answered
        .recv_timeout(DEADLINE / 6)
        .expect("a commit waited for a transaction that had stopped");
    hold.release();
    committing.join().expect("the commit panicked");
    let (w_answer, w_did) = writing.join().expect("the holder panicked");
    refused_for(&t_answer, X, w_answer.expect("the holder commits"));
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// `validate_after_primary`, `rollback_unlocks_first`, `rollback_keeps_data`,
/// `AllOrNothing`: a refused commit leaves no record, no data and no lock, and its keys
/// take the next writer.
#[test]
fn a_refused_commit_leaves_nothing() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y, Z]);
    let t = acting(&db, Serializable, &[Z], &[X, Y]);
    let t_start = t.start_ts();
    let (other, other_did) = acting(&db, RepeatableRead, &[], &[Z]).commit();
    let other_ts = other.expect("the writer of what T read commits");
    let (t_answer, t_did) = t.commit();
    refused_for(&t_answer, Z, other_ts);
    for key in [X, Y] {
        let records = stage.records(key);
        assert_eq!(records.len(), 1, "{records:?}");
        assert_eq!(records[0].1.start_ts, start.start_ts);
        assert!(stage.get_data(key, t_start).is_none());
        assert!(stage.get_lock(key).is_none());
    }
    let (next, next_did) = acting(&db, Serializable, &[X], &[X, Y]).commit();
    next.expect("the keys of a refused commit take the next writer");
    serial(&[start, t_did, other_did, next_did]).unwrap();
    stage.finish(&[&db]);
}

/// `check_before_lock`: the records are checked under the lock, so a commit made before
/// the lock is taken is a conflict.
#[test]
fn a_commit_between_check_and_lock_is_seen() {
    let (stage, db) = world();
    let start = seed(&db, &[X]);
    let t = acting(&db, RepeatableRead, &[], &[X]);
    let w = acting(&db, RepeatableRead, &[], &[X]);
    let inside = Out::new();
    let out = inside.clone();
    stage.at(before(Call::PutLock).of(X), move || out.put(w.commit()));
    let (t_answer, t_did) = t.commit();
    let (w_answer, w_did) = inside.take();
    let w_ts = w_answer.expect("the writer commits");
    match t_answer {
        Err(MvccError::WriteConflict {
            key,
            conflicting_ts,
        }) => {
            assert_eq!(key, X);
            assert_eq!(conflicting_ts, w_ts);
        }
        other => panic!("a commit made before the lock was taken went unseen: {other:?}"),
    }
    serial(&[start, t_did, w_did]).unwrap();
    stage.finish(&[&db]);
}

/// A database whose reads give up at the first lock they have to wait for.
fn impatient() -> (Arc<Stage>, Arc<KovanMVCC>) {
    let stage = Stage::new();
    let mut db = stage.db();
    db.set_backoff(Arc::new(GiveUp));
    (stage, Arc::new(db))
}

/// `read_ignores_lock`, `SnapshotRead`: a read at or above the `commit_ts` of a holder whose
/// record is not written waits, and says so when it gives up.
#[test]
fn a_read_waits_for_a_commit_at_or_below_it() {
    let (stage, db) = impatient();
    let start = seed(&db, &[X]);
    let w = acting(&db, RepeatableRead, &[], &[X]);
    let w_id = w.txn.txn_id();
    let inside = Out::new();
    let (out, again) = (inside.clone(), db.clone());
    stage.at(before(Call::PutWrite).of(X), move || {
        let mut reader = Acting::begin(&again, RepeatableRead);
        out.put((reader.try_read(X), reader.abandon()));
    });
    let (w_answer, w_did) = w.commit();
    let w_ts = w_answer.expect("the writer commits");
    let (read, reader_did) = inside.take();
    assert!(reader_did.start_ts > w_ts);
    match read {
        Err(MvccError::LockConflict { key, holder_txn }) => {
            assert_eq!(key, X);
            assert_eq!(holder_txn, w_id);
        }
        other => panic!("a read below a commit that is being written answered: {other:?}"),
    }
    serial(&[start, w_did, reader_did]).unwrap();
    stage.finish(&[&db]);
}

/// `read_waits`, `ReadersEnd`: a read that meets a lock it has to wait for asks its backoff,
/// and ends when that says so.
#[test]
fn a_read_gives_up_when_its_backoff_says_so() {
    let (stage, db) = impatient();
    let start = seed(&db, &[X]);
    let holder = db.ts_oracle().get_timestamp();
    stage.put_lock(X, foreign(X, holder)).unwrap();
    let (answer, answered) = channel();
    let again = db.clone();
    let reading = thread::spawn(move || {
        let mut reader = Acting::begin(&again, RepeatableRead);
        let read = reader.try_read(X);
        let _ = answer.send((read, reader.abandon()));
    });
    let (read, reader_did) = answered
        .recv_timeout(DEADLINE / 6)
        .expect("a read went on after its backoff gave up");
    reading.join().expect("the reader panicked");
    locked_by_the_foreigner(&read, X);
    stage.delete_lock(X);
    serial(&[start, reader_did]).unwrap();
    stage.finish(&[&db]);
}

/// A prewrite that meets another's lock gives back the locks it took before, and says
/// whose lock it met.
#[test]
fn a_prewrite_that_meets_a_lock_gives_back_what_it_took() {
    let (stage, db) = world();
    let start = seed(&db, &[X, Y]);
    let holder = db.ts_oracle().get_timestamp();
    stage.put_lock(Y, foreign(Y, holder)).unwrap();
    let (answer, did) = acting(&db, RepeatableRead, &[], &[X, Y]).commit();
    locked_by_the_foreigner(&answer, Y);
    assert!(
        stage.get_lock(X).is_none(),
        "the lock taken before the one it met is kept"
    );
    assert_eq!(stage.get_lock(Y), Some(foreign(Y, holder)));
    stage.delete_lock(Y);
    let (next, next_did) = acting(&db, RepeatableRead, &[], &[X, Y]).commit();
    next.expect("the keys take the next writer");
    serial(&[start, did, next_did]).unwrap();
    stage.finish(&[&db]);
}

/// A backoff that runs `first` at a read's first wait and lets the read look again, and gives
/// up at its second.
struct LookAgain<F>(Mutex<Option<F>>);

impl<F: FnOnce() + Send> BackoffStrategy for LookAgain<F> {
    fn backoff(&self, _attempt: u32) -> BackoffAction {
        match self.0.lock().unwrap().take() {
            Some(first) => {
                first();
                BackoffAction::Retry
            }
            None => BackoffAction::Abort,
        }
    }
}

/// A database whose key `X` is seeded and then locked by the foreigner, at a timestamp its
/// later readers are above; `first` runs at a read's first wait.
fn waiting(first: impl FnOnce(&Stage) + Send + 'static) -> (Arc<Stage>, Arc<KovanMVCC>, u64) {
    let stage = Stage::new();
    let mut db = stage.db();
    let acts = stage.clone();
    db.set_backoff(Arc::new(LookAgain(Mutex::new(Some(move || first(&acts))))));
    let db = Arc::new(db);
    let start = seed(&db, &[X]);
    let holder = db.ts_oracle().get_timestamp();
    stage.put_lock(X, foreign(X, holder)).unwrap();
    (stage, db, start.start_ts)
}

/// `wait_keeps_first_lock`, `ReadersEnd`: a read that waited looks at the key's lock again,
/// and goes on when it is gone.
#[test]
fn a_read_that_waited_looks_at_the_lock_again() {
    let (stage, db, seeded) = waiting(|stage| stage.delete_lock(X));
    let mut reader = Acting::begin(&db, RepeatableRead);
    assert_eq!(
        reader.try_read(X).expect("the lock went away"),
        Some(seeded)
    );
    reader.abandon();
    stage.finish(&[&db]);
}

/// `read_waits_for_later`: a lock taken after the read's timestamp holds no read up, whoever
/// holds it, as the first lock a read meets and as one it meets after a wait: its holder
/// commits above the read.
#[test]
fn a_read_passes_a_lock_taken_after_its_timestamp() {
    // After a wait: the lock the read waited for gives way to a later one.
    let (later, set) = (Arc::new(Mutex::new(0)), Out::new());
    let (takes, out) = (later.clone(), set.clone());
    let (stage, db, seeded) = waiting(move |stage| {
        stage.delete_lock(X);
        stage
            .put_lock(X, foreign(X, *takes.lock().unwrap()))
            .unwrap();
        out.put(());
    });
    let mut reader = Acting::begin(&db, RepeatableRead);
    *later.lock().unwrap() = db.ts_oracle().get_timestamp();
    assert!(*later.lock().unwrap() > reader.start_ts());
    assert_eq!(
        reader
            .try_read(X)
            .expect("the later lock is above the read"),
        Some(seeded)
    );
    set.take();
    // As the first lock: the same read again meets the later lock alone, and asks no backoff.
    assert_eq!(
        reader
            .try_read(X)
            .expect("the later lock is above the read"),
        Some(seeded)
    );
    reader.abandon();
    stage.delete_lock(X);
    stage.finish(&[&db]);
}

/// A lock whose holder commits above the read does not hold the read up: the holder has not
/// asked for its `commit_ts`, or has one above the read's timestamp.
#[test]
fn a_read_passes_a_holder_that_commits_above_it() {
    let (stage, db) = impatient();
    let start = seed(&db, &[X]);
    // A reader that begins while the holder has its lock and no commit_ts, and one that
    // began before that and reads while the record is written.
    let w = acting(&db, RepeatableRead, &[], &[X]);
    let mut early = Acting::begin(&db, RepeatableRead);
    let inside = Out::new();
    let (out, again) = (inside.clone(), db.clone());
    stage.at(after(Call::PutData).of(X), move || {
        let mut reader = Acting::begin(&again, RepeatableRead);
        let read = reader.try_read(X);
        out.put((read, reader));
    });
    let late = Out::new();
    let out = late.clone();
    stage.at(before(Call::PutWrite).of(X), move || {
        let read = early.try_read(X);
        out.put((read, early));
    });
    let (w_answer, w_did) = w.commit();
    let w_ts = w_answer.expect("the writer commits");
    let (read, mut reader) = inside.take();
    assert_eq!(
        read.expect("the holder had no commit_ts"),
        Some(start.start_ts)
    );
    assert!(reader.start_ts() < w_ts);
    assert_eq!(reader.read(X), Some(start.start_ts), "the snapshot holds");
    let (read, early) = late.take();
    assert_eq!(
        read.expect("the holder commits above this read"),
        Some(start.start_ts)
    );
    serial(&[start, w_did, reader.abandon(), early.abandon()]).unwrap();
    stage.finish(&[&db]);
}

/// `read_passes_stamping`, `SnapshotRead`: a read that meets a holder that is taking its
/// `commit_ts` gives it one above its own timestamp, so the same read answers the same again.
#[test]
fn a_read_beside_a_stamping_holder_repeats() {
    let (stage, db) = impatient();
    let start = seed(&db, &[X]);
    let w = acting(&db, RepeatableRead, &[], &[X]);
    let inside = Out::new();
    let (out, again) = (inside.clone(), db.clone());
    stage.at(after(Call::Oracle), move || {
        let mut reader = Acting::begin(&again, RepeatableRead);
        let read = reader.try_read(X);
        out.put((read, reader));
    });
    let (w_answer, w_did) = w.commit();
    let w_ts = w_answer.expect("the writer commits");
    let (read, mut reader) = inside.take();
    assert_eq!(
        read.expect("the holder is given a commit_ts"),
        Some(start.start_ts)
    );
    assert!(
        w_ts > reader.start_ts(),
        "the holder committed at {w_ts}, into the snapshot of {}",
        reader.start_ts()
    );
    assert_eq!(reader.read(X), Some(start.start_ts), "the read repeats");
    serial(&[start, w_did, reader.abandon()]).unwrap();
    stage.finish(&[&db]);
}

/// A commit ends its writer's registration, with nothing buffered too, and leaves it to the
/// embedder in external-apply mode.
#[test]
fn a_commit_ends_its_writer() {
    for (external, writes) in [(false, false), (false, true), (true, false), (true, true)] {
        let stage = Stage::new();
        let mut db = stage.db();
        db.set_external_apply(external);
        let mut txn = db.begin();
        let (id, start_ts) = (txn.txn_id(), txn.start_ts());
        db.inflight_writes().register(id, start_ts);
        if writes {
            txn.write(X, b"written".to_vec()).unwrap();
        }
        let commit_ts = txn.commit().unwrap();
        assert_eq!(commit_ts > start_ts, writes);
        assert_eq!(
            db.inflight_writes().is_empty(),
            !external,
            "external apply: {external}, a write: {writes}"
        );
        db.mark_txn_applied(id);
        stage.finish(&[&db]);
    }
}

/// A transaction that is dropped ends its writer's registration, in external-apply mode too:
/// nothing of it is there to apply.
#[test]
fn a_dropped_transaction_ends_its_writer() {
    for external in [false, true] {
        let stage = Stage::new();
        let mut db = stage.db();
        db.set_external_apply(external);
        let mut txn = db.begin();
        db.inflight_writes().register(txn.txn_id(), txn.start_ts());
        txn.write(X, b"never".to_vec()).unwrap();
        drop(txn);
        assert!(
            db.inflight_writes().is_empty(),
            "external apply: {external}"
        );
        stage.finish(&[&db]);
    }
}
