//! A transaction that asks for its read horizon holds it. From the call of
//! `Txn::safe_read_ts` until the transaction ends, no collection at `gc_watermark()` takes a
//! version that a read at the answer needs, whether the writer above the answer is still in
//! flight or was applied meanwhile.
//!
//! The writers are registered as the in-flight registry's document asks: by the embedder,
//! with the transaction's own id and `start_ts`, before the commit timestamp exists.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_mvcc::{IsolationLevel, KovanMVCC, Txn};

const KEY: &[u8] = b"k";

fn external() -> KovanMVCC {
    let mut db = KovanMVCC::new();
    db.set_external_apply(true);
    db
}

/// A transaction with one buffered write, registered in flight.
fn writer(db: &KovanMVCC, key: &[u8], value: &[u8]) -> Txn {
    let mut txn = db.begin();
    db.inflight_writes().register(txn.txn_id(), txn.start_ts());
    txn.write(key, value.to_vec()).expect("buffered");
    txn
}

/// Commits `value` under [`KEY`] and answers the writer's id and `start_ts`. With external
/// apply the writer stays in flight.
fn commit(db: &KovanMVCC, value: &[u8]) -> (u128, u64) {
    let txn = writer(db, KEY, value);
    let (id, start_ts) = (txn.txn_id(), txn.start_ts());
    txn.commit().expect("no rival");
    (id, start_ts)
}

/// A collection of [`KEY`] at the database's watermark, which it answers.
fn collect(db: &KovanMVCC) -> u64 {
    let watermark = db.gc_watermark();
    db.storage().gc_writes(KEY, watermark);
    db.storage().gc_data(KEY, watermark);
    watermark
}

fn at(db: &KovanMVCC, ts: u64) -> Option<Vec<u8>> {
    db.storage()
        .read_committed(KEY, ts)
        .expect("the version of the snapshot is there")
}

fn value(bytes: &[u8]) -> Option<Vec<u8>> {
    Some(bytes.to_vec())
}

#[test]
fn a_watermark_waits_for_a_writer_in_flight() {
    let db = external();
    db.mark_txn_applied(commit(&db, b"v1").0);
    let (second, start_ts) = commit(&db, b"v2");
    // Committed and not applied: a transaction that begins now is told to read below it.
    assert!(
        collect(&db) <= start_ts,
        "the writer in flight is waited for"
    );
    assert_eq!(at(&db, start_ts - 1), value(b"v1"));
    let mut reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    assert_eq!(reader.safe_read_ts(), start_ts - 1);
    assert_eq!(at(&db, start_ts - 1), value(b"v1"));
    drop(reader);
    db.mark_txn_applied(second);
    let watermark = collect(&db);
    assert!(watermark > start_ts, "nothing is waited for any more");
    assert_eq!(at(&db, watermark), value(b"v2"));
}

#[test]
fn an_answer_is_held_after_its_writer_is_applied() {
    let db = external();
    db.mark_txn_applied(commit(&db, b"v1").0);
    let (second, start_ts) = commit(&db, b"v2");
    let mut reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let horizon = reader.safe_read_ts();
    assert_eq!(horizon, start_ts - 1);
    assert!(horizon < reader.start_ts());
    db.mark_txn_applied(second);
    // The registry of writers is empty, and the reader began above the second commit.
    assert_eq!(collect(&db), horizon, "the answer is the watermark");
    assert_eq!(at(&db, horizon), value(b"v1"));
    drop(reader);
    let watermark = collect(&db);
    assert!(watermark > start_ts, "the reader ended");
    assert_eq!(at(&db, watermark), value(b"v2"));
}

#[test]
fn every_answer_of_a_transaction_stays_held() {
    let db = external();
    db.mark_txn_applied(commit(&db, b"v1").0);
    let (second, start_ts) = commit(&db, b"v2");
    let mut reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let first = reader.safe_read_ts();
    db.mark_txn_applied(second);
    let again = reader.safe_read_ts();
    assert_eq!((first, again), (start_ts - 1, reader.start_ts()));
    assert_eq!(collect(&db), first, "the lower answer is the watermark");
    assert_eq!(at(&db, first), value(b"v1"));
    assert_eq!(at(&db, again), value(b"v2"));
}

#[test]
fn a_transaction_with_no_writer_in_flight_is_answered_its_start_ts() {
    let db = external();
    db.mark_txn_applied(commit(&db, b"v1").0);
    let mut reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    assert_eq!(reader.safe_read_ts(), reader.start_ts());
    db.mark_txn_applied(commit(&db, b"v2").0);
    assert_eq!(collect(&db), reader.start_ts());
    assert_eq!(at(&db, reader.start_ts()), value(b"v1"));
}

#[test]
fn a_database_with_no_writer_registered_answers_the_start_ts_and_its_first_walk() {
    let db = KovanMVCC::new();
    let mut first = db.begin();
    first.write(KEY, b"v1".to_vec()).expect("buffered");
    first.commit().expect("no rival");
    let mut reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    assert_eq!(reader.safe_read_ts(), reader.start_ts());
    let mut second = db.begin();
    second.write(KEY, b"v2".to_vec()).expect("buffered");
    second.commit().expect("no rival");
    assert_eq!(collect(&db), reader.start_ts());
    assert_eq!(at(&db, reader.start_ts()), value(b"v1"));
}

/// Without external apply the commit takes the writer out of both registries. A commit of
/// another transaction lies between the answer and the reader's `start_ts`.
#[test]
fn an_answer_is_held_after_its_writer_committed_without_external_apply() {
    let db = KovanMVCC::new();
    commit(&db, b"v1");
    let long = writer(&db, b"other", b"x");
    let long_start = long.start_ts();
    commit(&db, b"v2");
    let mut reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let horizon = reader.safe_read_ts();
    assert_eq!(horizon, long_start - 1);
    long.commit().expect("no rival");
    assert!(db.inflight_writes().is_empty() && db.active_txns().len() == 1);
    assert_eq!(collect(&db), horizon, "the answer is the watermark");
    assert_eq!(at(&db, horizon), value(b"v1"));
    drop(reader);
    let watermark = collect(&db);
    assert_eq!(at(&db, watermark), value(b"v2"));
}

/// A writer whose commit is refused leaves the in-flight registry; the answer given below it
/// stays held all the same.
#[test]
fn an_answer_below_a_writer_that_is_refused_stays_held() {
    let db = external();
    db.mark_txn_applied(commit(&db, b"v1").0);
    let loser = writer(&db, KEY, b"lost");
    let loser_start = loser.start_ts();
    let (winner, _) = commit(&db, b"v2");
    let mut reader = db.begin_with_isolation(IsolationLevel::RepeatableRead);
    let horizon = reader.safe_read_ts();
    assert_eq!(horizon, loser_start - 1);
    loser
        .commit()
        .expect_err("the key was committed after it began");
    db.mark_txn_applied(winner);
    assert!(db.inflight_writes().is_empty());
    assert_eq!(collect(&db), horizon);
    assert_eq!(at(&db, horizon), value(b"v1"));
}
