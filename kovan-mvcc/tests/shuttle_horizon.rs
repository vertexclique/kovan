//! `Txn::safe_read_ts` beside `gc_watermark`, under shuttle: a read at an answer the
//! transaction was given finds the version of its snapshot.
//!
//! A writer is in flight and a commit of the key lies above its `start_ts`: the writer's own,
//! which the embedder has yet to apply, or another transaction's, the writer still open. One
//! thread begins a transaction above that commit and asks for its horizon, so the answer is
//! below the writer and the version under the commit is the one of its snapshot. It then ends
//! the writer's flight (the embedder's apply, or the writer's drop), asks again, and reads at
//! both answers. Another thread takes a watermark and collects at it, at any point of that.
//!
//! After both threads one more watermark is taken and collected at, with the transaction
//! still open, and both answers are read again.
//!
//! What a run holds, each rule being a mutation of `PinnedRead` in `proofs/tla/mvcc`:
//!
//! - in every run, the word a transaction stores its answer in and the least of its answers
//!   in that word: the last collection finds the transaction alone;
//! - with external apply, in the runs where the watermark is taken before the transaction
//!   asks, the watermark's walk of the writers in flight;
//! - the second walk of the active registry, and the 0 a transaction stores before it asks,
//!   only in a run where one call of the watermark spans the transaction's whole ask, 41
//!   walks of the writers. Few runs do, and a run of this test without one passes with
//!   either rule left out. The unit tests of the crate place a watermark at those steps
//!   (`a_writer_applied_between_the_walks_leaves_the_answer_held`,
//!   `a_watermark_taken_while_a_transaction_asks_collects_nothing`).
//!
//! # Replaying a failure
//!
//! On failure shuttle prints the schedule;
//! `shuttle::replay(|| a_read_at_a_held_answer_finds_its_version(true), "<schedule>")` runs
//! that one again.

#![cfg(feature = "shuttle")]

use kovan_mvcc::{IsolationLevel, KovanMVCC};
use std::sync::Arc;

const KEY: &[u8] = b"key";

/// `v1` is committed, then a writer begins and the embedder registers it in flight. With
/// external apply the writer commits `v2` and is applied after the reader asked; without, it
/// stays open while another transaction commits `v2`, and is dropped after the reader asked.
fn a_read_at_a_held_answer_finds_its_version(external: bool) {
    let mut db = KovanMVCC::new();
    db.set_external_apply(external);
    let db = Arc::new(db);
    let mut first = db.begin();
    first.write(KEY, vec![1]).unwrap();
    first.commit().unwrap();
    let mut writer = db.begin();
    let (id, start_ts) = (writer.txn_id(), writer.start_ts());
    db.inflight_writes().register(id, start_ts);
    let (open, commit_ts) = if external {
        writer.write(KEY, vec![2]).unwrap();
        (None, writer.commit().unwrap())
    } else {
        let mut other = db.begin();
        other.write(KEY, vec![2]).unwrap();
        (Some(writer), other.commit().unwrap())
    };
    assert!(start_ts < commit_ts);
    let reader = {
        let db = db.clone();
        shuttle::thread::spawn(move || {
            let mut txn = db.begin_with_isolation(IsolationLevel::RepeatableRead);
            let below = txn.safe_read_ts();
            assert_eq!(
                below,
                start_ts - 1,
                "the writer is in flight for the whole call"
            );
            match open {
                Some(writer) => drop(writer),
                None => db.mark_txn_applied(id),
            }
            shuttle::thread::yield_now();
            let again = txn.safe_read_ts();
            assert_eq!(again, txn.start_ts(), "no writer is in flight");
            shuttle::thread::yield_now();
            let answers = [(below, 1), (again, 2)];
            read_at(&db, answers, commit_ts);
            (txn, answers)
        })
    };
    let collector = {
        let db = db.clone();
        shuttle::thread::spawn(move || collect(&db))
    };
    collector.join().unwrap();
    let (txn, answers) = reader.join().unwrap();
    collect(&db);
    read_at(&db, answers, commit_ts);
    drop(txn);
    kovan::flush();
}

fn collect(db: &KovanMVCC) {
    let watermark = db.gc_watermark();
    db.storage().gc_writes(KEY, watermark);
    db.storage().gc_data(KEY, watermark);
}

/// Each answer's snapshot holds its version of the key.
fn read_at(db: &KovanMVCC, answers: [(u64, u8); 2], commit_ts: u64) {
    for (horizon, snapshot) in answers {
        match db.storage().read_committed(KEY, horizon) {
            Ok(Some(value)) => assert_eq!(
                value,
                [snapshot],
                "a read at {horizon} beside the commit at {commit_ts}"
            ),
            answer => panic!(
                "a read at the held answer {horizon}, beside the commit at {commit_ts}, \
                 answered {answer:?}"
            ),
        }
    }
}

fn runs() -> usize {
    std::env::var("SHUTTLE_HORIZON_RUNS")
        .ok()
        .and_then(|runs| runs.parse().ok())
        .unwrap_or(2000)
}

#[test]
fn shuttle_a_read_at_a_held_answer_finds_its_version_beside_an_apply() {
    shuttle::check_random(|| a_read_at_a_held_answer_finds_its_version(true), runs());
    shuttle::check_pct(
        || a_read_at_a_held_answer_finds_its_version(true),
        runs(),
        3,
    );
}

#[test]
fn shuttle_a_read_at_a_held_answer_finds_its_version_beside_a_drop() {
    shuttle::check_random(|| a_read_at_a_held_answer_finds_its_version(false), runs());
    shuttle::check_pct(
        || a_read_at_a_held_answer_finds_its_version(false),
        runs(),
        3,
    );
}
