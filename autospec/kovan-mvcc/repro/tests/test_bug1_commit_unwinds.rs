//! D-1: a panic inside `commit` leaves the transaction's locks, its data and its registrations
//! for good.
//!
//! `Txn` rolls back when it is dropped without a commit (`tests/percolator_cleanup.rs` of the
//! crate: "Dropping a transaction without committing must clean up locks so that subsequent
//! transactions can access those keys"). `commit` marks the transaction committed before its
//! first step, so the drop that follows a panic rolls back nothing.
//!
//! The first three tests show one consequence each; two go through every point of a commit at
//! which the program's own code (its storage, its oracle) can panic. The last one was a `Drop`
//! whose rollback panicked, so that the registration never ended: the drop of a transaction
//! nobody committed asks the storage nothing now, and the test holds it to that.

use kovan_mvcc::KovanMVCC;
use kovan_mvcc_autospec_repro::*;
use std::sync::Arc;

const GONE: &str = "the timestamp service is gone";

/// A database whose key `k` a transaction was writing when the timestamp service failed under
/// its `commit`. The service is back when this returns, and the transaction is over.
fn after_a_commit_that_panicked() -> (KovanMVCC, u64) {
    let db = KovanMVCC::with_oracle(Arc::new(Remote::default()));
    put(&db, "k", "old").expect("no rival");
    let mut txn = db.begin();
    let start_ts = txn.start_ts();
    txn.write("k", b"new".to_vec()).expect("buffered");
    next_timestamp(|| panic!("{GONE}"));
    assert_eq!(caught(|| txn.commit()), GONE);
    (db, start_ts)
}

#[test]
fn a_commit_that_panicked_leaves_its_keys_usable() {
    let (db, _) = after_a_commit_that_panicked();
    let read = get(&db, "k");
    let write = put(&db, "k", "next");
    assert!(
        read.is_ok() && write.is_ok(),
        "nobody uses the key and it stays locked: a read answers {read:?}, a write {write:?}"
    );
}

#[test]
fn a_commit_that_panicked_holds_no_watermark_back() {
    let (db, start_ts) = after_a_commit_that_panicked();
    for _ in 0..1000 {
        put(&db, "other", "v").expect("no rival");
    }
    let watermark = db.gc_watermark();
    let removed = collect(&db, "other", watermark);
    assert!(
        watermark > start_ts,
        "no transaction is open and the watermark is {watermark}, the start of the one that \
         panicked: a collection removed {removed} of 1000 versions"
    );
}

#[test]
fn a_commit_that_panicked_after_its_commit_point_is_whole() {
    let db = on_a_device();
    put(&db, "a", "old").expect("no rival");
    put(&db, "b", "old").expect("no rival");
    let mut txn = db.begin();
    txn.write("a", b"new".to_vec()).expect("buffered");
    txn.write("b", b"new".to_vec()).expect("buffered");
    // Two locks, two looks for a newer record, two values, the timestamp, the look at the
    // primary's lock and its record, which commits the transaction: 9 calls of 2 points. Its
    // lock goes; then the second key's record is refused.
    fail_at(21);
    assert_eq!(caught(|| txn.commit()), "the device failed");
    assert_eq!(
        passed().last().map(String::as_str),
        Some("before put_write(b)")
    );
    let (a, b) = (get(&db, "a"), get(&db, "b"));
    assert!(
        matches!((&a, &b), (Ok(a), Ok(b)) if a == b),
        "half of the transaction can be read: a answers {a:?}, b {b:?}"
    );
}

/// A panic at the first point of the commit, at the second, and so on to the last.
fn every_point(refused: bool) {
    let points: Vec<_> = (1..)
        .map(|n| commit_failing_at(n, refused))
        .map_while(|(at, left)| Some((at?, left)))
        .collect();
    let with = |what| points.iter().filter(|(_, l)| l.contains(&what)).count();
    println!(
        "D-1: a commit that {}, a panic at each of its {} points: locks left after {}, the \
         watermark held after {}, the in-flight entry after {}, values after {}, half of the \
         commit after {}",
        if refused {
            "is refused"
        } else {
            "goes through"
        },
        points.len(),
        with("locks"),
        with("the watermark"),
        with("the in-flight entry"),
        with("values"),
        with("half of the commit")
    );
    let table = points
        .iter()
        .map(|(at, l)| format!("{at}: {}", l.join(", ")));
    let table = table.collect::<Vec<_>>().join("\n");
    assert!(
        points.iter().all(|(_, left)| left.is_empty()),
        "what a panic at each point leaves for good:\n{table}"
    );
}

#[test]
fn a_panic_at_any_point_of_a_commit_leaves_nothing() {
    every_point(false);
}

#[test]
fn a_panic_at_any_point_of_a_refused_commit_leaves_nothing() {
    every_point(true);
}

#[test]
fn a_drop_on_a_failing_device_holds_no_watermark_back() {
    let db = on_a_device();
    let mut txn = db.begin();
    let start_ts = txn.start_ts();
    txn.write("k", b"new".to_vec()).expect("buffered");
    // Nobody commits it, and the device fails at the first thing it is asked.
    fail_at(1);
    drop(txn);
    assert_eq!(passed(), Vec::<String>::new(), "the drop asked the device");
    fail_at(0);
    put(&db, "k", "v").expect("no rival");
    let watermark = db.gc_watermark();
    assert!(
        watermark > start_ts,
        "no transaction is open and the watermark is {watermark}, the start of the one that was \
         dropped"
    );
}
