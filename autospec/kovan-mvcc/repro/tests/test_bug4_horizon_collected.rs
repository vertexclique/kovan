//! D-4: in external-apply mode a collection at `gc_watermark()` removes the version a registered
//! reader needs at the horizon `safe_read_ts` pinned it to.
//!
//! `KovanMVCC::gc_watermark`: "no active transaction reads below it". `KovanMVCC::safe_read_ts`:
//! "pin the read strictly below it (`min_ts - 1`), returning a consistent snapshot just before
//! it". `Txn::safe_read_ts`: "No collection at `KovanMVCC::gc_watermark` takes a version that a
//! read at an answer of this method needs [...] from the call until the transaction is
//! committed or dropped".

use kovan_mvcc::KovanMVCC;
use kovan_mvcc_autospec_repro::*;

fn external() -> KovanMVCC {
    let mut db = KovanMVCC::new();
    db.set_external_apply(true);
    db
}

/// A writer as the registry's document asks: registered before its commit timestamp exists.
fn write(db: &KovanMVCC, value: &str) -> u128 {
    let mut txn = db.begin_with_isolation(REPEATABLE_READ);
    let id = txn.txn_id();
    db.inflight_writes().register(id, txn.start_ts());
    txn.write("k", value.into()).expect("buffered");
    txn.commit().expect("no rival");
    id
}

#[test]
fn a_collection_keeps_the_version_at_a_pinned_horizon() {
    let db = external();
    db.mark_txn_applied(write(&db, "v1"));
    // Committed; its effects are on their way to the embedder's own store.
    let second = write(&db, "v2");
    let reader = db.begin_with_isolation(REPEATABLE_READ);
    let horizon = db.safe_read_ts(reader.start_ts());
    let before = value_at(&db, "k", horizon);
    assert_eq!(before.as_deref(), Some("v1"));
    let watermark = db.gc_watermark();
    let removed = collect(&db, "k", watermark);
    let after = value_at(&db, "k", horizon);
    db.mark_txn_applied(second);
    assert_eq!(
        after,
        before,
        "the reader is registered at {} and pinned to {horizon}; a collection at the watermark \
         {watermark} removed {removed} entries and its version with them",
        reader.start_ts()
    );
}

/// The writer above the answer is applied before the collection: nothing but the answer the
/// transaction holds is left to wait for.
#[test]
fn a_collection_keeps_the_version_at_a_held_horizon_after_the_writer_is_applied() {
    let db = external();
    db.mark_txn_applied(write(&db, "v1"));
    let second = write(&db, "v2");
    let mut reader = db.begin_with_isolation(REPEATABLE_READ);
    let horizon = reader.safe_read_ts();
    let before = value_at(&db, "k", horizon);
    assert_eq!(before.as_deref(), Some("v1"));
    db.mark_txn_applied(second);
    let watermark = db.gc_watermark();
    let removed = collect(&db, "k", watermark);
    assert_eq!(
        value_at(&db, "k", horizon),
        before,
        "the reader began at {} and holds {horizon}; a collection at the watermark {watermark} \
         removed {removed} entries and its version with them",
        reader.start_ts()
    );
}
