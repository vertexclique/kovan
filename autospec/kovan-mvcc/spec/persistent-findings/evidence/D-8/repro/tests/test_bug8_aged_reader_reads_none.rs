//! D-8: a transaction `min_active_ts_bounded` leaves out reads "no value" for a key that has one
//! in its snapshot, once a collection used that bound.
//!
//! `Txn::read`: "the key's value in the snapshot, or `None` when it holds none there".

use kovan_mvcc::KovanMVCC;
use kovan_mvcc_autospec_repro::*;

#[test]
fn a_transaction_past_the_age_reads_its_snapshot_or_an_error() {
    let db = KovanMVCC::new();
    put(&db, "k", "v1").expect("no rival");
    let old = db.begin_with_isolation(REPEATABLE_READ);
    let first = old.read("k").expect("no lock").map(text);
    assert_eq!(first.as_deref(), Some("v1"));
    put(&db, "k", "v2").expect("no rival");
    put(&db, "k", "v3").expect("no rival");
    // A collection that does not wait for transactions older than 2.
    let now = db.ts_oracle().get_timestamp();
    let least = db.active_txns().min_active_ts_bounded(now, 2);
    collect(&db, "k", least.map_or(now, |ts| ts.min(now)));
    let again = old.read("k").map(|value| value.map(text));
    assert!(
        again.is_err() || again.as_ref().is_ok_and(|value| *value == first),
        "the snapshot read {first:?} and now reads {again:?}"
    );
}
