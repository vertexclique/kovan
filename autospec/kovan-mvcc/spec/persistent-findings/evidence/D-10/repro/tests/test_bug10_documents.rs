//! D-10: the document of `KovanMVCC::mark_txn_applied` says "No-op unless `external_apply`", and
//! the call removes the registration in either mode. The two other sentences of D-10 are about
//! the inside of the crate and are checked by reading.

use kovan_mvcc::KovanMVCC;

#[test]
fn mark_txn_applied_does_nothing_unless_external_apply() {
    let db = KovanMVCC::new();
    let txn = db.begin();
    db.inflight_writes().register(txn.txn_id(), txn.start_ts());
    db.mark_txn_applied(txn.txn_id());
    assert!(
        !db.inflight_writes().is_empty(),
        "external apply is off and the call removed the registration"
    );
}
