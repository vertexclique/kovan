//! D-10: the document of `KovanMVCC::mark_txn_applied` said "No-op unless `external_apply`", and
//! the call removes the registration in either mode. The sentence now says what the call does,
//! and this test holds the call to it. The two other sentences of D-10 are about the inside of
//! the crate and are checked by reading.

use kovan_mvcc::KovanMVCC;

#[test]
fn mark_txn_applied_removes_the_registration_without_external_apply_too() {
    let db = KovanMVCC::new();
    let txn = db.begin();
    db.inflight_writes().register(txn.txn_id(), txn.start_ts());
    db.mark_txn_applied(txn.txn_id());
    assert!(
        db.inflight_writes().is_empty(),
        "the call removes the transaction's in-flight registration, as its document says"
    );
}
