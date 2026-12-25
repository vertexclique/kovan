//! D-5: a commit with nothing buffered keeps the transaction in the in-flight registry, and
//! every later reader is pinned below it.
//!
//! `KovanMVCC`: "kovan unregisters it when its effects are durably visible (at `commit`
//! standalone, or via `mark_txn_applied` in external-apply mode)". `InflightWriteRegistry`:
//! "`commit`/`rollback` still unregister defensively".

use kovan_mvcc::KovanMVCC;
use kovan_mvcc_autospec_repro::*;

#[test]
fn an_empty_commit_leaves_the_in_flight_registry() {
    // Standalone: external apply is off.
    let db = KovanMVCC::new();
    let txn = db.begin();
    // The intent to write; no row matched, so nothing is buffered.
    db.inflight_writes().register(txn.txn_id(), txn.start_ts());
    txn.commit().expect("nothing to commit");
    let horizons: Vec<_> = (0..3)
        .map(|_| {
            put(&db, "k", "v").expect("no rival");
            let now = db.ts_oracle().get_timestamp();
            (now, db.safe_read_ts(now))
        })
        .collect();
    assert!(
        horizons.iter().all(|(now, horizon)| now == horizon),
        "the transaction has ended, {} is registered, and readers are pinned (now, horizon): \
         {horizons:?}",
        db.inflight_writes().len()
    );
}
