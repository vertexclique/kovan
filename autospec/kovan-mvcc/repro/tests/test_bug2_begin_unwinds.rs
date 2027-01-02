//! D-2: a panic of the oracle inside `begin` leaves a registration nobody owns, and no
//! collection watermark passes it again.
//!
//! `KovanMVCC::gc_watermark`: "The watermark a GC may collect versions below: no active
//! transaction reads below it, nor any that begins after. It is the least `start_ts` in the
//! active registry".

use kovan_mvcc::KovanMVCC;
use kovan_mvcc_autospec_repro::*;
use std::sync::Arc;

#[test]
fn a_begin_that_panicked_leaves_no_registration() {
    let db = KovanMVCC::with_oracle(Arc::new(Remote::default()));
    put(&db, "k", "v").expect("no rival");
    next_timestamp(|| panic!("the timestamp service is gone"));
    assert_eq!(caught(|| db.begin()), "the timestamp service is gone");
    let before = db.gc_watermark();
    for _ in 0..1000 {
        put(&db, "k", "v").expect("no rival");
    }
    let watermark = db.gc_watermark();
    let removed = collect(&db, "k", watermark);
    assert!(
        db.active_txns().is_empty() && watermark > before,
        "no transaction is open, {} is registered, and the watermark stays {watermark}: a \
         collection removed {removed} of 1001 versions",
        db.active_txns().len()
    );
}
