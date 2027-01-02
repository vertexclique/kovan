//! D-9: a key once written is never forgotten: its Delete record, its entries in the maps of
//! records and of data, and their locks stay after a collection.
//!
//! The crate's document: "`Storage::gc_writes` and `Storage::gc_data` collect versions below
//! `KovanMVCC::gc_watermark()`". A key whose latest version is a Delete below the watermark has
//! no version any transaction can read.

use kovan_mvcc::KovanMVCC;
use kovan_mvcc_autospec_repro::*;

#[global_allocator]
static ALLOCATOR: Counting = Counting;

#[test]
fn a_deleted_key_is_forgotten_once_collected() {
    let db = KovanMVCC::new();
    let mut held_at = Vec::new();
    let before = held();
    for batch in 0..4 {
        for n in 0..25_000 {
            let key = format!("session-{:08}", batch * 25_000 + n);
            put(&db, &key, "v").expect("no rival");
            let mut txn = db.begin();
            txn.delete(&key).expect("buffered");
            txn.commit().expect("no rival");
            collect(&db, &key, db.gc_watermark());
        }
        held_at.push(held().saturating_sub(before));
    }
    let keys = db.storage().scan_write_keys().len();
    println!(
        "D-9: bytes held after 25000, 50000, 75000 and 100000 keys written, deleted and \
         collected: {held_at:?}, {} a key",
        held_at[3] / 100_000
    );
    assert_eq!(
        keys, 0,
        "every key was deleted and collected, {keys} remain"
    );
}
