//! D-8: the 33rd key of one hash has no slot in a hopscotch table of any size (a home has 32), and
//! an insert that finds no room doubles the table and tries again: it never returns, and the table
//! doubles until memory ends.
//!
//! `HopscotchMap::insert`: "Inserts a key-value pair into the map, returning the value it
//! replaced". No documentation names a limit on keys of one hash.

mod common;

use common::{Constant, DEADLINE, Key, holds_within, on_eq};
use kovan_map::{HashMap, HopscotchMap};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

/// 1,024 times the table the 32 keys fit in.
const TOO_MANY: usize = 1 << 16;

#[test]
fn the_33rd_key_of_a_hash_goes_into_the_hopscotch_map() {
    static MAP: LazyLock<HopscotchMap<Key, u64, Constant>> =
        LazyLock::new(|| HopscotchMap::with_capacity_and_hasher(64, Constant));
    static GIVE_UP: AtomicBool = AtomicBool::new(false);
    for n in 0..32 {
        MAP.insert(Key(n), n);
    }
    // Control: 32 keys of a hash fit in the table they started in.
    assert_eq!((MAP.len(), MAP.capacity()), (32, 64));

    let insert = thread::spawn(|| {
        // The only way out of the insert, for the end of the test.
        on_eq(|_, _| assert!(!GIVE_UP.load(Ordering::SeqCst), "the test ends this insert"));
        MAP.insert(Key(32), 32)
    });
    assert!(
        holds_within(DEADLINE, || insert.is_finished()
            || MAP.capacity() >= TOO_MANY),
        "the insert neither returned nor grew the table"
    );
    let capacity = MAP.capacity();
    GIVE_UP.store(true, Ordering::SeqCst);
    let returned = insert.join().is_ok();
    assert!(
        returned && capacity < TOO_MANY,
        "33 keys of one hash: the table has {capacity} buckets and the insert goes on"
    );
}

#[test]
fn control_the_chained_map_takes_it() {
    let map = HashMap::with_capacity_and_hasher(64, Constant);
    for n in 0..48u64 {
        map.insert(Key(n), n);
    }
    assert_eq!((map.len(), map.capacity()), (48, 64));
}
