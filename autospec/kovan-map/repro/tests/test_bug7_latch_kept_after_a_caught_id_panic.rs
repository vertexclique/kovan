//! D-7: `clear` takes the map's latch and then pins. A thread's first `pin()` panics when every
//! thread ID is handed out; when the caller catches that panic, the latch stays taken for good:
//! every write of the hopscotch map and every `clear` of either map waits for it, and a chained
//! map never grows again.

mod common;

use common::{GRACE, Identity, hand_out_every_id, message, returns_within};
use kovan_map::{HashMap, HopscotchMap};
use std::sync::LazyLock;
use std::thread;

static CHAINED: LazyLock<HashMap<u64, u64, Identity>> =
    LazyLock::new(|| HashMap::with_capacity_and_hasher(64, Identity));
static HOPSCOTCH: LazyLock<HopscotchMap<u64, u64, Identity>> =
    LazyLock::new(|| HopscotchMap::with_capacity_and_hasher(64, Identity));

/// Calls `clear` as a new thread's first use of kovan: whether it panicked for want of an ID.
fn clear_without_an_id(clear: fn()) -> bool {
    thread::spawn(move || std::panic::catch_unwind(clear))
        .join()
        .expect("the panic was not caught")
        .is_err_and(|panic| message(panic).contains("exceeded maximum thread count"))
}

#[test]
fn a_map_works_on_after_a_clear_that_found_no_thread_id() {
    CHAINED.insert(1, 1);
    HOPSCOTCH.insert(1, 1);

    // Control: with an ID free, a clear of each map and the calls below return.
    assert!(!clear_without_an_id(|| CHAINED.clear()));
    assert!(!clear_without_an_id(|| HOPSCOTCH.clear()));
    assert!(returns_within(GRACE, || CHAINED.clear()).is_some());
    assert!(returns_within(GRACE, || HOPSCOTCH.insert(1, 1)).is_some());

    let holders = hand_out_every_id(4);
    assert!(
        clear_without_an_id(|| CHAINED.clear()) && clear_without_an_id(|| HOPSCOTCH.clear()),
        "an ID was left: the case was not reached"
    );
    // IDs are free again, for the calls below.
    holders.release();

    let mut stuck = Vec::new();
    if returns_within(GRACE, || CHAINED.clear()).is_none() {
        stuck.push("a clear of the chained map");
    }
    if returns_within(GRACE, || HOPSCOTCH.insert(2, 2)).is_none() {
        stuck.push("an insert into the hopscotch map");
    }
    let grown = returns_within(GRACE, || {
        CHAINED.extend((0..10_000).map(|n| (n, n)));
        CHAINED.capacity()
    });
    if grown.is_none_or(|capacity| capacity == 64) {
        stuck.push("the growth of the chained map past 64 buckets at 10,000 entries");
    }
    assert!(stuck.is_empty(), "after {GRACE:?} not done: {stuck:?}");
}
