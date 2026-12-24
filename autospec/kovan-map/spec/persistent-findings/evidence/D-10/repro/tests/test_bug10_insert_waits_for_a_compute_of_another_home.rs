//! D-10: an insert into a full neighborhood takes a slot that a running `compute` of another home
//! reserved for a free one: it moves nothing, fails to take the slot, and starts over, until that
//! compute's closure returns, though an entry it could move is there.
//!
//! `HopscotchMap::compute`: "A slow `f` stalls every writer of that home (and a resize) until it
//! returns". The insert here is of another home, and no resize runs.

mod common;

use common::{GRACE, Identity, Stop, holds_within};
use kovan_map::HopscotchMap;
use std::sync::LazyLock;
use std::thread;

/// 64 buckets with slots 0 to 32 taken but for slot 2: whether an insert of a key of home 0
/// returns while a compute's closure waits. The compute is of `computed`, absent.
macro_rules! insert_beside_a_compute {
    ($slot_2:expr, $computed:expr) => {{
        static MAP: LazyLock<HopscotchMap<u64, u64, Identity>> =
            LazyLock::new(|| HopscotchMap::with_capacity_and_hasher(64, Identity));
        static IN_CLOSURE: Stop = Stop::new();
        for key in [64, 1].into_iter().chain(3..=32) {
            MAP.insert(key, key);
        }
        if let Some(key) = $slot_2 {
            MAP.insert(key, key);
        }
        let compute = thread::spawn(|| {
            MAP.compute($computed, |_| {
                IN_CLOSURE.wait_here();
                None
            })
        });
        IN_CLOSURE.reached();
        let insert = thread::spawn(|| MAP.insert(128, 128));
        let returned = holds_within(GRACE, || insert.is_finished());
        IN_CLOSURE.open();
        compute.join().unwrap();
        insert.join().unwrap();
        assert_eq!((MAP.get(&128), MAP.capacity()), (Some(128), 64));
        returned
    }};
}

#[test]
fn an_insert_of_another_home_returns_while_a_compute_runs() {
    // The compute of key 65, of home 1, reserves slot 2.
    assert!(
        insert_beside_a_compute!(None::<u64>, 65),
        "after {GRACE:?} the insert of a key of home 0 waits for the compute of a key of home 1"
    );
}

#[test]
fn control_it_moves_an_entry_when_slot_2_holds_one() {
    // Key 65 is in slot 2 and cannot move as far as slot 33, the first free one: the insert moves
    // another entry there.
    assert!(insert_beside_a_compute!(Some(65), 40));
}

#[test]
fn control_a_compute_elsewhere_stops_no_insert() {
    assert!(insert_beside_a_compute!(None::<u64>, 40));
}
