//! With every thread ID in use, a map is made and dropped on a thread that holds none: only a
//! `pin()` needs an ID. The cases run in processes of their own (see
//! `kovan/tests/support/no_id.rs`).

#![cfg(not(miri))]

#[cfg(not(feature = "std"))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/no_id.rs"]
mod no_id;

use kovan_map::{HashMap, HopscotchMap};
use no_id::thread_exit::{self, Val};
use no_id::{
    Holder, assert_no_id_left, hand_out_every_id, in_a_process_of_its_own, is_child, with_no_id,
};

/// A value with a tag to compare and a tracked [`Val`]: a clone has the tag and a new `Val`.
#[derive(Clone)]
struct Tagged {
    tag: u64,
    _val: Val,
}

impl Tagged {
    fn new(tag: u64) -> Self {
        Tagged {
            tag,
            _val: Val::new(),
        }
    }
}

/// The drops and the constructors of one map type.
macro_rules! check_map {
    ($map:ident, $holder:expr) => {{
        let holder: &Holder = $holder;
        let base = thread_exit::live();

        // A map that grew (it retired tables) and removed entries (it retired nodes), one
        // that never did, and an empty one.
        let maps = holder.run(|| {
            let grown: $map<u64, Tagged> = $map::with_capacity(64);
            for k in 0..400 {
                grown.insert(k, Tagged::new(k));
            }
            for k in 0..50 {
                grown.remove(&k);
            }
            let small: $map<u64, Tagged> = $map::with_capacity(64);
            for k in 0..8 {
                small.insert(k, Tagged::new(k));
            }
            assert_eq!(grown.get(&100).map(|v| v.tag), Some(100));
            (grown, small, $map::<u64, Tagged>::new())
        });
        with_no_id(move || drop(maps)).expect("a map's drop needed a thread ID");
        holder.run(move || thread_exit::balanced(base, "the drop of a map"));

        with_no_id(|| {
            drop($map::<u64, u64>::new());
            drop($map::<u64, u64>::with_capacity(128));
            drop($map::<u64, u64>::default());
            let map: $map<u64, u64> = $map::with_hasher(Default::default());
            let _ = map.hasher();
            drop($map::<u64, u64>::with_capacity_and_hasher(
                64,
                map.hasher().clone(),
            ));
        })
        .expect("making a map needed a thread ID");
    }};
}

#[test]
#[ignore = "run by a_hashmap_needs_no_thread_id_to_be_made_or_dropped, in a process of its own"]
fn case_a_hashmap_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    check_map!(HashMap, &holders[0]);
}

#[test]
fn a_hashmap_needs_no_thread_id_to_be_made_or_dropped() {
    in_a_process_of_its_own("case_a_hashmap_with_no_id_left");
}

#[test]
#[ignore = "run by a_hopscotch_map_needs_no_thread_id_to_be_made_or_dropped, in a process of its own"]
fn case_a_hopscotch_map_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    check_map!(HopscotchMap, &holders[0]);
    let empty = with_no_id(|| {
        let map = HopscotchMap::<u64, u64>::new();
        (map.len(), map.is_empty())
    });
    assert_eq!(empty, Ok((0, true)), "len needed a thread ID");
}

#[test]
fn a_hopscotch_map_needs_no_thread_id_to_be_made_or_dropped() {
    in_a_process_of_its_own("case_a_hopscotch_map_with_no_id_left");
}

/// `into_iter` on a thread with no ID must not leak the map's values.
#[test]
#[ignore = "into_iter: awaiting the operator's choice"]
fn case_into_iter_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    macro_rules! check {
        ($map:ident) => {{
            let base = thread_exit::live();
            let map = holders[0].run(|| {
                let map: $map<u64, Tagged> = $map::with_capacity(64);
                for k in 0..8 {
                    map.insert(k, Tagged::new(k));
                }
                map
            });
            // It may answer or panic: either way every value is dropped.
            let _ = with_no_id(move || map.into_iter().count());
            holders[0].run(move || thread_exit::balanced(base, "into_iter with no thread ID"));
        }};
    }
    check!(HashMap);
    check!(HopscotchMap);
}

#[test]
#[ignore = "into_iter: awaiting the operator's choice"]
fn into_iter_with_no_thread_id_leaks_nothing() {
    in_a_process_of_its_own("case_into_iter_with_no_id_left");
}
