//! With every thread ID in use, a map is made and dropped on a thread that holds none: only a
//! `pin()` needs an ID. The cases run in processes of their own (see
//! `kovan/tests/support/no_id.rs`).

#![cfg(not(miri))]

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/no_id.rs"]
mod no_id;

use kovan_map::{HashMap, HopscotchMap};
use no_id::thread_exit::{self, Val};
use no_id::{
    Holder, assert_no_id_left, assert_said_no_id, hand_out_every_id, in_a_process_of_its_own,
    is_child, with_no_id,
};
use std::sync::Arc;

/// A value with a tag to compare and a tracked [`Val`]: a clone has the tag and a new `Val`.
#[derive(Clone)]
struct Tagged {
    tag: u64,
    _val: Val,
}

impl std::fmt::Debug for Tagged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.tag.fmt(f)
    }
}

impl PartialEq for Tagged {
    fn eq(&self, other: &Self) -> bool {
        self.tag == other.tag
    }
}

impl Tagged {
    fn new(tag: u64) -> Self {
        Tagged {
            tag,
            _val: Val::new(),
        }
    }
}

/// Every operation of one map type that pins, on a thread with no ID: it says so, the values
/// it was given are dropped, and the map is as it was and still works.
macro_rules! check_pin_first {
    ($map:ident, $holder:expr) => {{
        type Map = $map<u64, Tagged>;
        let holder: &Holder = $holder;
        let base = thread_exit::live();
        let map = Arc::new(holder.run(|| {
            let map: Map = $map::with_capacity(64);
            for k in 0..8 {
                map.insert(k, Tagged::new(k));
            }
            map
        }));
        let held = thread_exit::live();

        // Each operation is given its own values; all are gone once it panicked.
        macro_rules! says_no_id {
            ($what:literal, |$m:ident| $op:expr) => {{
                let $m = Arc::clone(&map);
                let said = with_no_id(move || {
                    let _ = $op;
                });
                assert_said_no_id(said, $what);
                assert_eq!(thread_exit::live(), held, "{} kept or lost a value", $what);
            }};
        }
        let v = || Tagged::new(100);
        says_no_id!("get", |m| m.get(&1));
        says_no_id!("contains_key", |m| m.contains_key(&1));
        let new = v();
        says_no_id!("insert of a new key", |m| m.insert(100, new));
        let new = v();
        says_no_id!("insert of a present key", |m| m.insert(1, new));
        let new = v();
        says_no_id!("insert_if_absent", |m| m.insert_if_absent(100, new));
        let new = v();
        says_no_id!("get_or_insert", |m| m.get_or_insert(100, new));
        says_no_id!("remove", |m| m.remove(&1));
        says_no_id!("force_remove", |m| m.force_remove(&1));
        says_no_id!("remove_if", |m| m.remove_if(&1, |_| true));
        let expected = v();
        says_no_id!("compare_and_remove", |m| m
            .compare_and_remove(&1, &expected));
        let new = v();
        says_no_id!("replace_if", |m| m.replace_if(1, new, |_| true));
        let (expected, new) = (v(), v());
        says_no_id!("compare_and_swap", |m| m
            .compare_and_swap(1, &expected, new));
        let new = v();
        says_no_id!("compute", |m| m.compute(100, move |_| Some(new)));
        let new = [(100, v()), (101, v())];
        says_no_id!("extend", |m| m.extend(new));
        says_no_id!("clear", |m| m.clear());
        says_no_id!("iter", |m| m.iter().count());
        says_no_id!("keys", |m| m.keys().count());
        says_no_id!("values", |m| m.values().count());
        says_no_id!("capacity", |m| m.capacity());
        says_no_id!("fmt", |m| format!("{m:?}"));
        says_no_id!("clone", |m| (*m).clone());
        says_no_id!("eq", |m| *m == *m);
        let new = [(100, v()), (101, v())];
        let said = with_no_id(move || drop(new.into_iter().collect::<Map>()));
        assert_said_no_id(said, "from_iter");
        assert_eq!(thread_exit::live(), held, "from_iter kept or lost a value");

        // As it was, and it still works: a clear, then inserts that grow it.
        holder.run(move || {
            let mut entries: Vec<(u64, u64)> = map.iter().map(|(k, v)| (k, v.tag)).collect();
            entries.sort_unstable();
            assert_eq!(entries, (0..8).map(|k| (k, k)).collect::<Vec<_>>());
            assert_eq!(map.len(), 8);
            map.clear();
            assert!(map.is_empty());
            for k in 0..200 {
                assert!(map.insert(k, Tagged::new(k)).is_none());
            }
            assert!(map.capacity() > 64, "the map no longer grows");
            drop(map);
            thread_exit::balanced(base, "the operations with no thread ID");
        });
    }};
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
    check_pin_first!(HashMap, &holders[0]);
    // The chained map reads its table for its length, so `len` needs an ID.
    let map = Arc::new(holders[0].run(HashMap::<u64, u64>::new));
    let m = Arc::clone(&map);
    assert_said_no_id(with_no_id(move || m.len()), "len");
    assert_said_no_id(with_no_id(move || map.is_empty()), "is_empty");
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
    check_pin_first!(HopscotchMap, &holders[0]);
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

/// `into_iter` and the iterator it returns own the map alone, so a thread with no ID takes it
/// apart: every entry once, and a drop half way drops the rest once.
#[test]
#[ignore = "run by into_iter_needs_no_thread_id, in a process of its own"]
fn case_into_iter_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    const KEYS: u64 = 200;
    macro_rules! check {
        ($map:ident) => {{
            // Every entry, then a drop after half of them.
            for take in [usize::MAX, KEYS as usize / 2] {
                let base = thread_exit::live();
                let map = holders[0].run(|| {
                    // Grown, so there are replaced tables and chains.
                    let map: $map<u64, Tagged> = $map::with_capacity(64);
                    for k in 0..KEYS {
                        map.insert(k, Tagged::new(k));
                    }
                    map
                });
                let taken = with_no_id(move || {
                    let mut entries = map.into_iter();
                    let taken: Vec<(u64, u64)> = entries
                        .by_ref()
                        .take(take)
                        .map(|(k, v)| (k, v.tag))
                        .collect();
                    if take == usize::MAX {
                        assert!(entries.next().is_none(), "an entry after the end");
                    }
                    drop(entries);
                    taken
                })
                .expect("into_iter needed a thread ID");
                assert_eq!(taken.len(), take.min(KEYS as usize), "entries yielded");
                assert!(
                    taken.iter().all(|(k, tag)| k == tag),
                    "a key with another's value"
                );
                let keys: std::collections::BTreeSet<u64> = taken.iter().map(|e| e.0).collect();
                assert_eq!(keys.len(), taken.len(), "a key yielded twice");
                holders[0].run(move || thread_exit::balanced(base, "into_iter with no thread ID"));
            }
            // An empty map.
            let map = holders[0].run($map::<u64, Tagged>::new);
            let count = with_no_id(move || map.into_iter().count());
            assert_eq!(count, Ok(0));
        }};
    }
    check!(HashMap);
    check!(HopscotchMap);
}

#[test]
fn into_iter_needs_no_thread_id() {
    in_a_process_of_its_own("case_into_iter_with_no_id_left");
}
