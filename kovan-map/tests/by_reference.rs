//! `HopscotchMap::get_with` and `try_for_each` read a map's entries where they are: no key and
//! no value is cloned, an absent key calls nothing, and a walk stops at its first error.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_map::HopscotchMap;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

thread_local! {
    /// The clones this thread made of a `Counted`.
    static CLONES: Cell<usize> = const { Cell::new(0) };
}

fn clones() -> usize {
    CLONES.with(Cell::get)
}

/// A key or a value that counts its clones.
#[derive(Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Counted(u64);

impl Clone for Counted {
    fn clone(&self) -> Self {
        CLONES.with(|clones| clones.set(clones.get() + 1));
        Counted(self.0)
    }
}

/// A map of `keys` entries, each key's value twice the key.
fn doubled(keys: u64) -> HopscotchMap<Counted, Counted> {
    let map = HopscotchMap::new();
    for key in 0..keys {
        map.insert(Counted(key), Counted(key * 2));
    }
    map
}

#[test]
fn get_with_reads_a_present_value_without_a_clone() {
    let map = doubled(1_000);
    let before = clones();
    for key in 0..1_000 {
        assert_eq!(map.get_with(&Counted(key), |value| value.0), Some(key * 2));
    }
    assert_eq!(clones(), before, "get_with cloned");
    // The counter does count: `get` clones the value it answers.
    assert_eq!(map.get(&Counted(7)), Some(Counted(14)));
    assert_eq!(clones(), before + 1);
}

#[test]
fn get_with_calls_nothing_for_an_absent_key() {
    let map = doubled(100);
    let mut called = false;
    let got = map.get_with(&Counted(100), |_| called = true);
    assert_eq!((got, called), (None, false));
    let empty: HopscotchMap<Counted, Counted> = HopscotchMap::new();
    assert_eq!(empty.get_with(&Counted(0), |value| value.0), None);
}

#[test]
fn get_with_takes_a_borrowed_form_of_the_key() {
    let map: HopscotchMap<String, Counted> = HopscotchMap::new();
    map.insert("one".to_string(), Counted(1));
    assert_eq!(map.get_with("one", |value| value.0), Some(1));
    assert_eq!(map.get_with("two", |value| value.0), None);
}

#[test]
fn get_with_sees_the_value_a_later_insert_put_there() {
    let map = doubled(10);
    map.insert(Counted(3), Counted(33));
    assert_eq!(map.get_with(&Counted(3), |value| value.0), Some(33));
    map.remove(&Counted(3));
    assert_eq!(map.get_with(&Counted(3), |value| value.0), None);
}

#[test]
fn a_closure_of_get_with_may_use_the_map() {
    let map = doubled(10);
    let got = map.get_with(&Counted(4), |value| {
        map.insert(Counted(100), Counted(value.0 + 1));
        map.remove(&Counted(4));
        // The value read is still there to be read, though its entry is gone from the map.
        (
            value.0,
            map.get(&Counted(100)),
            map.contains_key(&Counted(4)),
        )
    });
    assert_eq!(got, Some((8, Some(Counted(9)), false)));
}

#[test]
fn a_closure_of_get_with_may_grow_the_map_under_the_value_it_reads() {
    let map = doubled(10);
    let capacity = map.capacity();
    let got = map.get_with(&Counted(9), |value| {
        for key in 10..10_000 {
            map.insert(Counted(key), Counted(key * 2));
        }
        // The table the value was found in is no longer the map's: the value is still whole.
        value.0
    });
    assert_eq!(got, Some(18));
    assert!(map.capacity() > capacity, "the map did not grow");
    assert_eq!(map.len(), 10_000);
}

#[test]
fn a_closure_of_get_with_that_panics_leaves_the_map_as_it_was() {
    let map = doubled(10);
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        map.get_with(&Counted(5), |_| panic!("the closure's panic"))
    }));
    assert!(panicked.is_err());
    assert_eq!(map.len(), 10);
    assert_eq!(map.get_with(&Counted(5), |value| value.0), Some(10));
    assert_eq!(map.insert(Counted(5), Counted(0)), Some(Counted(10)));
}

#[test]
fn try_for_each_meets_every_entry_once_without_a_clone() {
    // 1,000 keys: the table has grown several times on the way.
    let map = doubled(1_000);
    let before = clones();
    let mut met = BTreeMap::new();
    let mut calls = 0usize;
    let walked: Result<(), ()> = map.try_for_each(|key, value| {
        calls += 1;
        met.insert(key.0, value.0);
        Ok(())
    });
    assert_eq!(clones(), before, "try_for_each cloned");
    assert_eq!(walked, Ok(()));
    assert_eq!(calls, 1_000, "an entry was met twice or not at all");
    assert!(
        met.iter()
            .map(|(k, v)| (*k, *v))
            .eq((0..1_000).map(|k| (k, k * 2)))
    );
}

#[test]
fn try_for_each_meets_what_iter_yields() {
    let map = doubled(300);
    for key in (0..300).step_by(3) {
        map.remove(&Counted(key));
    }
    let mut met = Vec::new();
    let walked: Result<(), ()> = map.try_for_each(|key, value| {
        met.push((key.0, value.0));
        Ok(())
    });
    assert_eq!(walked, Ok(()));
    let mut yielded: Vec<(u64, u64)> = map.iter().map(|(key, value)| (key.0, value.0)).collect();
    met.sort_unstable();
    yielded.sort_unstable();
    assert_eq!(met, yielded);
    assert_eq!(met.len(), 200);
}

#[test]
fn try_for_each_stops_at_its_first_error() {
    let map = doubled(100);
    let mut calls = 0usize;
    let stopped = map.try_for_each(|key, _| {
        calls += 1;
        if calls == 10 { Err(key.0) } else { Ok(()) }
    });
    assert_eq!(calls, 10, "the walk went on after an error");
    assert!(stopped.is_err_and(|key| key < 100));
}

#[test]
fn a_closure_of_try_for_each_may_grow_the_map_under_the_walk() {
    let map = doubled(100);
    let capacity = map.capacity();
    let mut met = BTreeMap::new();
    let mut next = 100u64;
    let walked: Result<(), ()> = map.try_for_each(|key, value| {
        // Every entry that was there when the walk began is met once, whatever the walk meets
        // of the entries its closure adds.
        if key.0 < 100 {
            assert_eq!(met.insert(key.0, value.0), None, "met twice");
        }
        for _ in 0..100 {
            map.insert(Counted(next), Counted(next * 2));
            next += 1;
        }
        Ok(())
    });
    assert_eq!(walked, Ok(()));
    assert!(map.capacity() > capacity, "the map did not grow");
    assert!(
        met.iter()
            .map(|(k, v)| (*k, *v))
            .eq((0..100).map(|k| (k, k * 2)))
    );
    assert_eq!(map.len() as u64, next);
}

#[test]
fn try_for_each_of_an_empty_map_calls_nothing() {
    let map: HopscotchMap<Counted, Counted> = HopscotchMap::new();
    let walked: Result<(), ()> = map.try_for_each(|_, _| panic!("an empty map has no entry"));
    assert_eq!(walked, Ok(()));
}

#[test]
fn a_closure_of_try_for_each_that_panics_leaves_the_map_as_it_was() {
    let map = doubled(50);
    let panicked = catch_unwind(AssertUnwindSafe(|| {
        map.try_for_each(|_, _| -> Result<(), ()> { panic!("the closure's panic") })
    }));
    assert!(panicked.is_err());
    assert_eq!(map.len(), 50);
    assert_eq!(map.iter().count(), 50);
    assert_eq!(map.insert(Counted(50), Counted(100)), None);
}
