//! `HashMap` and `HopscotchMap` against `std`'s ordered map.
//!
//! What is checked, and where kovan-map says so:
//!
//! - Every operation answers what its documentation says for the map's present contents, the
//!   conditional writes too (`remove_if`, `compare_and_remove`, `replace_if`,
//!   `compare_and_swap`, `compute`): their closure runs exactly once for a present key, and
//!   for `remove_if` and `replace_if` never for an absent one.
//! - `len` is "exact in quiescence"; an iterator yields every entry "exactly once"; a clone
//!   equals its map.
//! - `HopscotchMap::get_with` reads the value `get` answers, and `try_for_each` meets what
//!   `iter` yields and stops at its closure's first error.
//! - `HashMap` is "never under its initial capacity"; a hopscotch table has a slot per entry.
//! - Every key and value handed to a map is dropped exactly once, and none is cloned after
//!   it was freed (crate docs: "a replaced or removed entry is freed by kovan once no reader
//!   can reach it").
//! - On several threads: a thread working on keys of its own sees exactly the map it would
//!   see alone, while the others grow and shrink the table, and a walk it makes of the whole
//!   map meets each of its entries once ("an entry present from the iterator's creation to
//!   its end is yielded exactly once"); every increment made through
//!   `compute` is counted ("one atomic read-modify-write of the key"); of the threads racing
//!   for an absent key exactly one inserts it and the others get its value
//!   (`insert_if_absent`: "`None` exactly when this call linked the key's node").

use ephyra::prelude::*;
use kovan_map::{HashMap, HopscotchMap};
use kovan_pbt_ephyra::hashers::Hashing;
use kovan_pbt_ephyra::maps::{Subject, sorted_entries, sorted_tags, tag, tags};
use kovan_pbt_ephyra::{Ledger, Tracked, serial, together};
use std::cell::Cell;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Key(#[ephyra(gen = gens::int(0u16..=1023))] u16);

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Val(#[ephyra(gen = gens::int(0u64..=7))] u64);

/// What a `compute` answers for the key.
#[derive(Debug, Clone, Copy, Arbitrary)]
enum Change {
    Remove,
    Set(Val),
    /// One more than the present value, or one for an absent key.
    Bump,
}

impl Change {
    fn of(self, present: Option<u64>) -> Option<u64> {
        match self {
            Change::Remove => None,
            Change::Set(Val(value)) => Some(value),
            Change::Bump => Some(present.map_or(1, |value| value + 1)),
        }
    }
}

#[derive(Debug, Clone, Arbitrary)]
enum Op {
    Get(Key),
    Insert(Key, Val),
    Remove(Key),
    ContainsKey(Key),
    InsertIfAbsent(Key, Val),
    GetOrInsert(Key, Val),
    ForceRemove(Key),
    /// Removes a value at or above the bound.
    RemoveIf(Key, Val),
    CompareAndRemove(Key, Val),
    /// Replaces a value at or above the bound.
    ReplaceIf(Key, Val, Val),
    /// The expected value, then the new one.
    CompareAndSwap(Key, Val, Val),
    Compute(Key, Change),
    Extend(#[ephyra(gen = gens::vec((any::<Key>(), any::<Val>())).len(0..=48))] Vec<(Key, Val)>),
    Entries,
    Keys,
    Values,
    CloneMap,
    ClearMap,
    /// Removes every key the map holds, one by one: what lets a grown table shrink.
    RemoveAll,
}

#[derive(Debug, Clone, Arbitrary)]
struct Case {
    #[ephyra(gen = gens::pick_from(vec![1usize, 2, 8, 64]))]
    capacity: usize,
    /// How many keys the operations use: few, so that they meet; many, so that the table
    /// grows.
    #[ephyra(gen = gens::pick_from(vec![4u16, 32, 1024]))]
    keys: u16,
    #[ephyra(gen = gens::vec(any::<Op>()).len(0..=96))]
    ops: Vec<Op>,
}

/// What a run of a case reached: the generator is checked against it.
#[derive(Default)]
struct Reached {
    grew: bool,
    shrank: bool,
    removed_by_condition: bool,
    kept_by_condition: bool,
    replaced_by_condition: bool,
    computed_on_a_present_key: bool,
    computed_on_an_absent_key: bool,
}

fn follows_a_std_map<M: Subject<Tracked, Tracked>>(case: &Case) -> Reached {
    let _serial = serial();
    let ledger = Ledger::new();
    let make = |tag: u64| ledger.make(tag);
    let key_of = |Key(key): Key| u64::from(key % case.keys);
    let map = M::made(case.capacity, Hashing::Identity);
    let first_capacity = map.capacity();
    let mut model: BTreeMap<u64, u64> = BTreeMap::new();
    let mut reached = Reached::default();
    let name = M::NAME;

    for (at, op) in case.ops.iter().enumerate() {
        let capacity_before = map.capacity();
        match op {
            Op::Get(key) => {
                let key = key_of(*key);
                let got = tag(map.get(&make(key)));
                assert_eq!(got, model.get(&key).copied(), "{name} step {at}: {op:?}");
                let read = map.read(&make(key), Tracked::tag);
                assert_eq!(
                    read,
                    model.get(&key).copied(),
                    "{name} step {at}: {op:?}, by reference"
                );
            }
            Op::Insert(key, Val(value)) => {
                let key = key_of(*key);
                let got = tag(map.insert(make(key), make(*value)));
                assert_eq!(got, model.insert(key, *value), "{name} step {at}: {op:?}");
            }
            Op::Remove(key) => {
                let key = key_of(*key);
                let got = tag(map.remove(&make(key)));
                assert_eq!(got, model.remove(&key), "{name} step {at}: {op:?}");
            }
            Op::ContainsKey(key) => {
                let key = key_of(*key);
                let got = map.contains_key(&make(key));
                assert_eq!(got, model.contains_key(&key), "{name} step {at}: {op:?}");
            }
            Op::InsertIfAbsent(key, Val(value)) => {
                let key = key_of(*key);
                let expected = model.get(&key).copied();
                model.entry(key).or_insert(*value);
                let got = tag(map.insert_if_absent(make(key), make(*value)));
                assert_eq!(got, expected, "{name} step {at}: {op:?}");
            }
            Op::GetOrInsert(key, Val(value)) => {
                let key = key_of(*key);
                let expected = *model.entry(key).or_insert(*value);
                let got = map.get_or_insert(make(key), make(*value)).tag();
                assert_eq!(got, expected, "{name} step {at}: {op:?}");
            }
            Op::ForceRemove(key) => {
                let key = key_of(*key);
                let got = tag(map.force_remove(&make(key)));
                assert_eq!(got, model.remove(&key), "{name} step {at}: {op:?}");
            }
            Op::RemoveIf(key, Val(bound)) => {
                let key = key_of(*key);
                let present = model.get(&key).copied();
                let expected = present.filter(|value| value >= bound);
                if expected.is_some() {
                    model.remove(&key);
                }
                reached.removed_by_condition |= expected.is_some();
                reached.kept_by_condition |= present.is_some() && expected.is_none();
                let calls = Cell::new(0);
                let got = tag(map.remove_if(&make(key), |value| {
                    calls.set(calls.get() + 1);
                    value.tag() >= *bound
                }));
                assert_eq!(got, expected, "{name} step {at}: {op:?}");
                assert_eq!(
                    calls.get(),
                    usize::from(present.is_some()),
                    "{name} step {at}: {op:?} ran its predicate another number of times"
                );
            }
            Op::CompareAndRemove(key, Val(expected_value)) => {
                let key = key_of(*key);
                let expected = model.get(&key).copied().filter(|v| v == expected_value);
                if expected.is_some() {
                    model.remove(&key);
                }
                let got = tag(map.compare_and_remove(&make(key), &make(*expected_value)));
                assert_eq!(got, expected, "{name} step {at}: {op:?}");
            }
            Op::ReplaceIf(key, Val(value), Val(bound)) => {
                let key = key_of(*key);
                let present = model.get(&key).copied();
                let expected = match present {
                    Some(old) if old >= *bound => Ok(old),
                    refused => Err(refused),
                };
                if expected.is_ok() {
                    model.insert(key, *value);
                }
                reached.replaced_by_condition |= expected.is_ok();
                let calls = Cell::new(0);
                let got = tags(map.replace_if(make(key), make(*value), |old| {
                    calls.set(calls.get() + 1);
                    old.tag() >= *bound
                }));
                assert_eq!(got, expected, "{name} step {at}: {op:?}");
                assert_eq!(
                    calls.get(),
                    usize::from(present.is_some()),
                    "{name} step {at}: {op:?} ran its predicate another number of times"
                );
            }
            Op::CompareAndSwap(key, Val(expected_value), Val(value)) => {
                let key = key_of(*key);
                let expected = match model.get(&key).copied() {
                    Some(old) if old == *expected_value => Ok(old),
                    refused => Err(refused),
                };
                if expected.is_ok() {
                    model.insert(key, *value);
                }
                let got =
                    tags(map.compare_and_swap(make(key), &make(*expected_value), make(*value)));
                assert_eq!(got, expected, "{name} step {at}: {op:?}");
            }
            Op::Compute(key, change) => {
                let key = key_of(*key);
                let present = model.get(&key).copied();
                let expected = change.of(present);
                match expected {
                    Some(value) => model.insert(key, value),
                    None => model.remove(&key),
                };
                reached.computed_on_a_present_key |= present.is_some();
                reached.computed_on_an_absent_key |= present.is_none();
                let calls = Cell::new(0);
                let seen = Cell::new(None);
                let got = tag(map.compute(make(key), |value| {
                    calls.set(calls.get() + 1);
                    seen.set(value.map(Tracked::tag));
                    expected.map(make)
                }));
                assert_eq!(got, expected, "{name} step {at}: {op:?}");
                assert_eq!(
                    seen.get(),
                    present,
                    "{name} step {at}: {op:?} saw another value"
                );
                assert_eq!(
                    calls.get(),
                    1,
                    "{name} step {at}: {op:?} ran its closure again"
                );
            }
            Op::Extend(entries) => {
                let entries: Vec<(u64, u64)> = entries
                    .iter()
                    .map(|(key, Val(value))| (key_of(*key), *value))
                    .collect();
                model.extend(entries.iter().copied());
                map.extend(
                    entries
                        .into_iter()
                        .map(|(key, value)| (make(key), make(value)))
                        .collect(),
                );
            }
            Op::Entries => {
                let expected: Vec<(u64, u64)> = model.iter().map(|(k, v)| (*k, *v)).collect();
                assert_eq!(
                    sorted_entries(map.entries()),
                    expected,
                    "{name} step {at}: the iterator"
                );
                let mut met = Vec::new();
                let walked: Result<(), ()> = map.each(|key, value| {
                    met.push((key.tag(), value.tag()));
                    Ok(())
                });
                met.sort_unstable();
                assert_eq!(
                    (walked, met),
                    (Ok(()), expected.clone()),
                    "{name} step {at}: the walk by reference"
                );
                // It stops at the first error, which is its answer.
                let mut calls = 0usize;
                let stopped = map.each(|key, _| {
                    calls += 1;
                    Err(key.tag())
                });
                let some = usize::from(!expected.is_empty());
                assert_eq!(calls, some, "{name} step {at}: calls after an error");
                match stopped {
                    Ok(()) => assert!(expected.is_empty(), "{name} step {at}: no error"),
                    Err(key) => assert!(
                        expected.iter().any(|(k, _)| *k == key),
                        "{name} step {at}: the error of a walk names no key of the map"
                    ),
                }
            }
            Op::Keys => {
                let expected: Vec<u64> = model.keys().copied().collect();
                assert_eq!(sorted_tags(map.keys()), expected, "{name} step {at}: keys");
            }
            Op::Values => {
                let mut expected: Vec<u64> = model.values().copied().collect();
                expected.sort_unstable();
                assert_eq!(
                    sorted_tags(map.values()),
                    expected,
                    "{name} step {at}: values"
                );
            }
            Op::CloneMap => {
                let clone = map.clone();
                let expected: Vec<(u64, u64)> = model.iter().map(|(k, v)| (*k, *v)).collect();
                assert!(
                    clone == map,
                    "{name} step {at}: a clone differs from its map"
                );
                assert_eq!(
                    sorted_entries(clone.entries()),
                    expected,
                    "{name} step {at}: a clone's entries"
                );
            }
            Op::ClearMap => {
                map.clear();
                model.clear();
            }
            Op::RemoveAll => {
                for (key, value) in std::mem::take(&mut model) {
                    let got = tag(map.remove(&make(key)));
                    assert_eq!(got, Some(value), "{name} step {at}: {op:?} at key {key}");
                }
            }
        }
        assert_eq!(map.len(), model.len(), "{name} step {at}: len after {op:?}");
        assert_eq!(
            map.is_empty(),
            model.is_empty(),
            "{name} step {at}: is_empty after {op:?}"
        );
        assert!(
            map.capacity_holds(first_capacity),
            "{name} step {at}: capacity {} after {op:?}, {} entries, made with {first_capacity}",
            map.capacity(),
            map.len()
        );
        reached.grew |= map.capacity() > capacity_before;
        reached.shrank |= map.capacity() < capacity_before;
    }

    let expected: Vec<(u64, u64)> = model.iter().map(|(k, v)| (*k, *v)).collect();
    assert_eq!(
        sorted_entries(map.entries()),
        expected,
        "{name}: the entries left"
    );
    drop(map);
    ledger.settle(0, name);
    reached
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn a_hash_map_follows_a_std_map(case: Case) {
    follows_a_std_map::<HashMap<Tracked, Tracked>>(&case);
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn a_hopscotch_map_follows_a_std_map(case: Case) {
    follows_a_std_map::<HopscotchMap<Tracked, Tracked>>(&case);
}

/// The cases are worth running only if they reach what the properties are about: tables
/// that grow and shrink, conditions that hold and that refuse, both sides of `compute`.
fn the_cases_reach<M: Subject<Tracked, Tracked>>() {
    let mut reached = Reached::default();
    let cases = any::<Case>();
    let mut source = Source::new(7, 100);
    for _ in 0..600 {
        let case = cases.generate(&mut source);
        let one = follows_a_std_map::<M>(&case);
        reached.grew |= one.grew;
        reached.shrank |= one.shrank;
        reached.removed_by_condition |= one.removed_by_condition;
        reached.kept_by_condition |= one.kept_by_condition;
        reached.replaced_by_condition |= one.replaced_by_condition;
        reached.computed_on_a_present_key |= one.computed_on_a_present_key;
        reached.computed_on_an_absent_key |= one.computed_on_an_absent_key;
    }
    let name = M::NAME;
    assert!(reached.grew, "{name}: no case grew the table");
    assert!(reached.shrank, "{name}: no case shrank the table");
    assert!(reached.removed_by_condition, "{name}: no condition removed");
    assert!(reached.kept_by_condition, "{name}: no condition refused");
    assert!(
        reached.replaced_by_condition,
        "{name}: no condition replaced"
    );
    assert!(
        reached.computed_on_a_present_key,
        "{name}: no compute met its key"
    );
    assert!(
        reached.computed_on_an_absent_key,
        "{name}: no compute missed its key"
    );
}

#[test]
fn the_cases_grow_shrink_and_meet_the_conditions_of_a_hash_map() {
    the_cases_reach::<HashMap<Tracked, Tracked>>();
}

#[test]
fn the_cases_grow_shrink_and_meet_the_conditions_of_a_hopscotch_map() {
    the_cases_reach::<HopscotchMap<Tracked, Tracked>>();
}

/// One thread's operations on keys no other thread touches.
#[derive(Debug, Clone, Arbitrary)]
enum Own {
    Get(Key),
    Insert(Key, Val),
    Remove(Key),
    InsertIfAbsent(Key, Val),
    Bump(Key),
    CompareAndRemove(Key, Val),
    /// Walks the whole map, the other threads' entries too.
    Walk,
}

#[derive(Debug, Clone, Arbitrary)]
struct Crowd {
    #[ephyra(gen = gens::pick_from(vec![1usize, 8, 64]))]
    capacity: usize,
    #[ephyra(gen = gens::vec(gens::vec(any::<Own>()).len(0..=96)).len(2..=4))]
    threads: Vec<Vec<Own>>,
}

fn threads_on_keys_of_their_own_each_see_the_map_they_would_see_alone<
    M: Subject<Tracked, Tracked>,
>(
    crowd: Crowd,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let make = |tag: u64| ledger.make(tag);
    let map = M::made(crowd.capacity, Hashing::Identity);
    let name = M::NAME;

    let models = together(crowd.threads, |thread, ops| {
        let key_of = |Key(key): Key| ((thread as u64) << 16) | u64::from(key % 64);
        let mut model: BTreeMap<u64, u64> = BTreeMap::new();
        for (at, op) in ops.iter().enumerate() {
            match op {
                Own::Get(key) => {
                    let key = key_of(*key);
                    let got = tag(map.get(&make(key)));
                    assert_eq!(
                        got,
                        model.get(&key).copied(),
                        "{name} {thread}.{at}: {op:?}"
                    );
                    let read = map.read(&make(key), Tracked::tag);
                    assert_eq!(
                        read,
                        model.get(&key).copied(),
                        "{name} {thread}.{at}: {op:?}, by reference"
                    );
                }
                Own::Walk => {
                    // The thread's own entries stay as they are while it walks, whatever the
                    // other threads do to theirs and to the table: each is met once.
                    let mut met = Vec::new();
                    let walked: Result<(), ()> = map.each(|key, value| {
                        if key.tag() >> 16 == thread as u64 {
                            met.push((key.tag(), value.tag()));
                        }
                        Ok(())
                    });
                    met.sort_unstable();
                    let expected: Vec<(u64, u64)> = model.iter().map(|(k, v)| (*k, *v)).collect();
                    assert_eq!(
                        (walked, met),
                        (Ok(()), expected),
                        "{name} {thread}.{at}: {op:?}"
                    );
                }
                Own::Insert(key, Val(value)) => {
                    let key = key_of(*key);
                    let got = tag(map.insert(make(key), make(*value)));
                    assert_eq!(
                        got,
                        model.insert(key, *value),
                        "{name} {thread}.{at}: {op:?}"
                    );
                }
                Own::Remove(key) => {
                    let key = key_of(*key);
                    let got = tag(map.remove(&make(key)));
                    assert_eq!(got, model.remove(&key), "{name} {thread}.{at}: {op:?}");
                }
                Own::InsertIfAbsent(key, Val(value)) => {
                    let key = key_of(*key);
                    let expected = model.get(&key).copied();
                    model.entry(key).or_insert(*value);
                    let got = tag(map.insert_if_absent(make(key), make(*value)));
                    assert_eq!(got, expected, "{name} {thread}.{at}: {op:?}");
                }
                Own::Bump(key) => {
                    let key = key_of(*key);
                    let expected = Change::Bump.of(model.get(&key).copied());
                    model.insert(key, expected.unwrap_or_default());
                    let got = tag(map.compute(make(key), |value| {
                        Change::Bump.of(value.map(Tracked::tag)).map(make)
                    }));
                    assert_eq!(got, expected, "{name} {thread}.{at}: {op:?}");
                }
                Own::CompareAndRemove(key, Val(value)) => {
                    let key = key_of(*key);
                    let expected = model.get(&key).copied().filter(|v| v == value);
                    if expected.is_some() {
                        model.remove(&key);
                    }
                    let got = tag(map.compare_and_remove(&make(key), &make(*value)));
                    assert_eq!(got, expected, "{name} {thread}.{at}: {op:?}");
                }
            }
        }
        model
    });

    let expected: Vec<(u64, u64)> = models.into_iter().flatten().collect();
    assert_eq!(
        map.len(),
        expected.len(),
        "{name}: len after every thread ended"
    );
    assert_eq!(
        sorted_entries(map.entries()),
        expected,
        "{name}: the entries after every thread ended"
    );
    drop(map);
    ledger.settle(0, name);
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn threads_on_keys_of_their_own_each_see_the_hash_map_they_would_see_alone(crowd: Crowd) {
    threads_on_keys_of_their_own_each_see_the_map_they_would_see_alone::<HashMap<Tracked, Tracked>>(
        crowd,
    );
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn threads_on_keys_of_their_own_each_see_the_hopscotch_map_they_would_see_alone(crowd: Crowd) {
    threads_on_keys_of_their_own_each_see_the_map_they_would_see_alone::<
        HopscotchMap<Tracked, Tracked>,
    >(crowd);
}

const SHARED_KEYS: u16 = 4;

fn every_increment_of_a_shared_key_is_counted<M: Subject<Tracked, Tracked>>(bumps: Vec<Vec<Key>>) {
    let _serial = serial();
    let ledger = Ledger::new();
    let make = |tag: u64| ledger.make(tag);
    let key_of = |Key(key): Key| u64::from(key % SHARED_KEYS);
    let map = M::made(1, Hashing::Identity);
    let name = M::NAME;
    let mut expected: BTreeMap<u64, u64> = BTreeMap::new();
    for key in bumps.iter().flatten() {
        *expected.entry(key_of(*key)).or_default() += 1;
    }

    together(bumps, |thread, keys| {
        for key in keys {
            let counted = map.compute(make(key_of(key)), |value| {
                Change::Bump.of(value.map(Tracked::tag)).map(make)
            });
            assert!(
                counted.is_some(),
                "{name} thread {thread}: an increment answered nothing"
            );
        }
    });

    let expected: Vec<(u64, u64)> = expected.into_iter().collect();
    assert_eq!(
        sorted_entries(map.entries()),
        expected,
        "{name}: increments were lost"
    );
    drop(map);
    ledger.settle(0, name);
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn every_increment_of_a_shared_key_of_a_hash_map_is_counted(
    #[ephyra(gen = gens::vec(gens::vec(any::<Key>()).len(0..=64)).len(2..=4))] bumps: Vec<Vec<Key>>,
) {
    every_increment_of_a_shared_key_is_counted::<HashMap<Tracked, Tracked>>(bumps);
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn every_increment_of_a_shared_key_of_a_hopscotch_map_is_counted(
    #[ephyra(gen = gens::vec(gens::vec(any::<Key>()).len(0..=64)).len(2..=4))] bumps: Vec<Vec<Key>>,
) {
    every_increment_of_a_shared_key_is_counted::<HopscotchMap<Tracked, Tracked>>(bumps);
}

fn one_of_the_threads_racing_for_an_absent_key_inserts_it<M: Subject<Tracked, Tracked>>(
    threads: usize,
    keys: u64,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let make = |tag: u64| ledger.make(tag);
    let map = M::made(1, Hashing::Identity);
    let name = M::NAME;

    // What each thread got for each key: `None` when it inserted, the value it found otherwise.
    let answers = together((0..threads as u64).collect(), |_, thread| {
        (0..keys)
            .map(|key| tag(map.insert_if_absent(make(key), make(thread))))
            .collect::<Vec<_>>()
    });

    for key in 0..keys {
        let of_key: Vec<Option<u64>> = answers.iter().map(|thread| thread[key as usize]).collect();
        let winners: Vec<u64> = (0..threads as u64)
            .filter(|thread| of_key[*thread as usize].is_none())
            .collect();
        assert_eq!(
            winners.len(),
            1,
            "{name}: key {key} was inserted by {winners:?}"
        );
        let winner = winners[0];
        for (thread, answer) in of_key.iter().enumerate() {
            if thread as u64 != winner {
                assert_eq!(
                    *answer,
                    Some(winner),
                    "{name}: thread {thread} found another value under key {key}"
                );
            }
        }
        assert_eq!(tag(map.get(&make(key))), Some(winner), "{name}: key {key}");
    }
    assert_eq!(map.len(), keys as usize, "{name}: len after the race");
    drop(map);
    ledger.settle(0, name);
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn one_of_the_threads_racing_for_an_absent_key_of_a_hash_map_inserts_it(
    #[ephyra(gen = gens::int(2usize..=4))] threads: usize,
    #[ephyra(gen = gens::int(1u64..=64))] keys: u64,
) {
    one_of_the_threads_racing_for_an_absent_key_inserts_it::<HashMap<Tracked, Tracked>>(
        threads, keys,
    );
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn one_of_the_threads_racing_for_an_absent_key_of_a_hopscotch_map_inserts_it(
    #[ephyra(gen = gens::int(2usize..=4))] threads: usize,
    #[ephyra(gen = gens::int(1u64..=64))] keys: u64,
) {
    one_of_the_threads_racing_for_an_absent_key_inserts_it::<HopscotchMap<Tracked, Tracked>>(
        threads, keys,
    );
}
