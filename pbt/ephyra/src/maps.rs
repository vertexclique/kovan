//! `HashMap` and `HopscotchMap` as one subject, with kovan-map's hasher or a chosen one.

use crate::Tracked;
use crate::hashers::{Chosen, Hashing, Maps};
use kovan_map::{HashMap, HopscotchMap};
use std::hash::Hash;

/// The operations the two maps share.
pub trait Subject<K, V>: Sized + Clone + PartialEq + Sync {
    /// The map's type.
    const NAME: &'static str;
    /// Which of the two maps.
    const MAP: Maps;
    /// A map made with `capacity`. A map with kovan-map's hasher ignores `hashing`.
    fn made(capacity: usize, hashing: Hashing) -> Self;
    /// The least capacity of a map made with `first`.
    fn floor_of(first: usize) -> usize;
    /// The map's capacity.
    fn capacity(&self) -> usize;
    /// Whether the capacity is one the map's documentation allows, `first` being the one it
    /// was made with.
    fn capacity_holds(&self, first: usize) -> bool;
    /// The map's `len`.
    fn len(&self) -> usize;
    /// The map's `is_empty`.
    fn is_empty(&self) -> bool;
    /// The map's `get`.
    fn get(&self, key: &K) -> Option<V>;
    /// The map's `contains_key`.
    fn contains_key(&self, key: &K) -> bool;
    /// The map's `insert`.
    fn insert(&self, key: K, value: V) -> Option<V>;
    /// The map's `insert_if_absent`.
    fn insert_if_absent(&self, key: K, value: V) -> Option<V>;
    /// The map's `get_or_insert`.
    fn get_or_insert(&self, key: K, value: V) -> V;
    /// The map's `remove`.
    fn remove(&self, key: &K) -> Option<V>;
    /// The map's `force_remove`.
    fn force_remove(&self, key: &K) -> Option<V>;
    /// The map's `remove_if`.
    fn remove_if(&self, key: &K, pred: impl FnOnce(&V) -> bool) -> Option<V>;
    /// The map's `compare_and_remove`.
    fn compare_and_remove(&self, key: &K, expected: &V) -> Option<V>;
    /// The map's `replace_if`.
    fn replace_if(&self, key: K, value: V, pred: impl FnOnce(&V) -> bool) -> Result<V, Option<V>>;
    /// The map's `compare_and_swap`.
    fn compare_and_swap(&self, key: K, expected: &V, value: V) -> Result<V, Option<V>>;
    /// The map's `compute`.
    fn compute(&self, key: K, f: impl FnOnce(Option<&V>) -> Option<V>) -> Option<V>;
    /// The map's `extend`.
    fn extend(&self, entries: Vec<(K, V)>);
    /// What the map's iterator yields.
    fn entries(&self) -> Vec<(K, V)>;
    /// The map's `keys`.
    fn keys(&self) -> Vec<K>;
    /// The map's `values`.
    fn values(&self) -> Vec<V>;
    /// What the map's owned iterator yields.
    fn into_entries(self) -> Vec<(K, V)>;
    /// The map's `clear`.
    fn clear(&self);
    /// What `f` makes of the key's value. The hopscotch map reads it where it is
    /// (`get_with`); the chained map has no such read, and clones.
    fn read<R>(&self, key: &K, f: impl FnOnce(&V) -> R) -> Option<R>;
    /// `f` on every entry, until one call answers an error. The hopscotch map reads them
    /// where they are (`try_for_each`); the chained map clones.
    fn each<E>(&self, f: impl FnMut(&K, &V) -> Result<(), E>) -> Result<(), E>;
}

macro_rules! subject {
    (
        $map:ident, $kind:ident, [$($eq:tt)*],
        |$capacity:ident, $hashing:ident| $made:expr,
        |$floor:ident| $floor_of:expr,
        |$of:ident, $first:ident| $capacity_holds:expr,
        |$read_map:ident, $read_key:ident, $read_f:ident| $read:expr,
        |$each_map:ident, $each_f:ident| $each:expr
    ) => {
        impl<K, V> Subject<K, V> for $map<K, V $($eq)*>
        where
            K: Hash + Eq + Clone + Send + Sync + 'static,
            V: Clone + PartialEq + Send + Sync + 'static,
        {
            const NAME: &'static str = stringify!($map);
            const MAP: Maps = Maps::$kind;
            fn made($capacity: usize, $hashing: Hashing) -> Self {
                $made
            }
            fn floor_of($floor: usize) -> usize {
                $floor_of
            }
            fn capacity(&self) -> usize {
                $map::capacity(self)
            }
            fn capacity_holds(&self, $first: usize) -> bool {
                let $of = self;
                $capacity_holds
            }
            fn len(&self) -> usize {
                $map::len(self)
            }
            fn is_empty(&self) -> bool {
                $map::is_empty(self)
            }
            fn get(&self, key: &K) -> Option<V> {
                $map::get(self, key)
            }
            fn contains_key(&self, key: &K) -> bool {
                $map::contains_key(self, key)
            }
            fn insert(&self, key: K, value: V) -> Option<V> {
                $map::insert(self, key, value)
            }
            fn insert_if_absent(&self, key: K, value: V) -> Option<V> {
                $map::insert_if_absent(self, key, value)
            }
            fn get_or_insert(&self, key: K, value: V) -> V {
                $map::get_or_insert(self, key, value)
            }
            fn remove(&self, key: &K) -> Option<V> {
                $map::remove(self, key)
            }
            fn force_remove(&self, key: &K) -> Option<V> {
                $map::force_remove(self, key)
            }
            fn remove_if(&self, key: &K, pred: impl FnOnce(&V) -> bool) -> Option<V> {
                $map::remove_if(self, key, pred)
            }
            fn compare_and_remove(&self, key: &K, expected: &V) -> Option<V> {
                $map::compare_and_remove(self, key, expected)
            }
            fn replace_if(
                &self,
                key: K,
                value: V,
                pred: impl FnOnce(&V) -> bool,
            ) -> Result<V, Option<V>> {
                $map::replace_if(self, key, value, pred)
            }
            fn compare_and_swap(&self, key: K, expected: &V, value: V) -> Result<V, Option<V>> {
                $map::compare_and_swap(self, key, expected, value)
            }
            fn compute(&self, key: K, f: impl FnOnce(Option<&V>) -> Option<V>) -> Option<V> {
                $map::compute(self, key, f)
            }
            fn extend(&self, entries: Vec<(K, V)>) {
                $map::extend(self, entries)
            }
            fn entries(&self) -> Vec<(K, V)> {
                self.iter().collect()
            }
            fn keys(&self) -> Vec<K> {
                $map::keys(self).collect()
            }
            fn values(&self) -> Vec<V> {
                $map::values(self).collect()
            }
            fn into_entries(self) -> Vec<(K, V)> {
                self.into_iter().collect()
            }
            fn clear(&self) {
                $map::clear(self)
            }
            fn read<R>(&self, $read_key: &K, $read_f: impl FnOnce(&V) -> R) -> Option<R> {
                let $read_map = self;
                $read
            }
            fn each<E>(&self, $each_f: impl FnMut(&K, &V) -> Result<(), E>) -> Result<(), E> {
                let $each_map = self;
                $each
            }
        }
    };
}

// "It grows when its load passes 3/4 and shrinks below 1/4, never under its initial capacity."
macro_rules! chained {
    ([$($eq:tt)*], |$capacity:ident, $hashing:ident| $made:expr) => {
        subject!(
            HashMap, Chained, [$($eq)*],
            |$capacity, $hashing| $made,
            |first| first.next_power_of_two().max(64),
            |map, first| map.capacity() >= first,
            |map, key, f| map.get(key).map(|value| f(&value)),
            |map, f| {
                let mut f = f;
                map.iter().try_for_each(|(key, value)| f(&key, &value))
            }
        );
    };
}

// Open addressing: an entry has a slot.
macro_rules! hopscotch {
    ([$($eq:tt)*], |$capacity:ident, $hashing:ident| $made:expr) => {
        subject!(
            HopscotchMap, Hopscotch, [$($eq)*],
            |$capacity, $hashing| $made,
            |_first| 64,
            |map, _first| map.capacity() >= map.len(),
            |map, key, f| map.get_with(key, f),
            |map, f| map.try_for_each(f)
        );
    };
}

chained!([], |capacity, _hashing| HashMap::with_capacity(capacity));
chained!([, Chosen], |capacity, hashing| {
    HashMap::with_capacity_and_hasher(capacity, Chosen(hashing))
});
hopscotch!([], |capacity, _hashing| HopscotchMap::with_capacity(
    capacity
));
hopscotch!([, Chosen], |capacity, hashing| {
    HopscotchMap::with_capacity_and_hasher(capacity, Chosen(hashing))
});

/// The tag of a value that may be there.
pub fn tag(value: Option<Tracked>) -> Option<u64> {
    value.map(|value| value.tag())
}

/// The tags of what a conditional replace answered.
pub fn tags(result: Result<Tracked, Option<Tracked>>) -> Result<u64, Option<u64>> {
    result.map(|value| value.tag()).map_err(tag)
}

/// The values' tags, sorted.
pub fn sorted_tags(values: Vec<Tracked>) -> Vec<u64> {
    let mut tags: Vec<u64> = values.iter().map(Tracked::tag).collect();
    tags.sort_unstable();
    tags
}

/// The entries' tags, sorted.
pub fn sorted_entries(entries: Vec<(Tracked, Tracked)>) -> Vec<(u64, u64)> {
    let mut tags: Vec<(u64, u64)> = entries
        .iter()
        .map(|(key, value)| (key.tag(), value.tag()))
        .collect();
    tags.sort_unstable();
    tags
}
