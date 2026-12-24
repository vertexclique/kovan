//! What a multi-version store holds, as a plain map.

use std::collections::BTreeMap;
use std::ops::Bound;

/// What was committed: key -> commit timestamp -> value, `None` for a delete.
#[derive(Debug, Clone)]
pub struct Versions<V>(BTreeMap<usize, BTreeMap<u64, Option<V>>>);

// Written out: a derive would ask the value to be `Default`.
impl<V> Default for Versions<V> {
    fn default() -> Self {
        Versions(BTreeMap::new())
    }
}

impl<V: Clone> Versions<V> {
    /// Records the writes of a commit at `ts`.
    pub fn commit(&mut self, ts: u64, writes: &BTreeMap<usize, Option<V>>) {
        for (&key, value) in writes {
            self.0.entry(key).or_default().insert(ts, value.clone());
        }
    }

    /// The state at `ts`: the value of the last version at or below it.
    pub fn at(&self, key: usize, ts: u64) -> Option<V> {
        let (_, value) = self.0.get(&key)?.range(..=ts).next_back()?;
        value.clone()
    }

    /// Whether some version of `key` lies above `after` and below `before`.
    pub fn between(&self, key: usize, after: u64, before: u64) -> bool {
        // A range of a `BTreeMap` panics on bounds that cross.
        after < before
            && self.0.get(&key).is_some_and(|versions| {
                versions
                    .range((Bound::Excluded(after), Bound::Excluded(before)))
                    .next()
                    .is_some()
            })
    }
}
