//! Both maps behind one set of traced calls.

use kovan_map::autospec as trace;
use std::cell::Cell;
use std::hash::{BuildHasher, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind, panic_any};

/// A key is its own hash.
#[derive(Clone, Copy, Default)]
pub struct Id;

pub struct IdHasher(u64);

impl BuildHasher for Id {
    type Hasher = IdHasher;
    fn build_hasher(&self) -> IdHasher {
        IdHasher(0)
    }
}

impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("the scenarios' keys are u64");
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

/// A value: a number, whose clone panics once when its thread asked for it ([`arm`]).
#[repr(transparent)]
pub struct Val(pub u64);

/// What an armed clone panics with.
pub struct Armed;

thread_local! {
    static CLONES_LEFT: Cell<u32> = const { Cell::new(0) };
}

/// The `n`th clone of a value from now on panics on this thread, once.
pub fn arm(n: u32) {
    CLONES_LEFT.with(|left| left.set(n));
}

impl Clone for Val {
    fn clone(&self) -> Self {
        let left = CLONES_LEFT.with(Cell::get);
        if left > 0 {
            CLONES_LEFT.with(|cell| cell.set(left - 1));
            if left == 1 {
                panic_any(Armed);
            }
        }
        Self(self.0)
    }
}

/// The calls of both maps, each recorded with its answer: 0 for an absent key.
pub trait Map: Send + Sync {
    /// The chained map, not the hopscotch map: the steps of the two have other names.
    const CHAINED: bool;
    fn with_capacity(n: usize) -> Self;
    fn get(&self, k: u64) -> u64;
    fn contains_key(&self, k: u64);
    fn insert(&self, k: u64, v: u64);
    fn insert_if_absent(&self, k: u64, v: u64);
    fn get_or_insert(&self, k: u64, v: u64);
    fn remove(&self, k: u64);
    fn remove_if(&self, k: u64, pred: impl FnOnce() -> bool);
    fn replace_if(&self, k: u64, v: u64, pred: impl FnOnce() -> bool);
    /// `some`: whether the closure answers a value, run by it, so that it can take its time.
    fn compute(&self, k: u64, v: u64, some: impl FnOnce() -> bool);
    /// A walk by `next`, with `pause` run once `after` entries were yielded.
    fn iter_next(&self, after: usize, pause: impl FnOnce());
    fn iter_fold(&self);
    fn clear(&self);
    fn capacity(&self) -> usize;
}

/// Runs `call` between its two events, and returns its answer. A call that panics (an armed clone)
/// ends with `Panicked`.
fn traced(o: &str, k: u64, v: u64, call: impl FnOnce() -> u64) -> u64 {
    trace::op("Call", format_args!(",\"o\":\"{o}\",\"k\":{k},\"v\":{v}"));
    match catch_unwind(AssertUnwindSafe(call)) {
        Ok(answer) => {
            trace::op("Return", format_args!(",\"o\":\"{o}\",\"ans\":{answer}"));
            answer
        }
        Err(payload) if payload.is::<Armed>() => {
            trace::op("Panicked", format_args!(""));
            0
        }
        Err(payload) => std::panic::resume_unwind(payload),
    }
}

fn answer(v: Option<Val>) -> u64 {
    v.map_or(0, |v| v.0)
}

macro_rules! traced_map {
    ($name:ident, $map:ident, $chained:literal) => {
        pub struct $name(kovan_map::$map<u64, Val, Id>);

        impl Map for $name {
            const CHAINED: bool = $chained;
            fn with_capacity(n: usize) -> Self {
                Self(kovan_map::$map::with_capacity_and_hasher(n, Id))
            }
            fn get(&self, k: u64) -> u64 {
                traced("get", k, 0, || answer(self.0.get(&k)))
            }
            fn contains_key(&self, k: u64) {
                traced("contains", k, 0, || u64::from(self.0.contains_key(&k)));
            }
            fn insert(&self, k: u64, v: u64) {
                traced("insert", k, v, || answer(self.0.insert(k, Val(v))));
            }
            fn insert_if_absent(&self, k: u64, v: u64) {
                traced("claim", k, v, || answer(self.0.insert_if_absent(k, Val(v))));
            }
            fn get_or_insert(&self, k: u64, v: u64) {
                traced("goi", k, v, || self.0.get_or_insert(k, Val(v)).0);
            }
            fn remove(&self, k: u64) {
                traced("remove", k, 0, || answer(self.0.remove(&k)));
            }
            fn remove_if(&self, k: u64, pred: impl FnOnce() -> bool) {
                traced("remove_if", k, 0, || {
                    answer(self.0.remove_if(&k, |_| pred()))
                });
            }
            fn replace_if(&self, k: u64, v: u64, pred: impl FnOnce() -> bool) {
                traced("replace_if", k, v, || {
                    match self.0.replace_if(k, Val(v), |_| pred()) {
                        Ok(old) => old.0,
                        Err(seen) => answer(seen),
                    }
                });
            }
            fn compute(&self, k: u64, v: u64, some: impl FnOnce() -> bool) {
                traced("compute", k, v, || {
                    answer(self.0.compute(k, |_| some().then_some(Val(v))))
                });
            }
            fn iter_next(&self, after: usize, pause: impl FnOnce()) {
                traced("iter", 0, 0, || {
                    let mut entries = self.0.iter();
                    for _ in 0..after {
                        entries.next();
                    }
                    pause();
                    while entries.next().is_some() {}
                    0
                });
            }
            fn iter_fold(&self) {
                traced("iter", 0, 0, || {
                    self.0.iter().for_each(drop);
                    0
                });
            }
            fn clear(&self) {
                traced("clear", 0, 0, || {
                    self.0.clear();
                    0
                });
            }
            fn capacity(&self) -> usize {
                self.0.capacity()
            }
        }
    };
}

traced_map!(Chained, HashMap, true);
traced_map!(Hopscotch, HopscotchMap, false);
