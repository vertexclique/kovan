//! A key's or a value's destructor that panics while its map (or the iterator that consumed it)
//! is dropped: the others are still dropped, each once, the memory is freed, and the panic
//! reaches the caller. AddressSanitizer's leak check sees the memory.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/thread_exit.rs"]
mod thread_exit;

use kovan_map::{HashMap, HopscotchMap};
use std::hash::{BuildHasher, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use thread_exit::Val;

/// A tracked value whose destructor panics when it is armed. A clone is armed when the value it
/// is made of says its clones are.
struct Bomb {
    armed: bool,
    clone_armed: Arc<AtomicBool>,
    _val: Val,
}

impl Bomb {
    fn new(armed: bool) -> Self {
        Bomb {
            armed,
            clone_armed: Arc::default(),
            _val: Val::new(),
        }
    }
}

impl Clone for Bomb {
    fn clone(&self) -> Self {
        Bomb {
            armed: self.clone_armed.load(Ordering::SeqCst),
            clone_armed: Arc::clone(&self.clone_armed),
            _val: self._val.clone(),
        }
    }
}

impl Drop for Bomb {
    fn drop(&mut self) {
        // `_val` and the rest are still dropped as the panic unwinds.
        if self.armed {
            panic!("a value refused to drop");
        }
    }
}

/// Where a key hashes to: itself, or the same as every other key (one chain, one home).
#[derive(Clone, Copy)]
struct Place {
    together: bool,
}

struct PlaceHasher {
    together: bool,
    hash: u64,
}

impl Hasher for PlaceHasher {
    fn finish(&self) -> u64 {
        if self.together { 0 } else { self.hash }
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("the keys are u64");
    }

    fn write_u64(&mut self, key: u64) {
        self.hash = key;
    }
}

impl BuildHasher for Place {
    type Hasher = PlaceHasher;

    fn build_hasher(&self) -> PlaceHasher {
        PlaceHasher {
            together: self.together,
            hash: 0,
        }
    }
}

/// Runs `drop_it`, which must pass on a value's panic, and checks that every value made since
/// `base` were alive is dropped, once.
fn panics_and_drops_the_rest(base: usize, what: &str, drop_it: impl FnOnce()) {
    let said = catch_unwind(AssertUnwindSafe(drop_it)).expect_err("no value panicked");
    assert_eq!(
        said.downcast_ref::<&str>(),
        Some(&"a value refused to drop"),
        "{what}"
    );
    assert_eq!(thread_exit::live(), base, "{what}: values never dropped");
    assert_eq!(thread_exit::take_double_drops(), 0, "{what}");
}

macro_rules! drops {
    ($map:ident, $of_map:ident, $of_iter:ident) => {
        #[test]
        fn $of_map() {
            let _lock = thread_exit::lock();
            for together in [false, true] {
                for bomb in [0, 4, 7] {
                    let base = thread_exit::live();
                    let map = $map::with_capacity_and_hasher(64, Place { together });
                    for k in 0..8u64 {
                        assert!(map.insert(k, Bomb::new(k == bomb)).is_none());
                    }
                    panics_and_drops_the_rest(base, "the map", || drop(map));
                }
            }
        }

        #[test]
        fn $of_iter() {
            let _lock = thread_exit::lock();
            for together in [false, true] {
                // The first, a middle and the last of the eight the iterator has left.
                for bomb in [1, 5, 8] {
                    let base = thread_exit::live();
                    let map = $map::with_capacity_and_hasher(64, Place { together });
                    for k in 0..9u64 {
                        assert!(map.insert(k, Bomb::new(k == bomb)).is_none());
                    }
                    let mut iter = map.into_iter();
                    let (first, value) = iter.next().expect("nine entries");
                    assert_eq!(first, 0);
                    drop(value);
                    panics_and_drops_the_rest(base, "the iterator", || drop(iter));
                }
            }
        }
    };
}

drops!(
    HashMap,
    a_hashmap_drops_the_rest_past_a_panic,
    a_hashmap_iterator_drops_the_rest_past_a_panic
);
drops!(
    HopscotchMap,
    a_hopscotch_map_drops_the_rest_past_a_panic,
    a_hopscotch_iterator_drops_the_rest_past_a_panic
);

/// A shrink whose copy does not fit drops the table it was copying into, and its copies with it.
#[test]
fn a_shrink_given_up_drops_the_rest_past_a_panic() {
    let _lock = thread_exit::lock();
    let base = thread_exit::live();
    let map = HopscotchMap::with_capacity_and_hasher(256, Place { together: false });
    // Forty keys whose home is bucket 0 of 128 buckets, two homes of twenty in 256: more than
    // one neighborhood of the smaller table holds.
    let keys: Vec<u64> = (0..20).flat_map(|i| [i * 256, 128 + i * 256]).collect();
    let mut armed = None;
    for &k in &keys {
        let value = Bomb::new(false);
        // One copy among the first the shrink makes.
        if k == 0 {
            armed = Some(Arc::clone(&value.clone_armed));
        }
        assert!(map.insert(k, value).is_none());
    }
    for k in 1..=30 {
        assert!(map.insert(k + 40, Bomb::new(false)).is_none());
    }
    let armed = armed.expect("key 0 is inserted");
    armed.store(true, Ordering::SeqCst);
    // Removes until the count is under a quarter of the table, which asks for the shrink.
    let said =
        (1..=30).find_map(|k| catch_unwind(AssertUnwindSafe(|| map.remove(&(k + 40)))).err());
    armed.store(false, Ordering::SeqCst);
    let said = said.expect("no shrink was given up");
    assert_eq!(
        said.downcast_ref::<&str>(),
        Some(&"a value refused to drop")
    );
    for &k in &keys {
        assert!(map.remove(&k).is_some(), "key {k} is gone");
    }
    drop(map);
    thread_exit::balanced(base, "a shrink given up");
}
