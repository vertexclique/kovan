//! What a map drops, it drops with no writer guard and no resize latch held: a destructor may
//! write to the map it was handed to.
//!
//! - `HopscotchMap`: a key and a value a claim did not use. A claim loses when another call
//!   inserts its key between its first lookup and its scan under the guard. One thread drives
//!   that here: the key's `==` answers false the first time two equal keys are compared, so the
//!   lookup misses the key and the scan under the guard finds it.
//! - `HopscotchMap`: the key and the value of a write whose scan under the guard unwinds (the
//!   key's `==` panics there).
//! - `HopscotchMap`: the copies of a resize that did not fit, and those of a resize whose copy
//!   unwinds.
//! - `HashMap`: the copies of a migration that unwinds (what the guard of a resize or a clear
//!   frees is in `clear_frees_after_the_latch.rs`, a program of its own).

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_map::{HashMap, HopscotchMap};
use std::hash::{BuildHasher, Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{LazyLock, mpsc};
use std::thread;
use std::time::Duration;

/// Long enough for any machine: a call that waits for its own guard never returns.
const DEADLINE: Duration = Duration::from_secs(60);

const OTHER: u64 = 1;
const KEY: u64 = 2;

/// A key that hashes like every other, so all share one home, and that misses its equal once
/// when its flag is set.
#[derive(Clone, Debug)]
struct Key(u64, &'static AtomicBool);

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(0);
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0 && !self.1.swap(false, Ordering::SeqCst)
    }
}

impl Eq for Key {}

/// A value that runs a function when the instance given to the map is dropped.
struct Value(Option<fn()>);

impl Clone for Value {
    fn clone(&self) -> Self {
        Value(None)
    }
}

impl Drop for Value {
    fn drop(&mut self) {
        if let Some(on_drop) = self.0 {
            on_drop();
        }
    }
}

/// A test of `$claim` on a map that holds `OTHER` and `KEY`: the claim comes with a value
/// whose drop removes `OTHER`, a key of the same home, and its first lookup misses `KEY`.
macro_rules! a_losing_claim_returns {
    ($name:ident, $claim:expr) => {
        #[test]
        fn $name() {
            static MISS: AtomicBool = AtomicBool::new(false);
            static MAP: LazyLock<HopscotchMap<Key, Value>> = LazyLock::new(HopscotchMap::new);
            MAP.insert(Key(OTHER, &MISS), Value(None));
            MAP.insert(Key(KEY, &MISS), Value(None));
            let (done, waited) = mpsc::channel();
            thread::spawn(move || {
                let value = Value(Some(|| drop(MAP.remove(&Key(OTHER, &MISS)))));
                MISS.store(true, Ordering::SeqCst);
                let claim: fn(&HopscotchMap<Key, Value>, Key, Value) -> bool = $claim;
                let _ = done.send(claim(&MAP, Key(KEY, &MISS), value));
            });
            match waited.recv_timeout(DEADLINE) {
                Ok(present) => assert!(present, "the claim did not find its key"),
                Err(RecvTimeoutError::Timeout) => panic!(
                    "a claim whose value's drop writes to its home did not return in {DEADLINE:?}"
                ),
                Err(RecvTimeoutError::Disconnected) => panic!("the claim panicked"),
            }
            assert!(!MISS.load(Ordering::SeqCst), "no lookup missed the key");
            assert!(
                MAP.get(&Key(OTHER, &MISS)).is_none(),
                "the value the claim did not use was not dropped"
            );
            assert_eq!(MAP.len(), 1);
        }
    };
}

a_losing_claim_returns!(
    an_insert_if_absent_that_loses_drops_its_value_after_the_guard,
    |map, key, value| map.insert_if_absent(key, value).is_some()
);

a_losing_claim_returns!(
    a_get_or_insert_that_loses_drops_its_value_after_the_guard,
    // The value answered is a clone, of the map's or of the call's own: it says nothing of
    // which, and the checks after the call do.
    |map, key, value| {
        drop(map.get_or_insert(key, value));
        true
    }
);

/// A key that hashes like every other and follows a script when it meets its equal: at 2 it
/// misses it once, at 1 it panics, at 0 it answers.
#[derive(Clone, Debug)]
struct Scripted(u64, &'static AtomicUsize);

impl Hash for Scripted {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(0);
    }
}

impl PartialEq for Scripted {
    fn eq(&self, other: &Self) -> bool {
        if self.0 != other.0 {
            return false;
        }
        match self.1.load(Ordering::SeqCst) {
            0 => true,
            1 => {
                self.1.store(0, Ordering::SeqCst);
                panic!("the comparison the test asked to panic");
            }
            _ => {
                self.1.store(1, Ordering::SeqCst);
                false
            }
        }
    }
}

impl Eq for Scripted {}

/// A test of `$write` on a map that holds `OTHER` and `KEY`: the write comes with a value
/// whose drop removes `OTHER`, a key of the same home, and its key's `==` panics in the scan
/// under the home guard (`$script` says after how many comparisons with `KEY`).
macro_rules! a_write_whose_scan_unwinds_returns {
    ($name:ident, $script:expr, $write:expr) => {
        #[test]
        fn $name() {
            static SCRIPT: AtomicUsize = AtomicUsize::new(0);
            static MAP: LazyLock<HopscotchMap<Scripted, Value>> = LazyLock::new(HopscotchMap::new);
            MAP.insert(Scripted(OTHER, &SCRIPT), Value(None));
            MAP.insert(Scripted(KEY, &SCRIPT), Value(None));
            let unwound = within_the_deadline(|| {
                let value = Value(Some(|| drop(MAP.remove(&Scripted(OTHER, &SCRIPT)))));
                SCRIPT.store($script, Ordering::SeqCst);
                let write: fn(&HopscotchMap<Scripted, Value>, Scripted, Value) = $write;
                catch_unwind(AssertUnwindSafe(|| {
                    write(&MAP, Scripted(KEY, &SCRIPT), value)
                }))
                .is_err()
            });
            assert_eq!(
                unwound,
                Some(true),
                "a write whose scan unwinds did not come back in {DEADLINE:?}"
            );
            assert_eq!(SCRIPT.load(Ordering::SeqCst), 0, "no comparison panicked");
            assert!(
                MAP.get(&Scripted(OTHER, &SCRIPT)).is_none(),
                "the value of the write was not dropped"
            );
            // The map goes on, with the key as it was.
            assert_eq!(MAP.len(), 1);
            assert!(MAP.contains_key(&Scripted(KEY, &SCRIPT)));
        }
    };
}

a_write_whose_scan_unwinds_returns!(
    an_insert_whose_scan_unwinds_drops_its_value_after_the_guard,
    1,
    |map, key, value| drop(map.insert(key, value))
);

// A claim's first lookup, which takes no guard, misses the key; its scan under the guard
// panics.
a_write_whose_scan_unwinds_returns!(
    an_insert_if_absent_whose_scan_unwinds_drops_its_value_after_the_guard,
    2,
    |map, key, value| drop(map.insert_if_absent(key, value))
);

a_write_whose_scan_unwinds_returns!(
    a_get_or_insert_whose_scan_unwinds_drops_its_value_after_the_guard,
    2,
    |map, key, value| drop(map.get_or_insert(key, value))
);

/// A key's hash is the key: the tests below place their keys by their homes.
#[derive(Clone, Default)]
struct Identity;

struct IdentityHasher(u64);

impl BuildHasher for Identity {
    type Hasher = IdentityHasher;

    fn build_hasher(&self) -> IdentityHasher {
        IdentityHasher(0)
    }
}

impl Hasher for IdentityHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = (self.0 << 8) | u64::from(*byte);
        }
    }

    fn write_u64(&mut self, word: u64) {
        self.0 = word;
    }
}

/// A key no test inserts.
const ABSENT: u64 = 1 << 40;

/// A value every instance of which runs a function when it is cloned and one when it is
/// dropped.
#[derive(Debug)]
struct Loud {
    on_clone: fn(),
    on_drop: fn(),
}

impl Clone for Loud {
    fn clone(&self) -> Self {
        (self.on_clone)();
        Loud { ..*self }
    }
}

impl Drop for Loud {
    fn drop(&mut self) {
        (self.on_drop)();
    }
}

/// 20 keys of home 5 and 20 of home 133 in 256 buckets: in 128 all 40 have home 5, which has
/// room for 32, so a shrink to 128 does not fit.
fn crowded() -> impl Iterator<Item = u64> {
    (0..20).flat_map(|i| [5 + 256 * i, 133 + 256 * i])
}

/// Runs `call` on a thread of its own: what it answered, or `None` when it did not return in
/// time.
fn within_the_deadline<R: Send + 'static>(call: impl FnOnce() -> R + Send + 'static) -> Option<R> {
    let (done, waited) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(call());
    });
    waited.recv_timeout(DEADLINE).ok()
}

#[test]
fn a_shrink_that_does_not_fit_drops_its_copies_after_the_latch() {
    static MAP: LazyLock<HopscotchMap<u64, Loud, Identity>> =
        LazyLock::new(|| HopscotchMap::with_capacity_and_hasher(256, Identity));
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    for key in crowded() {
        MAP.insert(
            key,
            Loud {
                on_clone: || {},
                on_drop: || {
                    DROPS.fetch_add(1, Ordering::SeqCst);
                    MAP.remove(&ABSENT);
                },
            },
        );
    }
    DROPS.store(0, Ordering::SeqCst);
    // 39 entries are left, below a quarter of 256: the remove asks for 128 buckets.
    let removed = within_the_deadline(|| MAP.remove(&5).is_some());
    assert_eq!(
        removed,
        Some(true),
        "a remove whose shrink did not fit did not return in {DEADLINE:?}"
    );
    assert_eq!(MAP.capacity(), 256, "the shrink was not given up");
    assert!(
        DROPS.load(Ordering::SeqCst) > 2,
        "no copy of the shrink was dropped: the shrink was not tried"
    );
    assert_eq!(
        within_the_deadline(|| MAP.remove(&133).is_some()),
        Some(true)
    );
    assert_eq!(MAP.len(), 38);
}

#[test]
fn a_resize_whose_copy_unwinds_drops_its_copies_after_the_latch() {
    static MAP: LazyLock<HopscotchMap<u64, Loud, Identity>> =
        LazyLock::new(|| HopscotchMap::with_capacity_and_hasher(256, Identity));
    /// The clones left until one panics; 0 for none.
    static FUSE: AtomicUsize = AtomicUsize::new(0);
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    for key in crowded() {
        MAP.insert(
            key,
            Loud {
                on_clone: || {
                    if FUSE.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                        left.checked_sub(1)
                    }) == Ok(1)
                    {
                        panic!("the clone the test asked to panic");
                    }
                },
                on_drop: || {
                    DROPS.fetch_add(1, Ordering::SeqCst);
                    MAP.remove(&ABSENT);
                },
            },
        );
    }
    DROPS.store(0, Ordering::SeqCst);
    // The remove's own clone of the value it answers, then the shrink's copies: its tenth
    // panics, with nine copies in the new table.
    FUSE.store(11, Ordering::SeqCst);
    let unwound = within_the_deadline(|| {
        catch_unwind(AssertUnwindSafe(|| MAP.remove(&5).is_some())).is_err()
    });
    assert_eq!(
        unwound,
        Some(true),
        "a remove whose shrink unwinds did not come back in {DEADLINE:?}"
    );
    assert_eq!(FUSE.load(Ordering::SeqCst), 0, "no clone panicked");
    assert!(
        DROPS.load(Ordering::SeqCst) >= 9,
        "the copies made before the panic were not dropped"
    );
    // The map goes on with its old table.
    assert_eq!(MAP.capacity(), 256);
    assert_eq!(
        within_the_deadline(|| MAP.remove(&133).is_some()),
        Some(true)
    );
}

#[test]
fn a_migration_of_the_chained_map_that_unwinds_frees_its_copies_after_the_latch() {
    static MAP: LazyLock<HashMap<u64, Loud>> = LazyLock::new(|| HashMap::with_capacity(64));
    /// The clones left until one panics; 0 for none.
    static FUSE: AtomicUsize = AtomicUsize::new(0);
    /// Whether the next value dropped clears the map.
    static CLEARS: AtomicBool = AtomicBool::new(false);
    let loud = || Loud {
        on_clone: || {
            if FUSE.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            }) == Ok(1)
            {
                panic!("the clone the test asked to panic");
            }
        },
        on_drop: || {
            if CLEARS.swap(false, Ordering::SeqCst) {
                MAP.clear();
            }
        },
    };
    for key in 0..40 {
        MAP.insert(key, loud());
    }
    // The inserts that follow take the map past three quarters of 64: the migration's tenth
    // copy panics, with nine in the new table.
    FUSE.store(10, Ordering::SeqCst);
    CLEARS.store(true, Ordering::SeqCst);
    let unwound = within_the_deadline(move || {
        catch_unwind(AssertUnwindSafe(|| {
            for key in 40..80 {
                MAP.insert(key, loud());
            }
        }))
        .is_err()
    });
    assert_eq!(
        unwound,
        Some(true),
        "an insert whose migration unwinds did not come back in {DEADLINE:?}"
    );
    assert_eq!(FUSE.load(Ordering::SeqCst), 0, "no clone panicked");
    assert!(
        !CLEARS.load(Ordering::SeqCst),
        "no copy of the migration was dropped"
    );
    assert_eq!(within_the_deadline(|| MAP.clear()), Some(()));
}
