//! A write asks for a resize after it let its guard go, so other writes can replace the table
//! in between. A request for a table the map no longer has is given up: an insert that asks
//! late for twice the buckets it wrote to does not replace a table that has grown further by a
//! smaller one.
//!
//! The delay here is a destructor that runs when the insert lets its guard go, right before it
//! asks: another thread retired a value while the insert was pinned, so kovan frees the value at
//! that guard's drop. A thread the system takes off its processor there is delayed the same
//! way. One test, so no other thread of this program is pinned and takes the value instead.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_map::{HashMap, HopscotchMap};
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

/// A key's hash is the key's `hash`: the test places its keys by their homes.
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

/// A key that calls `on_eq` when it is compared with a key of its hash.
#[derive(Clone)]
struct Key {
    id: u64,
    hash: u64,
    on_eq: fn(),
}

/// A key with a hash of its own.
fn key(id: u64) -> Key {
    Key {
        id,
        hash: id,
        on_eq: || {},
    }
}

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        (self.on_eq)();
        (other.on_eq)();
        self.id == other.id
    }
}

impl Eq for Key {}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

/// A value that calls its function when it is dropped, and so does each clone of it.
#[derive(Clone)]
struct Value(fn());

impl Drop for Value {
    fn drop(&mut self) {
        (self.0)();
    }
}

fn quiet() -> Value {
    Value(|| {})
}

/// The insert of the 49th entry into 64 buckets asks for 128, after `entries` entries in all
/// were inserted between its count and its request. Answers the buckets before the late request
/// and after it.
macro_rules! a_grow_asked_for_late {
    ($map:ident, $entries:expr) => {{
        static MAP: LazyLock<$map<Key, Value, Identity>> =
            LazyLock::new(|| $map::with_capacity_and_hasher(64, Identity));
        /// Whether the late key was compared yet.
        static COMPARED: AtomicBool = AtomicBool::new(false);
        /// Whether the next value dropped fills the map.
        static FILLS: AtomicBool = AtomicBool::new(false);
        /// The buckets after the fill.
        static FILLED: AtomicUsize = AtomicUsize::new(0);

        // Every key has a home of its own in 128 buckets, but for the one inserted late, whose
        // home is key 0's: the hopscotch map's copy into 128 finds a slot for each.
        for id in [0].into_iter().chain(17..64) {
            MAP.insert(key(id), quiet());
        }
        assert_eq!((MAP.len(), MAP.capacity()), (48, 64));
        let late = Key {
            id: 1_000,
            hash: 0,
            // Called in the insert's walk, under its guard, at the comparison with key 0.
            on_eq: || {
                if COMPARED.swap(true, Ordering::SeqCst) {
                    return;
                }
                // A value of another map is retired by another thread: the insert's guard holds
                // it, so it is dropped when the insert lets that guard go.
                thread::spawn(|| {
                    let another = $map::with_capacity_and_hasher(64, Identity);
                    another.insert(
                        key(0),
                        Value(|| {
                            if FILLS.swap(false, Ordering::SeqCst) {
                                for id in 64..64 + $entries - 49 {
                                    MAP.insert(key(id), quiet());
                                }
                                FILLED.store(MAP.capacity(), Ordering::SeqCst);
                            }
                        }),
                    );
                    assert!(another.remove(&key(0)).is_some());
                    kovan::flush();
                })
                .join()
                .unwrap();
                FILLS.store(true, Ordering::SeqCst);
            },
        };
        MAP.insert(late, quiet());
        assert_eq!(MAP.len(), $entries);
        (FILLED.load(Ordering::SeqCst), MAP.capacity())
    }};
}

#[test]
fn a_grow_asked_for_late_does_not_shrink_the_table() {
    let (before, after) = a_grow_asked_for_late!(HashMap, 2_000);
    assert_eq!(
        (before, after),
        (4_096, 4_096),
        "the chained map: buckets before the late request and after it"
    );
    let (before, after) = a_grow_asked_for_late!(HopscotchMap, 110);
    assert_eq!(
        (before, after),
        (256, 256),
        "the hopscotch map: buckets before the late request and after it"
    );
}
