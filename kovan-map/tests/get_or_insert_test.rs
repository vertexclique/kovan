#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_map::{HashMap, HopscotchMap};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;

#[test]
fn test_get_or_insert_returns_inserted_value() {
    let map = HopscotchMap::new();

    // Create an Arc with a counter
    let counter1 = Arc::new(AtomicU64::new(1));

    // Insert it
    let returned = map.get_or_insert("key", counter1.clone());

    // Modify the returned value
    returned.store(100, Ordering::Relaxed);

    // Get it again - should see the modification
    let retrieved = map.get_or_insert("key", Arc::new(AtomicU64::new(999)));

    // This should be 100, not 1 or 999
    assert_eq!(
        retrieved.load(Ordering::Relaxed),
        100,
        "get_or_insert should return the SAME Arc that was inserted, not a clone!"
    );
}

#[test]
fn test_get_or_insert_identity() {
    let map = HopscotchMap::new();

    let arc1 = Arc::new(AtomicU64::new(42));
    let returned1 = map.get_or_insert("key", arc1.clone());

    // The returned Arc should point to the SAME allocation as what was inserted
    assert!(
        Arc::ptr_eq(&returned1, &arc1) || Arc::ptr_eq(&returned1, &Arc::new(AtomicU64::new(42))),
        "First call should return value pointing to inserted data"
    );

    let arc2 = Arc::new(AtomicU64::new(99));
    let returned2 = map.get_or_insert("key", arc2);

    // Second call should return the EXISTING value, and it should be the same as first
    assert!(
        Arc::ptr_eq(&returned1, &returned2),
        "Second call should return same Arc as first call"
    );
}

#[test]
#[cfg_attr(miri, ignore)]
fn test_concurrent_get_or_insert() {
    let map = Arc::new(HopscotchMap::new());

    let mut handles = vec![];
    for i in 0..10 {
        let map_clone = map.clone();
        handles.push(thread::spawn(move || {
            let arc = Arc::new(AtomicU64::new(i));
            map_clone.get_or_insert("shared_key", arc)
        }));
    }

    let mut returned_values = vec![];
    for h in handles {
        returned_values.push(h.join().unwrap());
    }

    // All threads should get the SAME Arc instance (pointing to same allocation)
    let first = &returned_values[0];
    for val in &returned_values[1..] {
        assert!(
            Arc::ptr_eq(first, val),
            "All get_or_insert calls should return Arc pointing to same allocation! First: {:?}, This: {:?}",
            Arc::as_ptr(first),
            Arc::as_ptr(val)
        );
    }
}

/// The key of the two tests below.
const KEY: u64 = 7;

/// The map `Probe` looks its key up in.
static PROBED: OnceLock<HashMap<u64, Probe>> = OnceLock::new();
/// The clones of a `Probe`, and those that found the key present.
static PROBE_CLONES: AtomicUsize = AtomicUsize::new(0);
static PROBE_FOUND_ITS_KEY: AtomicUsize = AtomicUsize::new(0);

/// A value whose clone looks whether its key is in the map already.
struct Probe;

impl Clone for Probe {
    fn clone(&self) -> Self {
        PROBE_CLONES.fetch_add(1, Ordering::SeqCst);
        if PROBED.get().is_some_and(|map| map.contains_key(&KEY)) {
            PROBE_FOUND_ITS_KEY.fetch_add(1, Ordering::SeqCst);
        }
        Probe
    }
}

/// The chained map's `get_or_insert` clones the value before it links the
/// value's node. A linked node may be removed and freed by another thread,
/// and the guard of the call that linked it need not cover it, so the call
/// reads the node no more once it is in the map.
#[test]
fn the_chained_map_clones_its_answer_before_the_key_is_there() {
    let map = PROBED.get_or_init(HashMap::new);
    let _own: Probe = map.get_or_insert(KEY, Probe);
    assert_eq!(PROBE_CLONES.load(Ordering::SeqCst), 1);
    assert_eq!(
        PROBE_FOUND_ITS_KEY.load(Ordering::SeqCst),
        0,
        "the value was cloned out of a node that was in the map already"
    );
    assert!(map.contains_key(&KEY));
    assert_eq!(map.len(), 1);
}

/// A value whose first clone panics, and which counts its drops.
struct FailsOnce {
    fail: Arc<AtomicBool>,
    drops: Arc<AtomicUsize>,
}

impl Clone for FailsOnce {
    fn clone(&self) -> Self {
        if self.fail.swap(false, Ordering::SeqCst) {
            panic!("the clone failed");
        }
        Self {
            fail: Arc::clone(&self.fail),
            drops: Arc::clone(&self.drops),
        }
    }
}

impl Drop for FailsOnce {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

/// A clone that panics in the chained map's `get_or_insert` leaves the key
/// absent and the value dropped: the map held an entry that `len` and
/// `is_empty` left out.
#[test]
fn a_clone_that_panics_in_the_chained_map_leaves_the_key_absent() {
    let map: HashMap<u64, FailsOnce> = HashMap::new();
    let (fail, drops) = (
        Arc::new(AtomicBool::new(true)),
        Arc::new(AtomicUsize::new(0)),
    );
    let value = FailsOnce {
        fail: Arc::clone(&fail),
        drops: Arc::clone(&drops),
    };
    let panicked = panic::catch_unwind(AssertUnwindSafe(|| map.get_or_insert(KEY, value)));
    assert!(panicked.is_err(), "the clone did not panic");
    assert!(!map.contains_key(&KEY), "the key is in the map");
    assert_eq!((map.len(), map.is_empty()), (0, true));
    assert_eq!(drops.load(Ordering::SeqCst), 1, "the value's drops");

    // The map works on: the next call links the key, with one clone.
    let own = map.get_or_insert(
        KEY,
        FailsOnce {
            fail,
            drops: Arc::clone(&drops),
        },
    );
    drop(own);
    assert!(map.contains_key(&KEY));
    assert_eq!((map.len(), map.is_empty()), (1, false));
}
