//! While a `clear` of the hopscotch map runs, a walk yields no key that a
//! lookup before it no longer found: the documentation of `iter` promises
//! that an entry a walk finds in a slot is one a lookup finds too. The clear
//! took a home's hop bits away with the home's own slot, 31 slots before it
//! emptied the last slot of that home's entries, and in between a `get`
//! answered `None` for a key that a walk still yielded.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_map::HopscotchMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

/// A key's hash is the key: the test places its keys by their homes.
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

    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

/// One clear a round. The old order showed itself once in some thousands of
/// rounds, so this many miss it about once in e^12 runs.
const ROUNDS: usize = 50_000;

/// The key looked for: of home 0, in the last slot of its neighborhood.
const KEY: u64 = 31 * 64;

#[test]
#[cfg_attr(miri, ignore)] // threads, and tens of thousands of rounds
fn a_walk_yields_no_key_that_a_lookup_before_it_did_not_find() {
    let map = HopscotchMap::with_capacity_and_hasher(64, Identity);
    let (start, end) = (Barrier::new(2), Barrier::new(2));
    let stop = AtomicBool::new(false);
    let mut disagreed = None;
    thread::scope(|s| {
        s.spawn(|| {
            loop {
                start.wait();
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                map.clear();
                end.wait();
            }
        });
        for round in 0..ROUNDS {
            // Slots 0 to 31 hold 32 keys of home 0, `KEY` in the last.
            for n in 0..32u64 {
                map.insert(n * 64, n);
            }
            start.wait();
            while map.get(&KEY).is_some() {}
            // No insert runs: once a lookup does not find the key, a walk
            // that starts after it must not either.
            if map.iter().any(|(key, _)| key == KEY) {
                disagreed = Some(round);
            }
            end.wait();
            assert_eq!(map.iter().count(), 0, "the clear left an entry");
            if disagreed.is_some() {
                break;
            }
        }
        stop.store(true, Ordering::SeqCst);
        start.wait();
    });
    assert_eq!(
        disagreed, None,
        "a get answered None and a walk started after it yielded the key (the round)"
    );
}
