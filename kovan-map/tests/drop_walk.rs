//! A chained map's drop finds every chain of its table, whichever bucket holds it and however
//! many of the buckets around it are empty: every key and value is dropped, once.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/thread_exit.rs"]
mod thread_exit;

use kovan_map::HashMap;
use std::hash::{BuildHasher, Hasher};
use thread_exit::Val;

/// A key's hash is the key: the test picks each key's bucket.
#[derive(Clone, Copy)]
struct Placed;

struct PlacedHasher(u64);

impl Hasher for PlacedHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _: &[u8]) {
        unreachable!("the keys are u64");
    }

    fn write_u64(&mut self, key: u64) {
        self.0 = key;
    }
}

impl BuildHasher for Placed {
    type Hasher = PlacedHasher;

    fn build_hasher(&self) -> PlacedHasher {
        PlacedHasher(0)
    }
}

/// A map of `buckets` buckets holding `keys`, dropped: every value it held is gone, once.
fn dropped(buckets: usize, keys: impl IntoIterator<Item = u64>, what: &str) {
    let base = thread_exit::live();
    let map = HashMap::with_capacity_and_hasher(buckets, Placed);
    let mut held = 0;
    for key in keys {
        assert!(map.insert(key, Val::new()).is_none(), "{what}: key {key}");
        held += 1;
    }
    assert_eq!(map.capacity(), buckets, "{what}: the table grew");
    assert_eq!(thread_exit::live(), base + held, "{what}");
    drop(map);
    assert_eq!(thread_exit::live(), base, "{what}: values never dropped");
    assert_eq!(thread_exit::take_double_drops(), 0, "{what}");
}

#[test]
fn a_drop_finds_a_chain_in_any_bucket_of_an_empty_table() {
    let _lock = thread_exit::lock();
    for buckets in [64, 256] {
        dropped(buckets, [], &format!("{buckets} buckets, no key"));
        for bucket in 0..buckets as u64 {
            let what = format!("{buckets} buckets, one key in bucket {bucket}");
            dropped(buckets, [bucket], &what);
            // A chain of three in the bucket: the keys differ by the number of buckets.
            let chain = [bucket, bucket + buckets as u64, bucket + 2 * buckets as u64];
            dropped(buckets, chain, &format!("{what} and two more behind it"));
        }
    }
}

#[test]
fn a_drop_finds_every_chain_of_a_table_from_sparse_to_full() {
    let _lock = thread_exit::lock();
    let buckets = 4096u64;
    // Around an eighth of the buckets, where the walk changes, and up to the load the map
    // grows at; the keys spread over the table, then packed at its start and at its end.
    for keys in [1, 2, 7, 8, 9, 63, 64, 65, 511, 512, 513, 1024, 3000] {
        let stride = buckets / keys;
        let spread = (0..keys).map(|i| i * stride + (i % stride.min(8)));
        dropped(buckets as usize, spread, &format!("{keys} keys spread"));
        dropped(
            buckets as usize,
            0..keys,
            &format!("{keys} keys at the start"),
        );
        let what = format!("{keys} keys at the end");
        dropped(buckets as usize, buckets - keys..buckets, &what);
    }
}
