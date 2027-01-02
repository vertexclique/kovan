//! What a key and its versions take in `InMemoryStorage`, and that a collection gives it
//! back. One test, in a file of its own: it counts every allocation of the process.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/steady_memory.rs"]
mod steady_memory;

use kovan_map::HopscotchMap;
use kovan_mvcc::{InMemoryStorage, Storage, Value, WriteInfo, WriteKind};
use std::sync::Arc;

const KEYS: u64 = 10_000;
const VERSIONS: u64 = 1_000;

/// A key's chain (64 bytes) and its one version (104), beside the key's entry in the map.
const A_KEY: isize = 168;
/// A further version of a key.
const A_VERSION: isize = 104;

fn commit(store: &InMemoryStorage, key: &[u8], start_ts: u64, value: &Value) {
    store.put_data(key, start_ts, value.clone());
    let info = WriteInfo {
        start_ts,
        kind: WriteKind::Put,
    };
    store.put_write(key, start_ts + 1, info);
}

/// A storage that holds every key at one version.
fn filled(keys: &[[u8; 8]], value: &Value) -> InMemoryStorage {
    let store = InMemoryStorage::new();
    for key in keys {
        commit(&store, key, 1, value);
    }
    store
}

#[test]
fn a_key_takes_its_chain_and_a_version_and_a_collection_gives_versions_back() {
    // One value for every version: what the store holds of it is a pointer.
    let value: Value = Arc::new(vec![7; 8]);
    let keys: Vec<[u8; 8]> = (0..KEYS).map(u64::to_le_bytes).collect();
    // What kovan keeps from a thread's first use on is there before anything is counted.
    drop(filled(&keys, &value));

    // What is measured is printed at the end: the test's captured output is memory too.
    let mut a_key_is = None;
    // With `recycle` a freed node waits to be used again, so the bytes held say less than
    // what a key takes: the sizes are checked without it.
    if !cfg!(feature = "recycle") {
        // The same keys in a map by itself, whose entry is as large as the storage's (the
        // key and one word): what the storage holds beyond it is the chains and versions.
        let empty = steady_memory::quiesce();
        let map = HopscotchMap::<Vec<u8>, usize>::new();
        for key in &keys {
            map.insert(key.to_vec(), 0);
        }
        let in_map = steady_memory::quiesce() - empty;
        drop(map);

        let empty = steady_memory::quiesce();
        let store = filled(&keys, &value);
        let in_store = steady_memory::quiesce() - empty;
        drop(store);
        let (a_key, of_the_map) = (in_store / KEYS as isize, in_map / KEYS as isize);
        assert!(
            a_key - of_the_map <= A_KEY,
            "a key of one version takes {a_key} bytes, {of_the_map} of them the map's: {} \
             more ({A_KEY} expected at most)",
            a_key - of_the_map
        );
        let left = steady_memory::quiesce() - empty;
        assert!(
            left <= 0,
            "a dropped storage of {KEYS} keys left {left} bytes"
        );
        a_key_is = Some((a_key, of_the_map));
    }

    // A thousand versions of one key, and a collection at the newest.
    let store = InMemoryStorage::new();
    commit(&store, b"key", 1, &value);
    let one = steady_memory::quiesce();
    for version in 1..VERSIONS {
        commit(&store, b"key", 1 + version * 2, &value);
    }
    let all = steady_memory::quiesce();
    let a_version = (all - one) / (VERSIONS - 1) as isize;
    assert!(
        a_version <= A_VERSION,
        "a further version takes {a_version} bytes ({A_VERSION} expected at most)"
    );
    let newest = VERSIONS * 2;
    assert_eq!(store.gc_writes(b"key", newest), VERSIONS as usize - 1);
    assert_eq!(store.gc_data(b"key", newest), VERSIONS as usize - 1);
    let collected = steady_memory::quiesce();
    if !cfg!(feature = "recycle") {
        assert!(
            collected <= one,
            "a collection of {} versions left {} bytes of them after a flush",
            VERSIONS - 1,
            collected - one
        );
    }
    // As many versions again take no more than the first time: what the collection gave
    // back is used.
    for version in VERSIONS..2 * VERSIONS - 1 {
        commit(&store, b"key", 1 + version * 2, &value);
    }
    let again = steady_memory::quiesce();
    assert!(
        again <= all,
        "{} versions after a collection of as many took {} bytes more than the first",
        VERSIONS - 1,
        again - all
    );
    if let Some((a_key, of_the_map)) = a_key_is {
        println!("a key of one version: {a_key} bytes, {of_the_map} of them the map's");
    }
    println!("a further version: {a_version} bytes");
    println!(
        "{} versions: {} bytes, {} after the collection, {} with as many again",
        VERSIONS,
        all - one,
        collected - one,
        again - one
    );
}
