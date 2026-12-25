//! Colocated coverage for `HashMap`: its single-thread contract, growth, shrinking down to (and
//! never below) its floor, concurrent inserts across a growth, and (`conditional`) the
//! conditional writes.

use super::*;

#[test]
fn test_insert_and_get() {
    let map = HashMap::new();
    assert_eq!(map.insert(1, 100), None);
    assert_eq!(map.get(&1), Some(100));
    assert_eq!(map.get(&2), None);
}

#[test]
fn test_insert_replace() {
    let map = HashMap::new();
    assert_eq!(map.insert(1, 100), None);
    assert_eq!(map.insert(1, 200), Some(100));
    assert_eq!(map.get(&1), Some(200));
}

#[test]
fn test_grow() {
    let map = HashMap::with_capacity(64);
    assert_eq!(map.capacity(), 64);
    for i in 0..1000u64 {
        map.insert(i, i * 2);
    }
    assert!(map.capacity() > 64, "map should have grown");
    for i in 0..1000u64 {
        assert_eq!(map.get(&i), Some(i * 2));
    }
    assert_eq!(map.len(), 1000);
}

#[test]
fn test_shrink() {
    let map = HashMap::with_capacity(64);
    for i in 0..1000u64 {
        map.insert(i, i);
    }
    let grown = map.capacity();
    assert!(grown > 64);
    for i in 0..1000u64 {
        map.remove(&i);
    }
    assert!(
        map.capacity() < grown,
        "map should have shrunk (capacity {} -> {})",
        grown,
        map.capacity()
    );
    assert!(map.capacity() >= 64, "never below the initial capacity");
    assert_eq!(map.len(), 0);
}

#[test]
fn test_no_shrink_below_floor() {
    let map = HashMap::with_capacity(4096);
    for i in 0..100u64 {
        map.insert(i, i);
    }
    for i in 0..100u64 {
        map.remove(&i);
    }
    assert_eq!(map.capacity(), 4096, "floor preserves sizing intent");
}

#[test]
fn test_concurrent_inserts() {
    use alloc::sync::Arc;
    extern crate std;
    use std::thread;

    let map = Arc::new(HashMap::new());
    let mut handles = alloc::vec::Vec::new();

    for thread_id in 0..4 {
        let map_clone = Arc::clone(&map);
        let handle = thread::spawn(move || {
            for i in 0..1000 {
                let key = thread_id * 1000 + i;
                map_clone.insert(key, key * 2);
            }
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.join().unwrap();
    }

    for thread_id in 0..4 {
        for i in 0..1000 {
            let key = thread_id * 1000 + i;
            assert_eq!(map.get(&key), Some(key * 2));
        }
    }
}

#[test]
fn test_concurrent_grow() {
    use alloc::sync::Arc;
    extern crate std;
    use std::thread;

    let map = Arc::new(HashMap::with_capacity(64));
    let mut handles = alloc::vec::Vec::new();

    for thread_id in 0..8u64 {
        let map_clone = Arc::clone(&map);
        handles.push(thread::spawn(move || {
            for i in 0..2000u64 {
                let key = thread_id * 10_000 + i;
                map_clone.insert(key, key);
            }
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }

    for thread_id in 0..8u64 {
        for i in 0..2000u64 {
            let key = thread_id * 10_000 + i;
            assert_eq!(map.get(&key), Some(key), "lost key {key} during growth");
        }
    }
    assert!(map.capacity() >= 16_000);
}

mod conditional;

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[test]
fn a_backoff_runs_the_wait_hook_once() {
    let mut backoff = Backoff::new();
    // Past the step at which the spins stop growing.
    for _ in 0..8 {
        let before = crate::test_local::yields();
        backoff.spin();
        assert_eq!(crate::test_local::yields(), before + 1);
    }
}

/// `try_resize` on a thread with no thread ID panics and lets the resize latch go. A write
/// can meet this after its thread's exit, where each pin claims an ID anew.
#[cfg(all(not(miri), not(feature = "shuttle")))]
mod no_id_left {
    use super::*;
    use crate::test_support::no_id::{in_a_process_of_its_own, is_child, use_up_thread_ids};
    use alloc::sync::Arc;

    #[test]
    #[ignore = "run by a_resize_with_no_thread_id_leaves_the_latch_free, in a process of its own"]
    fn case_a_resize_with_no_id_left() {
        if !is_child() {
            return;
        }
        let map = Arc::new(HashMap::<u64, u64>::with_capacity(64));
        use_up_thread_ids();
        let m = Arc::clone(&map);
        // Written out: reading the capacity pins, and the thread below is to find no ID in the
        // resize itself, with the latch taken.
        let request = crate::Resize { from: 64, to: 256 };
        let resize = std::thread::spawn(move || m.try_resize(request)).join();
        assert!(resize.is_err(), "the resize found a thread ID");
        map.try_resize(request);
        assert_eq!(map.capacity(), 256, "the latch stayed taken");
    }

    #[test]
    fn a_resize_with_no_thread_id_leaves_the_latch_free() {
        in_a_process_of_its_own("hashmap::tests::no_id_left::case_a_resize_with_no_id_left");
    }
}

/// The owned walk frees a deleted node still in a chain, also when the node's value panics as it
/// is dropped (AddressSanitizer's leak check sees the memory).
#[test]
fn a_deleted_node_whose_value_panics_is_freed() {
    struct Bomb(bool);
    impl Clone for Bomb {
        fn clone(&self) -> Self {
            Bomb(false)
        }
    }
    impl Drop for Bomb {
        fn drop(&mut self) {
            if self.0 {
                panic!("a value refused to drop");
            }
        }
    }
    let map: HashMap<u64, Bomb> = HashMap::with_capacity(64);
    map.insert(1, Bomb(true));
    {
        let guard = pin();
        let hash = map.hasher.hash_one(1u64);
        let node = map.lookup(hash, &1, &guard).expect("just inserted");
        // Marked and left linked, as a remove whose unlink lost its race leaves it.
        node.next
            .store(word(with(core::ptr::null_mut(), MARK)), Ordering::Release);
    }
    let unwound =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| map.into_iter().count()));
    assert!(unwound.is_err());
}
