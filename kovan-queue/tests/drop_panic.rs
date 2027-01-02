//! A value whose destructor panics while its container is dropped stops
//! nothing: every other value is dropped, once, and the panic continues. A
//! leak of the container's memory fails under AddressSanitizer.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/thread_exit.rs"]
mod thread_exit;

use kovan_queue::array_queue::ArrayQueue;
use kovan_queue::seg_queue::SegQueue;
use std::panic::{AssertUnwindSafe, catch_unwind};
use thread_exit::{Val, live, lock, take_double_drops};

const SAID: &str = "a value's destructor panicked";

/// A counted value whose destructor panics when it is the bomb.
struct Item {
    _value: Val,
    bomb: bool,
}

impl Drop for Item {
    fn drop(&mut self) {
        if self.bomb {
            panic!("{SAID}");
        }
    }
}

fn items(count: usize, bomb: usize) -> impl Iterator<Item = Item> {
    (0..count).map(move |i| Item {
        _value: Val::new(),
        bomb: i == bomb,
    })
}

/// Drops `container` and fails unless the bomb's panic came out of it and
/// every value was dropped once.
fn dropped_whole<C>(container: C, base: usize, what: &str) {
    let panic = catch_unwind(AssertUnwindSafe(move || drop(container)))
        .expect_err("the destructor's panic was swallowed");
    assert_eq!(
        panic.downcast_ref::<String>().map(String::as_str),
        Some(SAID)
    );
    assert_eq!(live(), base, "{what}: a value was never dropped");
    assert_eq!(take_double_drops(), 0, "{what}: a value was dropped twice");
}

#[test]
fn an_array_queue_drops_the_values_behind_a_panicking_one() {
    let _l = lock();
    take_double_drops();
    let base = live();
    for bomb in [0, 4, 7] {
        let queue = ArrayQueue::new(8);
        // Past the ring's end, so that the drop wraps.
        for item in items(3, usize::MAX) {
            assert!(queue.push(item).is_ok());
            assert!(queue.pop().is_some());
        }
        for item in items(8, bomb) {
            assert!(queue.push(item).is_ok());
        }
        dropped_whole(queue, base, "array queue");
    }
}

#[test]
fn a_seg_queue_drops_the_values_behind_a_panicking_one() {
    let _l = lock();
    take_double_drops();
    let base = live();
    // Three segments of 32 cells: the bomb first, at a segment's last cell,
    // at the next one's first, and last.
    for bomb in [0, 31, 32, 69] {
        let queue = SegQueue::new();
        for item in items(70, bomb) {
            queue.push(item);
        }
        dropped_whole(queue, base, "seg queue");
    }
}

/// The ring's events are a boxed slice, which drops the others by itself.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn a_disruptor_drops_the_events_behind_a_panicking_one() {
    use kovan_queue::disruptor::Disruptor;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let _l = lock();
    take_double_drops();
    let base = live();
    for bomb in [0, 4, 7] {
        let made = AtomicUsize::new(0);
        let disruptor = Disruptor::builder(move || Item {
            _value: Val::new(),
            bomb: made.fetch_add(1, Ordering::Relaxed) == bomb,
        })
        .buffer_size(8)
        .build();
        dropped_whole(disruptor, base, "disruptor");
    }
}
