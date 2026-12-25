//! A resize and a clear of the chained map let the resize latch go before they retire the table
//! they replaced and drop their guard. Both may free what was retired, so both may run the
//! destructor of a value, and a destructor that clears the map waits for the latch.
//!
//! One test, so no other thread of this program is pinned: kovan frees what a pinned thread
//! retired at that thread's guard's drop, and a pinned thread of another test would take it.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_map::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, mpsc};
use std::thread;
use std::time::Duration;

/// Long enough for any machine: a call that waits for its own latch never returns.
const DEADLINE: Duration = Duration::from_secs(60);

/// A value every instance of which runs a function when it is cloned and one when it is
/// dropped.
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

static MAP: LazyLock<HashMap<u64, Loud>> = LazyLock::new(|| HashMap::with_capacity(64));
/// Whether the next value dropped clears the map.
static CLEARS: AtomicBool = AtomicBool::new(false);

fn clears_the_map_once() {
    if CLEARS.swap(false, Ordering::SeqCst) {
        MAP.clear();
    }
}

/// Runs `call` on a thread of its own: whether it returned in time.
fn returns(call: impl FnOnce() + Send + 'static) -> bool {
    let (done, waited) = mpsc::channel();
    thread::spawn(move || {
        call();
        let _ = done.send(());
    });
    waited.recv_timeout(DEADLINE).is_ok()
}

/// The migration of a resize clones its values under the resize's guard. The first clone
/// retires a value of another map and sends it to reclamation: the thread is pinned, so the
/// value is freed when the resize drops its guard.
fn a_resize_frees_under_its_guard() {
    static OTHER: LazyLock<HashMap<u64, Loud>> = LazyLock::new(HashMap::new);
    static RETIRED: AtomicBool = AtomicBool::new(false);
    let value = || Loud {
        on_clone: || {
            if RETIRED.swap(true, Ordering::SeqCst) {
                return;
            }
            OTHER.insert(
                1,
                Loud {
                    on_clone: || {},
                    on_drop: clears_the_map_once,
                },
            );
            // The clone this answers is dropped here, before the flag is set.
            assert!(OTHER.remove(&1).is_some());
            kovan::flush();
            CLEARS.store(true, Ordering::SeqCst);
        },
        on_drop: || {},
    };
    // The 49th entry takes the 64 buckets past three quarters.
    assert!(
        returns(move || {
            for key in 0..49 {
                MAP.insert(key, value());
            }
        }),
        "a resize whose guard freed a value that clears the map did not return in {DEADLINE:?}"
    );
    assert!(
        RETIRED.load(Ordering::SeqCst) && !CLEARS.load(Ordering::SeqCst),
        "the resize's guard freed no value"
    );
    assert!(MAP.is_empty(), "the value's destructor cleared the map");
}

/// Every clear retires the table it replaces with the value in it, and one retire in so many
/// sends what the thread retired to reclamation under the clear's guard, which frees it.
fn a_clear_frees_under_its_guard() {
    let clears = || {
        for _ in 0..128 {
            MAP.insert(
                1,
                Loud {
                    on_clone: || {},
                    on_drop: clears_the_map_once,
                },
            );
            MAP.clear();
        }
    };
    // Without the destructor's clear the same calls return.
    assert!(returns(clears));
    CLEARS.store(true, Ordering::SeqCst);
    assert!(
        returns(clears),
        "a clear whose guard freed a value that clears the map did not return in {DEADLINE:?}"
    );
    assert!(
        !CLEARS.load(Ordering::SeqCst),
        "no value was dropped during the clears"
    );
}

#[test]
fn a_resize_and_a_clear_free_what_they_retired_after_the_latch() {
    a_resize_frees_under_its_guard();
    a_clear_frees_under_its_guard();
    assert!(returns(|| MAP.clear()));
}
