//! D-6: a resize or a clear of the chained map drops its guard, which runs destructors, before it
//! lets the latch go. A destructor that clears the map then waits for the latch its own thread
//! holds, for good, and so does every later clear.
//!
//! No documentation says that a destructor must not clear the map.

mod common;

use common::{Constant, GRACE, returns_within};
use kovan_map::HashMap;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};

static MAP: LazyLock<HashMap<u64, Value, Constant>> =
    LazyLock::new(|| HashMap::with_capacity_and_hasher(64, Constant));

/// Whether a value that is dropped clears the map (once).
static CLEARS: AtomicBool = AtomicBool::new(false);

#[derive(Clone)]
struct Value;

impl Drop for Value {
    fn drop(&mut self) {
        if CLEARS.swap(false, Ordering::SeqCst) {
            MAP.clear();
        }
    }
}

/// Clears `times` times a map of one entry: every 64th value a thread retires sends what it
/// retired to reclamation, and the guard of that clear frees it.
fn fill_and_clear(times: usize) {
    for _ in 0..times {
        MAP.insert(1, Value);
        MAP.clear();
    }
}

#[test]
fn a_clear_whose_guard_drops_a_value_that_clears_the_map_returns() {
    // Without the destructor's clear the same calls return.
    assert!(returns_within(GRACE, || fill_and_clear(128)).is_some());

    CLEARS.store(true, Ordering::SeqCst);
    let returned = returns_within(GRACE, || fill_and_clear(128)).is_some();
    let ran = !CLEARS.load(Ordering::SeqCst);
    let others_clear = returns_within(GRACE, || MAP.clear()).is_some();
    assert!(ran, "no value was dropped: the case was not reached");
    assert!(
        returned && others_clear,
        "after {GRACE:?}: the clears returned: {returned}; another clear returns: {others_clear}"
    );
}
