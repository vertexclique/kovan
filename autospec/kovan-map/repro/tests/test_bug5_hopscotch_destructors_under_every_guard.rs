//! D-5: a resize of the hopscotch map runs destructors of values while it holds the latch and
//! every home guard of the table: those of the copies a shrink made that did not fit. A destructor
//! that writes to the map then waits for its own thread, for good, and every other writer of the
//! map waits with it.
//!
//! A clear retires the values it takes out under the same guards, but kovan runs their destructors
//! when the clear's own guard is dropped, after it has given the latch back: a control.
//!
//! No documentation says that a destructor must not write to the map.

mod common;

use common::{GRACE, Identity, returns_within};
use kovan_map::{HashMap, HopscotchMap};
use std::sync::LazyLock;

/// A key no test inserts.
const ABSENT: u64 = 1 << 40;

/// A value, every instance of which runs `on_drop` when it is dropped.
#[derive(Clone)]
struct Value {
    on_drop: fn(),
}

impl Drop for Value {
    fn drop(&mut self) {
        (self.on_drop)();
    }
}

/// `per_home` keys of home 5 and as many of home 133 in 256 buckets: all of home 5 in 128.
fn keys(per_home: u64) -> impl Iterator<Item = u64> {
    (0..per_home).flat_map(|i| [5 + 256 * i, 133 + 256 * i])
}

#[test]
fn a_remove_whose_shrink_does_not_fit_returns() {
    static MAP: LazyLock<HopscotchMap<u64, Value, Identity>> =
        LazyLock::new(|| HopscotchMap::with_capacity_and_hasher(256, Identity));
    for key in keys(20) {
        MAP.insert(
            key,
            Value {
                on_drop: || drop(MAP.remove(&ABSENT)),
            },
        );
    }
    // 39 entries are left: below a quarter of 256, so the remove asks for 128 buckets, where the
    // 39 have one home, which has room for 32.
    let returned = returns_within(GRACE, || drop(MAP.remove(&5))).is_some();
    let others_write = returns_within(GRACE, || drop(MAP.remove(&133))).is_some();
    assert!(
        returned && others_write,
        "after {GRACE:?}: the remove returned: {returned}; another remove returns: {others_write}"
    );
}

#[test]
fn control_a_remove_whose_shrink_fits_returns() {
    static MAP: LazyLock<HopscotchMap<u64, Value, Identity>> =
        LazyLock::new(|| HopscotchMap::with_capacity_and_hasher(256, Identity));
    for key in keys(10) {
        MAP.insert(
            key,
            Value {
                on_drop: || drop(MAP.remove(&ABSENT)),
            },
        );
    }
    assert!(returns_within(GRACE, || drop(MAP.remove(&5))).is_some());
    assert_eq!(MAP.capacity(), 128, "the shrink did not happen");
}

/// A clear of a map of `entries` values that each write to the map when dropped.
macro_rules! clear {
    ($map:ident, $entries:expr) => {{
        static MAP: LazyLock<$map<u64, Value, Identity>> =
            LazyLock::new(|| $map::with_capacity_and_hasher(1024, Identity));
        for key in 0..$entries {
            MAP.insert(
                key,
                Value {
                    on_drop: || drop(MAP.remove(&ABSENT)),
                },
            );
        }
        returns_within(GRACE, || {
            MAP.clear();
            kovan::flush();
        })
        .is_some()
    }};
}

#[test]
fn control_a_clear_of_the_hopscotch_map_returns() {
    assert!(clear!(HopscotchMap, 200));
}

#[test]
fn control_a_clear_of_the_chained_map_returns() {
    assert!(clear!(HashMap, 200));
}
