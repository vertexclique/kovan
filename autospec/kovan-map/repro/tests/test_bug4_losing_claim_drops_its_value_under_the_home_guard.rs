//! D-4: an `insert_if_absent` (or `get_or_insert`) of the hopscotch map that finds, under its
//! key's home guard, that another call inserted the key first drops its own key and value before
//! it releases that guard. A destructor of theirs that writes to a key of the same home waits for
//! the guard its own thread holds, for good, and every other writer of the home (and a resize)
//! waits with it.
//!
//! `HopscotchMap::insert_if_absent`: "A call that finds the key present drops its own key and
//! value, once". No documentation says that a destructor must not write to the map, and the code
//! states "a guard holder never waits for anything" (`kovan-map/src/hopscotch.rs`).

mod common;

use common::{Constant, DEADLINE, GRACE, Key, Stop, holds_within, on_eq, returns_within};
use kovan_map::{HashMap, HopscotchMap};
use std::sync::LazyLock;
use std::thread;

const OTHER: u64 = 1;
const KEY: u64 = 2;
const THIRD: u64 = 3;

/// A value that runs `on_drop` when the instance given to the map is dropped.
struct Value {
    on_drop: Option<fn()>,
}

impl Clone for Value {
    fn clone(&self) -> Self {
        Self { on_drop: None }
    }
}

impl Drop for Value {
    fn drop(&mut self) {
        if let Some(on_drop) = self.on_drop {
            on_drop();
        }
    }
}

const PLAIN: Value = Value { on_drop: None };

/// Two calls race to insert `KEY`; the value of the one that loses removes `OTHER`, a key of the
/// same home, when it is dropped.
macro_rules! losing_claim {
    ($map:ident) => {{
        static MAP: LazyLock<$map<Key, Value, Constant>> =
            LazyLock::new(|| $map::with_capacity_and_hasher(64, Constant));
        static LOOKING: Stop = Stop::new();
        MAP.insert(Key(OTHER), PLAIN);

        // The loser has read which entries the home holds, and compares the first.
        let loser = thread::spawn(|| {
            let mut compared = false;
            on_eq(move |_, _| {
                if !std::mem::replace(&mut compared, true) {
                    LOOKING.wait_here();
                }
            });
            let on_drop: fn() = || {
                MAP.remove(&Key(OTHER));
            };
            let value = Value {
                on_drop: Some(on_drop),
            };
            MAP.insert_if_absent(Key(KEY), value).is_some()
        });
        LOOKING.reached();
        // The winner.
        assert!(MAP.insert(Key(KEY), PLAIN).is_none());
        LOOKING.open();

        let returned = holds_within(GRACE, || loser.is_finished());
        let others_write = returns_within(GRACE, || drop(MAP.insert(Key(THIRD), PLAIN))).is_some();
        if returned {
            assert!(loser.join().unwrap(), "the claim did not lose");
        }
        (returned, others_write)
    }};
}

#[test]
fn a_losing_claim_of_the_hopscotch_map_returns() {
    let (returned, others_write) = losing_claim!(HopscotchMap);
    assert!(
        returned && others_write,
        "after {GRACE:?}: the losing claim returned: {returned}; another key of its home can be \
         inserted: {others_write}"
    );
}

#[test]
fn control_a_losing_claim_of_the_chained_map_returns() {
    assert_eq!(losing_claim!(HashMap), (true, true));
}

#[test]
fn control_a_losing_claim_whose_value_writes_nothing_returns() {
    static MAP: LazyLock<HopscotchMap<Key, Value, Constant>> =
        LazyLock::new(|| HopscotchMap::with_capacity_and_hasher(64, Constant));
    static DROPPED: Stop = Stop::new();
    MAP.insert(Key(KEY), PLAIN);
    let value = Value {
        on_drop: Some(|| DROPPED.arrive()),
    };
    let present = returns_within(DEADLINE, || MAP.insert_if_absent(Key(KEY), value).is_some());
    assert_eq!(present, Some(true));
    DROPPED.reached();
}
