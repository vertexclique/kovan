//! D-9: a write that finds the table too full works out the new capacity from the table it wrote
//! to, lets its guard go, and asks for the resize. When other writes grew the table further in
//! between, the late request replaces it by a smaller one, whatever it holds.
//!
//! `HashMap::with_capacity_and_hasher`: "The map grows when its load factor exceeds 0.75 and
//! shrinks when it falls below 0.25". The delay here is a destructor that runs when the guard is
//! let go; a thread the system takes off its processor there is delayed the same way.

mod common;

use common::{Identity, Key, SAME_HASH, Stop, on_eq, serial};
use kovan_map::{HashMap, HopscotchMap};
use std::sync::LazyLock;
use std::thread;

/// A value whose original waits at its stop, if it has one, when it is dropped.
struct Value {
    on_drop: Option<&'static Stop>,
}

impl Clone for Value {
    fn clone(&self) -> Self {
        Self { on_drop: None }
    }
}

impl Drop for Value {
    fn drop(&mut self) {
        if let Some(stop) = self.on_drop {
            stop.wait_here();
        }
    }
}

const PLAIN: Value = Value { on_drop: None };

/// The insert of the 49th entry into 64 buckets asks for 128. Other inserts fill the map up to
/// `entries` entries before that request is made (`late`), or after it. Returns the capacity
/// before the late request and after it, and the number of entries.
macro_rules! grow_with_a_delay {
    ($map:ident, $entries:expr, $late:expr) => {{
        static MAP: LazyLock<$map<Key, Value, Identity>> =
            LazyLock::new(|| $map::with_capacity_and_hasher(64, Identity));
        static IN_WALK: Stop = Stop::new();
        static BEFORE_REQUEST: Stop = Stop::new();
        // Every key has a home of its own in 128 buckets, but for the one inserted late, whose
        // home is key 0's: the hopscotch map's copy into 128 finds a slot for each.
        for n in [0].into_iter().chain(17..64) {
            MAP.insert(Key(n), PLAIN);
        }
        let another = $map::with_capacity_and_hasher(64, Identity);
        let on_drop = Some(&BEFORE_REQUEST);
        another.insert(Key(0), Value { on_drop });

        // The insert stands in its walk with its guard pinned, at the comparison with key 0.
        let insert = thread::spawn(|| {
            let mut compared = false;
            on_eq(move |_, _| {
                if !std::mem::replace(&mut compared, true) {
                    IN_WALK.wait_here();
                }
            });
            MAP.insert(Key(SAME_HASH), PLAIN);
        });
        IN_WALK.reached();
        // A value of another map is retired: the insert's guard holds it, so its destructor runs
        // when the insert lets that guard go, right before it asks for the resize.
        let remove = thread::spawn(move || {
            assert!(another.remove(&Key(0)).is_some());
            kovan::flush();
        });
        remove.join().unwrap();
        IN_WALK.open();
        BEFORE_REQUEST.reached();
        assert_eq!((MAP.len(), MAP.capacity()), (49, 64));

        let fill = || MAP.extend((64..64 + $entries - 49).map(|n| (Key(n), PLAIN)));
        let before = if $late {
            fill();
            let before = MAP.capacity();
            BEFORE_REQUEST.open();
            insert.join().unwrap();
            before
        } else {
            BEFORE_REQUEST.open();
            insert.join().unwrap();
            let before = MAP.capacity();
            fill();
            before
        };
        (before, MAP.capacity(), MAP.len())
    }};
}

#[test]
fn an_insert_does_not_shrink_the_chained_map() {
    let _serial = serial();
    let (before, after, entries) = grow_with_a_delay!(HashMap, 2_000, true);
    assert!(
        after >= before,
        "{entries} entries: an insert replaced the {before} buckets by {after}"
    );
}

#[test]
fn an_insert_does_not_shrink_the_hopscotch_map() {
    let _serial = serial();
    let (before, after, entries) = grow_with_a_delay!(HopscotchMap, 110, true);
    assert!(
        after >= before,
        "{entries} entries: an insert replaced the {before} buckets by {after}"
    );
}

#[test]
fn control_a_request_in_time_grows_the_table() {
    let _serial = serial();
    assert_eq!(
        grow_with_a_delay!(HashMap, 2_000, false),
        (128, 4_096, 2_000)
    );
    assert_eq!(
        grow_with_a_delay!(HopscotchMap, 110, false),
        (128, 256, 110)
    );
}
