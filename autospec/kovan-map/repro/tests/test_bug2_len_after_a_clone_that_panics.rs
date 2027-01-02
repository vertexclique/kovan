//! D-2: when the value's clone in `HashMap::get_or_insert` panics, the entry is in the map and
//! not in its count: the clone runs after the entry is linked and before it is counted.
//!
//! `HashMap::len`: "Returns the number of elements in the map", "exact in quiescence".
//! `HashMap::is_empty`: "Returns true if the map is empty".

mod common;

use kovan_map::{HashMap, HopscotchMap};
use std::cell::Cell;
use std::panic::{AssertUnwindSafe, catch_unwind};

thread_local! {
    static CLONE_PANICS: Cell<bool> = const { Cell::new(false) };
}

struct Value;

impl Clone for Value {
    fn clone(&self) -> Self {
        assert!(!CLONE_PANICS.get(), "this clone panics");
        Self
    }
}

/// Runs `insert`, whose clone of the value panics, and catches the panic.
fn interrupted(insert: impl FnOnce() -> Value) {
    CLONE_PANICS.set(true);
    let caught = catch_unwind(AssertUnwindSafe(insert));
    CLONE_PANICS.set(false);
    let message = common::message(caught.err().expect("the clone did not run"));
    assert!(message.contains("this clone panics"), "{message}");
}

#[test]
fn len_counts_the_entry_a_panicking_clone_left_in_the_chained_map() {
    let map = HashMap::with_capacity(64);
    interrupted(|| map.get_or_insert(1u64, Value));
    let entries = map.iter().count();
    assert_eq!(
        (map.len(), map.is_empty()),
        (entries, entries == 0),
        "len and is_empty against the {entries} entries the map holds"
    );
}

#[test]
fn control_the_hopscotch_map_counts_it() {
    let map = HopscotchMap::with_capacity(64);
    interrupted(|| map.get_or_insert(1u64, Value));
    let entries = map.iter().count();
    assert_eq!((map.len(), map.is_empty()), (entries, entries == 0));
}
