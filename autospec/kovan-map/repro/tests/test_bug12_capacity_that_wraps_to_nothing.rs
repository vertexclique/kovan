//! D-12: a capacity above 2^63 has no next power of two in 64 bits. In a release build the
//! rounding wraps to 0 and the map is made with the least table, 64 buckets, where every other
//! capacity too large to allocate fails.
//!
//! `HashMap::with_capacity`: "Creates a new empty hash map with at least `capacity` buckets".

use kovan_map::{HashMap, HopscotchMap};
use std::panic::catch_unwind;

/// The capacity of a map asked for `capacity` buckets, or `None` when the constructor panicked.
fn capacities(capacity: usize) -> [Option<usize>; 2] {
    [
        catch_unwind(|| HashMap::<u64, u64>::with_capacity(capacity).capacity()).ok(),
        catch_unwind(|| HopscotchMap::<u64, u64>::with_capacity(capacity).capacity()).ok(),
    ]
}

#[test]
fn a_map_has_the_capacity_asked_for_or_is_not_made() {
    let asked = (1 << 63) + 1;
    assert!(
        capacities(asked)
            .iter()
            .all(|made| made.is_none_or(|made| made >= asked)),
        "asked for {asked} buckets, got (chained, hopscotch) {:?}",
        capacities(asked)
    );
}

#[test]
fn control_the_largest_power_of_two_is_refused() {
    assert_eq!(capacities(1 << 63), [None, None]);
}

#[test]
fn control_a_small_capacity_is_made() {
    assert_eq!(capacities(1000), [Some(1024), Some(1024)]);
}
