//! Both maps round a capacity up to a power of two, and refuse one that no
//! power of two holds. In a release build that rounding wrapped to 0, and a
//! map asked for more than 2^63 buckets was made with 64.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_map::{HashMap, HopscotchMap};
use std::collections::hash_map::DefaultHasher;
use std::hash::BuildHasherDefault;
use std::panic::{self, AssertUnwindSafe};

type Hasher = BuildHasherDefault<DefaultHasher>;

/// The least capacity no power of two holds.
const TOO_LARGE: usize = usize::MAX / 2 + 2;

/// Whether `make` panicked saying that its capacity is too large.
fn said_too_large<R>(make: impl FnOnce() -> R) -> bool {
    match panic::catch_unwind(AssertUnwindSafe(make)) {
        Ok(_) => false,
        Err(panic) => panic
            .downcast_ref::<String>()
            .is_some_and(|said| said.contains("buckets is too large")),
    }
}

#[test]
fn a_capacity_no_power_of_two_holds_is_refused() {
    assert!(
        said_too_large(|| HashMap::<u64, u64, Hasher>::with_capacity_and_hasher(
            TOO_LARGE,
            Hasher::default()
        )),
        "the chained map"
    );
    assert!(
        said_too_large(
            || HopscotchMap::<u64, u64, Hasher>::with_capacity_and_hasher(
                TOO_LARGE,
                Hasher::default()
            )
        ),
        "the hopscotch map"
    );
    assert!(
        said_too_large(|| HashMap::<u64, u64>::with_capacity(TOO_LARGE)),
        "the chained map, default hasher"
    );
    assert!(
        said_too_large(|| HopscotchMap::<u64, u64>::with_capacity(TOO_LARGE)),
        "the hopscotch map, default hasher"
    );
}

#[test]
fn a_capacity_is_rounded_up_to_a_power_of_two() {
    for (asked, got) in [(0, 64), (64, 64), (65, 128), (1000, 1024), (1024, 1024)] {
        assert_eq!(
            HashMap::<u64, u64>::with_capacity(asked).capacity(),
            got,
            "the chained map asked for {asked}"
        );
        assert_eq!(
            HopscotchMap::<u64, u64>::with_capacity(asked).capacity(),
            got,
            "the hopscotch map asked for {asked}"
        );
    }
}
