//! The names of `std::thread` the crate waits with. With `std` they are the
//! standard ones. Without it there is no thread to park: a park, timed or not,
//! and a sleep are one [`kovan::yield_now`] and return, and an unpark does
//! nothing. Every wait loop looks again at what it waits for, and at the clock,
//! after each of them, so it goes on yielding until one of the two ends it.

// `after`, `tick` and `Signal` are native-only (see the crate's platform notes),
// and under shuttle `Signal` parks shuttle's thread.
#![cfg_attr(
    any(target_arch = "wasm32", feature = "shuttle"),
    allow(unused_imports, dead_code)
)]

#[cfg(any(feature = "std", not(feature = "no-std")))]
pub(crate) use std::thread::{Thread, current, park, park_timeout, sleep};

#[cfg(all(feature = "no-std", not(feature = "std")))]
pub(crate) use polling::{Thread, current, park, park_timeout, sleep};

#[cfg(all(feature = "no-std", not(feature = "std")))]
mod polling {
    use core::time::Duration;

    pub(crate) struct Thread;

    impl Thread {
        #[inline]
        pub(crate) fn unpark(&self) {}
    }

    #[inline]
    pub(crate) fn current() -> Thread {
        Thread
    }

    #[inline]
    pub(crate) fn park() {
        kovan::yield_now();
    }

    // The two below do not wait out their duration: nothing could end them
    // early, and a message that arrives meanwhile would wait with them.
    #[inline]
    pub(crate) fn park_timeout(_: Duration) {
        park();
    }

    #[inline]
    pub(crate) fn sleep(_: Duration) {
        park();
    }
}
