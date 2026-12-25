//! The crate's time. With `std`, `Instant` is the standard one. Without it an
//! `Instant` is one reading of the program's clock ([`clock!`](crate::clock)),
//! and it keeps the way to read that clock again: only `Instant::now` names the
//! program's symbol, so a program that never makes one needs no `clock!` line.

#[cfg(any(feature = "std", not(feature = "no-std")))]
pub use std::time::Instant;
#[cfg(all(feature = "no-std", not(feature = "std")))]
pub use without_std::Instant;

/// The time now, on the clock `at` was read from: with `std` there is one.
#[cfg(any(feature = "std", not(feature = "no-std")))]
#[inline]
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
pub(crate) fn now_for(_at: Instant) -> Instant {
    Instant::now()
}

#[cfg(all(feature = "no-std", not(feature = "std")))]
pub(crate) use without_std::now_for;

#[cfg(all(feature = "no-std", not(feature = "std")))]
mod without_std {
    use core::cmp::Ordering;
    use core::fmt;
    use core::hash::{Hash, Hasher};
    use core::ops::{Add, AddAssign, Sub, SubAssign};
    use core::time::Duration;

    unsafe extern "Rust" {
        /// The program's `clock!` line.
        fn _kovan_channel_clock() -> Duration;
    }

    fn program_clock() -> Duration {
        // SAFETY: defined by the program's `clock!` line, a function with no
        // arguments and no contract.
        unsafe { _kovan_channel_clock() }
    }

    /// A point of the program's clock, with the names of `std::time::Instant`.
    ///
    /// It holds the time since the clock's fixed point, so no `Instant` is
    /// earlier than that point: a subtraction that would go below it answers
    /// the fixed point itself (`checked_sub` answers `None`), and a sum past
    /// the range of [`Duration`] stays at its end.
    #[derive(Clone, Copy)]
    pub struct Instant {
        since: Duration,
        clock: fn() -> Duration,
    }

    /// The time now on the clock `at` was read from.
    #[inline]
    pub(crate) fn now_for(at: Instant) -> Instant {
        Instant {
            since: (at.clock)(),
            clock: at.clock,
        }
    }

    impl Instant {
        /// The time now, on the clock the program named with
        /// [`clock!`](crate::clock).
        #[inline]
        pub fn now() -> Self {
            Self {
                since: program_clock(),
                clock: program_clock,
            }
        }

        /// The time from this instant to now.
        pub fn elapsed(&self) -> Duration {
            now_for(*self).duration_since(*self)
        }

        /// The time from `earlier` to this instant, zero if `earlier` is later.
        pub fn duration_since(&self, earlier: Instant) -> Duration {
            self.saturating_duration_since(earlier)
        }

        /// The time from `earlier` to this instant, `None` if `earlier` is later.
        pub fn checked_duration_since(&self, earlier: Instant) -> Option<Duration> {
            self.since.checked_sub(earlier.since)
        }

        /// The time from `earlier` to this instant, zero if `earlier` is later.
        pub fn saturating_duration_since(&self, earlier: Instant) -> Duration {
            self.since.saturating_sub(earlier.since)
        }

        /// This instant `duration` later, `None` past the range.
        pub fn checked_add(&self, duration: Duration) -> Option<Instant> {
            Some(Self {
                since: self.since.checked_add(duration)?,
                clock: self.clock,
            })
        }

        /// This instant `duration` earlier, `None` before the fixed point.
        pub fn checked_sub(&self, duration: Duration) -> Option<Instant> {
            Some(Self {
                since: self.since.checked_sub(duration)?,
                clock: self.clock,
            })
        }
    }

    impl Add<Duration> for Instant {
        type Output = Instant;

        fn add(self, duration: Duration) -> Instant {
            Self {
                since: self.since.saturating_add(duration),
                clock: self.clock,
            }
        }
    }

    impl Sub<Duration> for Instant {
        type Output = Instant;

        fn sub(self, duration: Duration) -> Instant {
            Self {
                since: self.since.saturating_sub(duration),
                clock: self.clock,
            }
        }
    }

    impl Sub<Instant> for Instant {
        type Output = Duration;

        fn sub(self, earlier: Instant) -> Duration {
            self.saturating_duration_since(earlier)
        }
    }

    impl AddAssign<Duration> for Instant {
        fn add_assign(&mut self, duration: Duration) {
            *self = *self + duration;
        }
    }

    impl SubAssign<Duration> for Instant {
        fn sub_assign(&mut self, duration: Duration) {
            *self = *self - duration;
        }
    }

    // A program has one clock: the time alone orders its instants.
    impl PartialEq for Instant {
        fn eq(&self, other: &Self) -> bool {
            self.since == other.since
        }
    }

    impl Eq for Instant {}

    impl PartialOrd for Instant {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for Instant {
        fn cmp(&self, other: &Self) -> Ordering {
            self.since.cmp(&other.since)
        }
    }

    impl Hash for Instant {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.since.hash(state);
        }
    }

    impl fmt::Debug for Instant {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Instant")
                .field("since", &self.since)
                .finish()
        }
    }
}

/// Names the clock of a program built without `std`, which `after`, `tick` and
/// [`Instant::now`](crate::Instant) read the time from.
///
/// Written once in the whole program, at the top level of any crate. The
/// argument is a `fn() -> core::time::Duration`: the time since any fixed
/// point, never going back. A hardware counter is often narrower than the time
/// it should cover and wraps: the program extends it. A program that uses no
/// timed call needs no line; one that does and has none does not link: the
/// symbol `_kovan_channel_clock` is missing.
///
/// Without `std` the line expands to an `unsafe` attribute, so a crate with
/// `#![forbid(unsafe_code)]` cannot hold it, and under `deny` it needs an
/// `allow`.
///
/// With `std` the crate reads the standard clock: the line is type-checked and
/// defines nothing, so one program builds in both configurations.
///
/// ```
/// use core::time::Duration;
///
/// fn uptime() -> Duration {
///     // A kernel reads its timer here.
/// #   Duration::ZERO
/// }
///
/// kovan_channel::clock!(uptime);
/// # fn main() {}
/// ```
#[macro_export]
macro_rules! clock {
    ($clock:expr $(,)?) => {
        $crate::__clock!($clock);
    };
}

/// [`clock!`](crate::clock) where the crate reads the standard clock.
#[cfg(any(feature = "std", not(feature = "no-std")))]
#[doc(hidden)]
#[macro_export]
macro_rules! __clock {
    ($clock:expr) => {
        const _: () = {
            #[allow(dead_code)]
            fn _kovan_channel_clock() -> ::core::time::Duration {
                let clock: fn() -> ::core::time::Duration = $clock;
                clock()
            }
        };
    };
}

/// [`clock!`](crate::clock) where the program has the clock: the symbol the
/// crate reads the time through.
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[doc(hidden)]
#[macro_export]
macro_rules! __clock {
    ($clock:expr) => {
        const _: () = {
            #[unsafe(no_mangle)]
            extern "Rust" fn _kovan_channel_clock() -> ::core::time::Duration {
                let clock: fn() -> ::core::time::Duration = $clock;
                clock()
            }
        };
    };
}
