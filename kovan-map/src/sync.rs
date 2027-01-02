//! The atomics both maps keep of their own (resize latches, counts, hopscotch control words) and
//! the hint a spinning writer gives while it waits for another thread.
//!
//! Under the `shuttle` feature every one of them is shuttle's instrumented atomic, so shuttle's
//! scheduler can preempt at each load, store and read-modify-write of them, as it can at every
//! pointer operation of `kovan::Atomic` under the same feature. Nothing here costs anything in a
//! build without the feature: the names are `core`'s atomics, and `kovan::AtomicU64` (`core`'s,
//! or `portable-atomic`'s on a target that has no 64-bit atomics).

#[cfg(not(feature = "shuttle"))]
pub(crate) use core::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize};
#[cfg(not(feature = "shuttle"))]
pub(crate) use kovan::AtomicU64;
#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::atomic::{AtomicBool, AtomicIsize, AtomicU64, AtomicUsize};

/// A resize latch that has been taken. Dropping it lets the latch go, also while a panic unwinds
/// (a `pin()` with no thread ID left), so later writers do not wait for it for good.
pub(crate) struct Latch<'a>(pub(crate) &'a AtomicBool);

impl Drop for Latch<'_> {
    #[inline(always)]
    fn drop(&mut self) {
        self.0.store(false, core::sync::atomic::Ordering::Release);
    }
}

/// The pause of a thread spinning on a condition another thread clears (a resize in flight, a
/// held home guard).
///
/// Under shuttle this yields (`shuttle::hint::spin_loop` calls `shuttle::thread::yield_now`),
/// which PCT treats as a change point: without it a spinning thread can keep the higher priority
/// forever and starve the thread it waits for, running out shuttle's step budget on a schedule
/// that is unfair, not wrong.
///
/// Every 64th pause of a thread yields it (with `std`): a waiter whose writer or resizer was
/// preempted gives its core back instead of spinning out its time slice, while a short wait
/// rarely reaches a yield.
///
/// Without `std` every pause is one [`kovan::yield_now`] (the function the program named in
/// `kovan::local!`, or a spin hint): on one core with task priorities, a waiter above the thread
/// it waits for must let it run.
#[inline(always)]
pub(crate) fn spin_hint() {
    #[cfg(feature = "shuttle")]
    {
        shuttle::hint::spin_loop();
    }
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    kovan::yield_now();
    #[cfg(all(
        any(feature = "std", not(feature = "no-std")),
        not(feature = "shuttle")
    ))]
    {
        core::hint::spin_loop();
        if PAUSES
            .try_with(|pauses| {
                let n = pauses.get().wrapping_add(1);
                pauses.set(n);
                n % 64 == 0
            })
            .unwrap_or(false)
        {
            std::thread::yield_now();
        }
    }
}

#[cfg(all(
    any(feature = "std", not(feature = "no-std")),
    not(feature = "shuttle")
))]
std::thread_local! {
    /// This thread's pauses, for `spin_hint`'s yield.
    static PAUSES: core::cell::Cell<u32> = const { core::cell::Cell::new(0) };
}

#[cfg(all(test, feature = "no-std", not(feature = "std")))]
mod tests {
    #[test]
    fn a_pause_runs_the_wait_hook_once() {
        let before = crate::test_local::yields();
        super::spin_hint();
        assert_eq!(crate::test_local::yields(), before + 1);
    }
}
