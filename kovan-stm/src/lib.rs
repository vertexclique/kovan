#![doc(
    html_logo_url = "https://raw.githubusercontent.com/vertexclique/kovan/master/art/kovan-square.svg"
)]
//! High-performance STM using Kovan for memory reclamation.
//!
//! # Architecture
//!
//! This STM uses a TL2-style (Transactional Locking II) algorithm with a global
//! version clock, one for the process: every [`Stm`] engine shares it.
//!
//! - **Reads**: Optimistic. No locks are acquired. Validity is checked via versioning.
//!   Memory safety is guaranteed by Kovan's safe memory reclamation.
//! - **Writes**: Buffered locally. Locks are acquired only during the commit phase.
//! - **Reclamation**: Old data versions are passed to Kovan's `retire` mechanism.
//!
//! # Without `std`
//!
//! With `default-features = false, features = ["no-std"]` the crate is `no_std`
//! and needs `alloc`; `std` is on by default, and wins if both are on. The program gives each thread's state as kovan's crate docs say, and a thread that
//! waits to retry a transaction runs [`kovan::yield_now`].

#![cfg_attr(all(feature = "no-std", not(feature = "std"), not(test)), no_std)]

extern crate alloc;

mod errors;
mod node;
mod transaction;
mod var;

// The unit tests of a build without `std` keep their threads' state in
// thread-locals of `std`, which the test program has.
#[cfg(all(test, feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod test_local;

pub use errors::StmError;
pub use transaction::Transaction;
pub use var::TVar;

use kovan::{AtomicU64, CachePadded, pin};

/// The version clock of every engine: a version says when a commit was, whichever engine ran
/// it, so engines can use a variable together. Even numbers are timestamps; an odd word in a
/// variable means it is locked. Every commit writes the clock, so it has a cache line of its
/// own.
static CLOCK: CachePadded<AtomicU64> = CachePadded::new(AtomicU64::new(0));

/// An STM engine: what runs transactions.
///
/// All engines of a process share one version clock. A variable may be used through any of
/// them, and a transaction of one sees what the others committed, as if they were one.
pub struct Stm {
    _private: (),
}

impl Stm {
    /// Create a new STM engine instance.
    pub const fn new() -> Self {
        Self { _private: () }
    }
}

impl Default for Stm {
    fn default() -> Self {
        Self::new()
    }
}

impl Stm {
    /// Execute a closure atomically.
    ///
    /// This function handles transaction retries automatically.
    ///
    /// DANGER AHEAD: Don't use IO bound operations inside the closure. It will block the entire STM.
    /// They might be retried multiple times, which is not what you may want for IO bound operations.
    ///
    /// The closure must not run another transaction that stores a variable it reads: the inner
    /// one commits at each attempt, so the outer one never does. Give a helper the
    /// `&mut Transaction` instead.
    ///
    /// # Panics
    ///
    /// If the closure returns an error other than [`StmError::Retry`] (a
    /// [`StmError::User`]): [`try_atomically`](Self::try_atomically) answers it
    /// instead.
    ///
    /// # Example
    ///
    /// ```
    /// use kovan_stm::Stm;
    /// let stm = Stm::new();
    /// let var = stm.tvar(10);
    ///
    /// stm.atomically(|tx| {
    ///     let val = tx.load(&var)?;
    ///     tx.store(&var, val + 1)?;
    ///     Ok(())
    /// });
    /// ```
    pub fn atomically<F, T>(&self, f: F) -> T
    where
        F: FnMut(&mut Transaction) -> Result<T, StmError>,
    {
        match self.try_atomically(f) {
            Ok(result) => result,
            Err(e) => panic!("Transaction failed with error: {:?}", e),
        }
    }

    /// Execute a closure atomically, answering the error it returns.
    ///
    /// As [`atomically`](Self::atomically): a conflict or an
    /// [`StmError::Retry`] runs the closure again; any other error (a
    /// [`StmError::User`]) rolls the transaction back (its rollback hooks run,
    /// nothing it stored is published) and is returned.
    ///
    /// The closure must not run another transaction that stores a variable it reads: the inner
    /// one commits at each attempt, so the outer one never does.
    ///
    /// # Example
    ///
    /// ```
    /// use kovan_stm::{Stm, StmError};
    /// let stm = Stm::new();
    /// let balance = stm.tvar(5);
    ///
    /// let withdrawn = stm.try_atomically(|tx| {
    ///     let b = tx.load(&balance)?;
    ///     if b < 10 {
    ///         return Err(StmError::User("insufficient funds".into()));
    ///     }
    ///     tx.store(&balance, b - 10)?;
    ///     Ok(b - 10)
    /// });
    /// assert!(matches!(withdrawn, Err(StmError::User(_))));
    /// assert_eq!(stm.atomically(|tx| tx.load(&balance)), 5);
    /// ```
    pub fn try_atomically<F, T>(&self, mut f: F) -> Result<T, StmError>
    where
        F: FnMut(&mut Transaction) -> Result<T, StmError>,
    {
        // Commits that failed in a row: each waits a little longer before the
        // next attempt, so transactions that keep meeting on a hot variable
        // stop aborting each other at full speed.
        #[cfg(not(feature = "shuttle"))]
        let mut conflicts = 0u32;
        loop {
            let committed = {
                // 1. Enter Kovan critical section
                // This ensures any pointer we read from Kovan Atomics remains valid
                // throughout the transaction attempt.
                let guard = pin();

                // 2. Create transaction context
                let mut tx = Transaction::new(&guard);

                // 3. Run user logic
                match f(&mut tx) {
                    // 4. Attempt to commit
                    Ok(result) => {
                        let committed = tx.commit();
                        // Before `result`, as a failed commit's rollback hooks run
                        // before the answer of its attempt is dropped.
                        drop(tx);
                        committed.then_some(result)
                    }
                    // User explicitly asked to retry
                    Err(StmError::Retry) => {
                        drop(tx);
                        drop(guard);
                        // In a real scheduler, we might backoff/park here.
                        // Under shuttle this yield must be the scheduler's
                        // own (see the fairness note below); a real
                        // `std::thread::yield_now()` is a no-op for
                        // shuttle's cooperative scheduler (every other task
                        // is genuinely parked, not merely de-prioritized).
                        #[cfg(feature = "shuttle")]
                        shuttle::hint::spin_loop();
                        #[cfg(not(feature = "shuttle"))]
                        kovan::yield_now();
                        continue;
                    }
                    // A user error: rolled back (the transaction's drop runs
                    // its rollback hooks), and answered. Dropped by hand, with
                    // the error still a local: a hook that panics then drops
                    // it, where a panic under the `return` would leak it.
                    Err(e) => {
                        drop(tx);
                        drop(guard);
                        return Err(e);
                    }
                }
            };
            if let Some(result) = committed {
                return Ok(result);
            }
            // Commit failed (conflict): retry, the guard already dropped.
            //
            // vertexia: under shuttle, an explicit yield here (not
            // just the instrumented `version_lock` reads/CASes the
            // next attempt performs) is required for the scheduler
            // to guarantee the *other* side of the conflict a turn.
            // Without it, PCT/random can keep re-selecting this
            // thread's retries indefinitely under an unlucky
            // priority draw -- both sides livelocking each other
            // out until shuttle's step budget is exhausted
            // ("exceeded max_steps bound", an unfair schedule, not
            // a real bug -- see `kovan-map`'s `resize_spin_hint` for
            // the identical failure mode and full reasoning).
            #[cfg(feature = "shuttle")]
            shuttle::hint::spin_loop();
            #[cfg(not(feature = "shuttle"))]
            back_off(&mut conflicts);
        }
    }

    /// Create a new transactional variable. Any engine's transactions may use it.
    pub fn tvar<T: Send + Sync + 'static>(&self, data: T) -> TVar<T> {
        TVar::new(data)
    }
}

/// Global singleton for easier usage if preferred, though explicitly passing Stm is cleaner.
pub static STM: Stm = Stm::new();

/// Convenience helper using the global STM instance.
///
/// The closure must not run another transaction that stores a variable it reads: the inner
/// one commits at each attempt, so the outer one never does.
pub fn atomically<F, T>(f: F) -> T
where
    F: FnMut(&mut Transaction) -> Result<T, StmError>,
{
    STM.atomically(f)
}

/// [`Stm::try_atomically`] on the global STM instance.
///
/// The closure must not run another transaction that stores a variable it reads: the inner
/// one commits at each attempt, so the outer one never does.
pub fn try_atomically<F, T>(f: F) -> Result<T, StmError>
where
    F: FnMut(&mut Transaction) -> Result<T, StmError>,
{
    STM.try_atomically(f)
}

/// The wait after the `conflicts`-th failed commit in a row: spins that
/// double up to 64, then [`kovan::yield_now`].
#[cfg(not(feature = "shuttle"))]
fn back_off(conflicts: &mut u32) {
    if *conflicts < 6 {
        for _ in 0..1u32 << *conflicts {
            core::hint::spin_loop();
        }
        *conflicts += 1;
    } else {
        kovan::yield_now();
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use super::{Stm, StmError, back_off};
    use core::sync::atomic::Ordering;

    /// Without `std` the waits are counted: `test_local` names the wait hook.
    fn waits() -> Option<usize> {
        #[cfg(all(feature = "no-std", not(feature = "std")))]
        return Some(crate::test_local::yields());
        #[cfg(any(feature = "std", not(feature = "no-std")))]
        None
    }

    fn assert_waited_once(before: Option<usize>) {
        assert_eq!(waits(), before.map(|n| n + 1));
    }

    #[test]
    fn back_off_past_its_spins_waits_once() {
        let mut conflicts = 0;
        let before = waits();
        for _ in 0..6 {
            back_off(&mut conflicts);
        }
        assert_eq!((conflicts, waits()), (6, before), "a spin does not wait");
        back_off(&mut conflicts);
        assert_waited_once(before);
    }

    #[test]
    fn a_transaction_that_keeps_conflicting_waits() {
        let stm = Stm::new();
        let var = stm.tvar(1u32);
        // Held as a concurrent committer would hold it, so every commit fails.
        var.0.version_lock.fetch_or(1, Ordering::AcqRel);
        let before = waits();
        let mut attempts = 0;
        stm.atomically(|tx| {
            attempts += 1;
            // Six failed commits are spins, the seventh waits.
            if attempts == 8 {
                var.0.version_lock.fetch_and(!1, Ordering::AcqRel);
            }
            tx.store(&var, 2)
        });
        assert_eq!(attempts, 8);
        assert_waited_once(before);
        assert_eq!(stm.atomically(|tx| tx.load(&var)), 2);
    }

    #[test]
    fn a_retry_waits() {
        let stm = Stm::new();
        let before = waits();
        let mut attempts = 0;
        stm.atomically(|_| {
            attempts += 1;
            if attempts == 1 {
                return Err(StmError::Retry);
            }
            Ok(())
        });
        assert_eq!(attempts, 2);
        assert_waited_once(before);
    }
}
