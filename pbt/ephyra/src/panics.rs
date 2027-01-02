//! Panics a case asks for: in a user's closure, `Clone`, `Hash`, `Eq`, `Drop` or hook.
//!
//! A fuse goes off once, and never on a thread that is unwinding already, so an injected panic
//! never aborts the process. The fuses are the process's: the cases that use them hold
//! [`serial`](crate::serial).

use crate::Tracked;
use std::any::Any;
use std::cell::Cell;
use std::hash::{Hash, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Once;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// What an injected panic carries.
#[derive(Debug, PartialEq, Eq)]
pub struct Injected;

/// Raises a panic without running the panic hook, so nothing is printed.
pub fn inject() -> ! {
    resume_unwind(Box::new(Injected))
}

/// Runs `body`. `Err` for an injected panic; any other panic goes on.
pub fn caught<R>(body: impl FnOnce() -> R) -> Result<R, Injected> {
    catch_unwind(AssertUnwindSafe(body)).map_err(|panic: Box<dyn Any + Send>| {
        match panic.downcast::<Injected>() {
            Ok(injected) => *injected,
            Err(other) => resume_unwind(other),
        }
    })
}

/// Where a case can ask for a panic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ephyra::Arbitrary)]
pub enum Site {
    /// A value's `Clone`.
    Clone,
    /// A key's `Hash`.
    Hash,
    /// A key's `PartialEq`.
    Eq,
    /// A value's `Drop`.
    Drop,
    /// A user's closure.
    Closure,
    /// A commit or rollback hook.
    Hook,
}

/// The calls of each site left until its panic, 0 for a site that is not armed.
static FUSES: [AtomicU64; 6] = [const { AtomicU64::new(0) }; 6];
static WENT_OFF: AtomicBool = AtomicBool::new(false);

/// The `nth` call (from 1) of `burn(site)` from now on panics, once.
pub fn arm(site: Site, nth: u64) {
    FUSES[site as usize].store(nth, Ordering::SeqCst);
}

/// Takes every fuse back. True when one went off since the last `disarm`.
pub fn disarm() -> bool {
    for fuse in &FUSES {
        fuse.store(0, Ordering::SeqCst);
    }
    WENT_OFF.swap(false, Ordering::SeqCst)
}

/// A place where the case may panic.
pub fn burn(site: Site) {
    // A call made while unwinding is not counted: a panic there would end the process.
    if std::thread::panicking() {
        return;
    }
    let fuse = &FUSES[site as usize];
    let left = fuse.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
        left.checked_sub(1)
    });
    if left == Ok(1) {
        WENT_OFF.store(true, Ordering::SeqCst);
        inject();
    }
}

/// A [`Tracked`] whose `Clone`, `Hash`, `PartialEq` and `Drop` burn.
#[derive(Debug)]
pub struct Brittle(pub Tracked);

impl Clone for Brittle {
    fn clone(&self) -> Self {
        burn(Site::Clone);
        Brittle(self.0.clone())
    }
}

impl Hash for Brittle {
    fn hash<H: Hasher>(&self, state: &mut H) {
        burn(Site::Hash);
        self.0.hash(state);
    }
}

impl PartialEq for Brittle {
    fn eq(&self, other: &Self) -> bool {
        burn(Site::Eq);
        self.0 == other.0
    }
}

impl Eq for Brittle {}

impl Drop for Brittle {
    /// A panic here still drops the value inside: fields are dropped while it unwinds.
    fn drop(&mut self) {
        burn(Site::Drop);
    }
}

thread_local! {
    static QUIET: Cell<bool> = const { Cell::new(false) };
}

/// Installs, once, a panic hook that says nothing on a thread inside [`quietly`] and hands
/// every other panic to the hook that was there.
pub(crate) fn install_hook() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let others = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if !QUIET.get() {
                others(info);
            }
        }));
    });
}

/// Runs `body` with the panic hook silent on this thread: for panics that kovan raises itself.
/// The hook is installed by [`config`](crate::config).
pub fn quietly<R>(body: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            QUIET.set(self.0);
        }
    }
    let _restore = Restore(QUIET.replace(true));
    body()
}
