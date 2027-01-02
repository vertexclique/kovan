//! Where a thread's handle lives, and what ends it.
//!
//! With `std` the handle is a thread-local of kovan's own, and a second
//! thread-local runs the thread's exit when the thread ends. Without `std`
//! the language has no thread-locals: the program keeps one [`Local`] a
//! thread and names it once with [`local!`](crate::local), or turns the
//! `single-thread` feature on and kovan keeps the only one itself. The
//! thread's exit is then a call it makes, [`Local::exit`].
//!
//! Invariant, in every configuration: all kovan calls of one thread reach
//! the same handle, and no two threads reach one handle at the same time.

use super::Handle;

// vertexia: shuttle's `thread::spawn` schedules cooperative, stackful
// coroutines that all run on one real OS thread ("Shuttle tests are single
// threaded" -- shuttle's own `runtime::thread::continuation` doc). A plain
// `std::thread_local!` `HANDLE` (below) is scoped to that one OS thread, so
// every kovan-based "thread" a shuttle test spawns would silently share the
// same `Handle` -- same `tid`, same epoch cache, same batch -- collapsing
// every per-thread slot the reclamation protocol depends on into one and
// making any interleaving-dependent bug in it unreachable (confirmed
// empirically: the map resize/reclaim shuttle test could not reproduce the
// proxy-birth-epoch UAF this crate has a real regression test for, with
// std's `thread_local!`, at any iteration budget, until this shadow import
// was added). `shuttle::thread_local!` builds a `shuttle::thread::LocalKey`
// instead, which is keyed per-task the way this algorithm needs. Only
// shadows the macro name used below; every other type stays untouched.
#[cfg(feature = "shuttle")]
use shuttle::thread_local;

/// The kovan state of one thread, for a program built without `std`.
///
/// A thread is whatever can be interrupted by another at any point and go
/// on later: an operating-system thread, a task of a preemptive kernel, an
/// interrupt handler. Each one that calls kovan has a `Local` of its own,
/// and [`local!`](crate::local) tells kovan how to find it. A program with
/// one thread needs neither: the `single-thread` feature keeps the only
/// `Local` inside kovan.
///
/// ```
/// static TASKS: [kovan::Local; 4] = [const { kovan::Local::new() }; 4];
/// # fn current_task() -> usize { 0 }
///
/// // SAFETY: a task has one index for its whole life, and no two tasks
/// // share one.
/// kovan::local!(unsafe &TASKS[current_task()]);
/// ```
///
/// A thread ends its use of kovan with [`Local::exit`]. A `Local` holds
/// nothing until its thread first calls kovan, and has no destructor: one
/// that goes away without that call leaves its thread ID taken and the last
/// values it retired unfreed. After that call a `Local` holds nothing again,
/// and may serve the next thread.
///
/// With `std` kovan keeps a thread's state in a thread-local of its own. The
/// type exists there so that the same program builds in both configurations,
/// and is never used.
pub struct Local {
    #[cfg_attr(any(feature = "std", not(feature = "no-std")), allow(dead_code))]
    handle: Handle,
}

// SAFETY: no safe function reads or writes a `Local` it is given: its state
// is reached only through the expression given to `local!`, whose `unsafe`
// carries the promise that one thread uses a `Local` at a time. The state
// names no thread: an ID, the slots of that ID, and the values retired under
// it.
unsafe impl Send for Local {}
// SAFETY: as for `Send`.
unsafe impl Sync for Local {}

impl Local {
    /// A state that holds nothing: no thread ID, no retired value.
    pub const fn new() -> Self {
        Self {
            handle: Handle::new(),
        }
    }

    /// Runs the calling thread's exit: what the thread retired is submitted
    /// to reclamation, and its thread ID goes back for another thread.
    ///
    /// Without `std` kovan cannot see a thread end, so a thread calls this
    /// before it does. A thread that ends without it keeps its ID, and the
    /// values of its last, unfilled batch stay unfreed, for the life of the
    /// process. A call made by the destructor of a value while kovan frees
    /// it does nothing.
    ///
    /// A guard that is live during the call keeps its section, and the exit
    /// ends with the drop of the thread's last guard.
    ///
    /// Once the exit has ended the `Local` is as a new one: it may be given
    /// to another thread, and a kovan call through it starts over (it claims
    /// an ID and keeps it), so a thread that calls kovan after its exit calls
    /// this again before it ends. A call that finds nothing to give back
    /// costs a few instructions.
    ///
    /// With `std` the exit runs by itself when the thread ends, and this does
    /// nothing.
    pub fn exit() {
        #[cfg(all(feature = "no-std", not(feature = "std")))]
        with_handle(Handle::exit_once);
    }
}

impl Default for Local {
    fn default() -> Self {
        Self::new()
    }
}

// No `Drop`: an exit run by a drop would hold the `Local` exclusively while
// the destructors it runs reach the same `Local` through `local!`.

#[cfg(all(feature = "no-std", not(feature = "std")))]
impl Handle {
    /// The thread's exit as a call: once, and never inside a reclamation of
    /// this handle (a destructor kovan runs called it), where `cleanup` must
    /// not run and a `flush` returns at once too.
    fn exit_once(&self) {
        if !self.exited.get() && !self.in_reclaim.get() {
            self.cleanup();
        }
    }
}

/// Names the [`Local`] of the calling thread, for a program built without
/// `std`, and optionally what a thread runs while it waits for another.
///
/// Written once in the whole program, at the top level of any crate. The
/// first argument is an expression that kovan evaluates at each of its calls
/// and that gives a `&Local` or a `*const Local`; keep it short, since it
/// runs on every `pin()` and every load. A program without this line does
/// not link: the symbol `_kovan_local` is missing.
///
/// ```
/// static STATE: kovan::Local = kovan::Local::new();
///
/// // SAFETY: this program has one thread.
/// kovan::local!(unsafe &STATE);
/// ```
///
/// `yield:` names a function a thread calls while it waits for another
/// thread to finish a step ([`yield_now`](crate::yield_now)), for instance
/// the kernel's yield. Without it the wait is a spin hint. Where threads of
/// different priority share one core, name a function that lets the lower
/// one run: a spin never does, and the higher thread would wait for good.
///
/// ```
/// # static STATE: kovan::Local = kovan::Local::new();
/// # fn task_yield() {}
/// // SAFETY: this program has one thread.
/// kovan::local!(unsafe &STATE, yield: task_yield);
/// ```
///
/// With `std`, or with the `single-thread` feature, kovan keeps the state
/// itself: the line is checked and has no effect, so one program builds in
/// every configuration.
///
/// # Safety
///
/// The word `unsafe` in the line is the program's promise that the
/// expression
///
/// - gives the same `Local` at every call a thread makes, from its first
///   kovan call to its last, the drop of its last [`Guard`](crate::Guard)
///   included;
/// - never gives a `Local` that another thread is using. A task that moves
///   between cores keeps its `Local`: a `Local` a core is right only where a
///   thread cannot be moved or interrupted between two kovan calls;
/// - gives a `Local` that stays valid for as long as the thread calls kovan.
#[macro_export]
macro_rules! local {
    (unsafe $state:expr $(,)?) => {
        $crate::__local!($state, ::core::hint::spin_loop);
    };
    (unsafe $state:expr, yield: $wait:expr $(,)?) => {
        $crate::__local!($state, $wait);
    };
}

/// [`local!`](crate::local) where kovan keeps the state itself: the
/// arguments are type-checked and define nothing.
#[cfg(any(feature = "std", not(feature = "no-std"), feature = "single-thread"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __local {
    ($state:expr, $wait:expr) => {
        const _: () = {
            #[allow(dead_code, unused_unsafe)]
            fn state() -> *const $crate::Local {
                unsafe { $state }
            }
            #[allow(dead_code)]
            fn wait() {
                ($wait)()
            }
        };
    };
}

/// [`local!`](crate::local) where the program keeps the state: the two
/// symbols kovan calls.
#[cfg(all(
    feature = "no-std",
    not(feature = "std"),
    not(feature = "single-thread")
))]
#[doc(hidden)]
#[macro_export]
macro_rules! __local {
    ($state:expr, $wait:expr) => {
        const _: () = {
            #[unsafe(no_mangle)]
            extern "Rust" fn _kovan_local() -> *const $crate::Local {
                #[allow(unused_unsafe)]
                unsafe {
                    $state
                }
            }
            #[unsafe(no_mangle)]
            extern "Rust" fn _kovan_yield() {
                ($wait)()
            }
        };
    };
}

/// What a thread runs while it waits for another thread to finish a step: a
/// table that is being moved, a commit that is half written.
///
/// With `std` the operating system's yield. Without it the function named in
/// [`local!`](crate::local) after `yield:`, or a spin hint when none is
/// named or the `single-thread` feature is on. The kovan crates call it
/// wherever they wait; kovan itself never waits.
#[inline]
pub fn yield_now() {
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    std::thread::yield_now();
    #[cfg(all(feature = "no-std", not(feature = "std"), feature = "single-thread"))]
    core::hint::spin_loop();
    #[cfg(all(
        feature = "no-std",
        not(feature = "std"),
        not(feature = "single-thread")
    ))]
    // SAFETY: defined by the program's `local!` line, a function with no
    // arguments and no contract.
    unsafe {
        _kovan_yield()
    }
}

/// This thread's handle: a thread-local with no destructor (see `Handle`).
/// On nightly a `#[thread_local]` static; elsewhere a `thread_local!` with
/// a const initializer, which for a type with no destructor is one address
/// too, with no state to check.
#[cfg(all(any(feature = "std", not(feature = "no-std")), feature = "nightly"))]
#[thread_local]
static HANDLE: Handle = Handle::new();

#[cfg(all(
    any(feature = "std", not(feature = "no-std")),
    not(feature = "nightly")
))]
thread_local! {
    static HANDLE: Handle = const { Handle::new() };
}

/// The only thread's state (`single-thread`).
#[cfg(all(feature = "no-std", not(feature = "std"), feature = "single-thread"))]
static LOCAL: Local = Local::new();

#[cfg(all(
    feature = "no-std",
    not(feature = "std"),
    not(feature = "single-thread")
))]
unsafe extern "Rust" {
    /// The calling thread's `Local`: the program's `local!` line.
    fn _kovan_local() -> *const Local;
    /// What a waiting thread runs: the same line.
    fn _kovan_yield();
}

/// Run `f` on this thread's handle.
#[inline(always)]
pub(super) fn with_handle<R>(f: impl FnOnce(&Handle) -> R) -> R {
    #[cfg(all(any(feature = "std", not(feature = "no-std")), feature = "nightly"))]
    {
        f(&HANDLE)
    }
    #[cfg(all(
        any(feature = "std", not(feature = "no-std")),
        not(feature = "nightly")
    ))]
    {
        HANDLE.with(f)
    }
    #[cfg(all(feature = "no-std", not(feature = "std"), feature = "single-thread"))]
    {
        f(&LOCAL.handle)
    }
    #[cfg(all(
        feature = "no-std",
        not(feature = "std"),
        not(feature = "single-thread")
    ))]
    {
        // SAFETY: the program's `local!` line promises a `Local` that is
        // valid, is this thread's at every call, and is no other thread's.
        f(unsafe { &(*_kovan_local()).handle })
    }
}

/// The thread-local whose destructor runs the thread's exit
/// (`Handle::cleanup`): `HANDLE` has none, so that it answers during every
/// thread-local destructor, the exit's own included. Registered when the
/// thread claims an ID or starts a batch (`exit_pending`).
#[cfg(all(
    any(feature = "std", not(feature = "no-std")),
    not(feature = "shuttle")
))]
struct HandleCleanupSentinel;

#[cfg(all(
    any(feature = "std", not(feature = "no-std")),
    not(feature = "shuttle")
))]
impl Drop for HandleCleanupSentinel {
    fn drop(&mut self) {
        with_handle(Handle::cleanup);
    }
}

#[cfg(all(
    any(feature = "std", not(feature = "no-std")),
    not(feature = "shuttle")
))]
thread_local! {
    static HANDLE_CLEANUP_SENTINEL: HandleCleanupSentinel = const { HandleCleanupSentinel };
}

/// Whether this thread's exit is still to run: the sentinel whose
/// destructor runs it is still registered (registered here if it never
/// was). False once it has run, during the thread-local destructors that
/// follow it.
#[cfg(all(
    any(feature = "std", not(feature = "no-std")),
    not(feature = "shuttle")
))]
#[inline]
pub(super) fn exit_pending(_handle: &Handle) -> bool {
    HANDLE_CLEANUP_SENTINEL.try_with(|_| {}).is_ok()
}

// Under shuttle a task's thread-locals cannot reach one another while they
// are destroyed, so the handle runs its exit from a destructor of its own
// and no task-local destructor runs after it.
#[cfg(feature = "shuttle")]
impl Drop for Handle {
    fn drop(&mut self) {
        self.cleanup();
    }
}

#[cfg(feature = "shuttle")]
#[inline]
pub(super) fn exit_pending(_handle: &Handle) -> bool {
    true
}

/// Whether this thread's exit is still to run. Without `std` nothing has to
/// be registered: the exit is a call the thread makes (`Local::exit`), and
/// it is running, or owed to a guard still live, while the handle says so.
/// The handle says so from the exit's first step, as the sentinel of the
/// `std` build is gone from its destructor's first step.
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[inline]
pub(super) fn exit_pending(handle: &Handle) -> bool {
    !handle.exited.get()
}

/// The exit is over: the handle holds no ID, no retired value, and owes
/// nothing. With `std` the thread is ending, and what its last thread-local
/// destructors do finds the exit run.
#[cfg(any(feature = "std", not(feature = "no-std")))]
#[inline]
pub(super) fn exit_finished(_handle: &Handle) {}

/// The exit is over: the handle holds no ID, no retired value, and owes
/// nothing. Without `std` its `Local` may serve another task next (a kernel
/// that reuses a task's slot), so it starts over as a new one does: the next
/// call claims an ID and keeps it, and the exit that gives it back is a call
/// still to come. Left as after the exit, that task would claim and give back
/// an ID at every pin, for good.
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[inline]
pub(super) fn exit_finished(handle: &Handle) {
    handle.exited.set(false);
}
