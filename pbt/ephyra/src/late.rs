//! Code that runs over a thread's exit: in the destructor of a thread-local.
//!
//! Thread-local destructors run in the reverse order of their registration where the platform
//! keeps one, so the thread-local that runs the code is registered before or after kovan's own,
//! and a second one on the other side of kovan's tells whether that order was reached.

use crate::heap;
use std::cell::{Cell, RefCell};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::mpsc;
use std::thread;

/// Whether the case's thread-local is destroyed after kovan's own, or before.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ephyra::Arbitrary)]
pub enum Destroyed {
    /// The code runs when kovan's exit is over.
    AfterKovans,
    /// The code runs before kovan's exit.
    BeforeKovans,
}

/// What the late thread-local runs when it is destroyed.
#[derive(Default)]
struct Late(Option<Box<dyn FnOnce()>>);

impl Drop for Late {
    fn drop(&mut self) {
        if let Some(body) = self.0.take() {
            body();
        }
    }
}

struct Probe;

impl Drop for Probe {
    fn drop(&mut self) {
        PROBED.set(true);
    }
}

thread_local! {
    static LATE: RefCell<Late> = const { RefCell::new(Late(None)) };
    static PROBE: Probe = const { Probe };
    // Const and without a destructor: it answers during every destructor.
    static PROBED: Cell<bool> = const { Cell::new(false) };
}

/// Runs `before` on a fresh thread and `after` in the destructor of a thread-local of it,
/// handing over what `before` answered. The thread is joined, its exit over, before this
/// returns. The flag says whether the order asked for was reached: mark a case where it was
/// not with `classify`. A panic of either closure is raised again here.
pub fn over_the_exit<K: 'static, R: Send + 'static>(
    order: Destroyed,
    before: impl FnOnce() -> K + Send + 'static,
    after: impl FnOnce(K) -> R + Send + 'static,
) -> (R, bool) {
    let (answer, answered) = mpsc::channel();
    let counted = heap::counting();
    let exiting = thread::spawn(move || {
        heap::count(counted);
        // The first use of a thread-local with a destructor registers it.
        match order {
            Destroyed::AfterKovans => {
                LATE.with(|_| {});
                drop(kovan::pin());
                PROBE.with(|_| {});
            }
            Destroyed::BeforeKovans => {
                PROBE.with(|_| {});
                drop(kovan::pin());
                LATE.with(|_| {});
            }
        }
        let kept = before();
        LATE.with_borrow_mut(|late| {
            late.0 = Some(Box::new(move || {
                // Destroyed first of the two when it was registered last.
                let reached = PROBED.get() == (order == Destroyed::AfterKovans);
                // Caught here: a panic that leaves a destructor aborts the process.
                let result = catch_unwind(AssertUnwindSafe(|| after(kept)));
                // The receiver waits for this thread, so it is there.
                let _ = answer.send((result, reached));
            }));
        });
    });
    if let Err(panic) = exiting.join() {
        resume_unwind(panic);
    }
    match answered.try_recv() {
        Ok((Ok(answer), reached)) => (answer, reached),
        Ok((Err(panic), _)) => resume_unwind(panic),
        Err(error) => panic!("the destructor over the thread's exit answered nothing: {error}"),
    }
}
