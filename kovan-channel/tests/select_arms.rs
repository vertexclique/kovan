//! The arms of a `select!` that waits: each arm's channel is made once, and the shapes of an
//! arm that 0.2.6 compiled go on compiling and mean what they meant.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/clock.rs"]
mod clock;
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_channel::{Instant, after, select, unbounded};
use std::cell::{Cell, RefCell};
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::Duration;

const LIMIT: Duration = Duration::from_millis(20);
const PATIENCE: Duration = Duration::from_secs(10);

/// What `run` answers on a thread of its own, or `None` once `PATIENCE` is over.
fn within<T: Send + 'static>(run: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (done, answer) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(run());
    });
    answer.recv_timeout(PATIENCE).ok()
}

/// A timeout written as an arm ends the `select!` at its time. Each use of the arm's
/// expression made a new `after`, which was never due.
#[test]
#[cfg_attr(miri, ignore)] // threads and clocks
fn a_timeout_made_in_place_fires() {
    let fired = within(|| {
        let (_quiet, rx) = unbounded::<u32>();
        let start = Instant::now();
        let at = select! {
            _v = rx => None,
            at = after(LIMIT) => Some(at),
        };
        at.map(|at| (at >= start + LIMIT, Instant::now() >= at))
    });
    assert_eq!(
        fired,
        Some(Some((true, true))),
        "a timeout arm of {LIMIT:?} had not run after {PATIENCE:?}, or ran early"
    );
}

/// An arm's expression runs once a `select!`, whatever the `select!` goes through: here the
/// tries, the check for a disconnect and the second try behind it.
#[test]
fn an_arm_makes_its_channel_once() {
    let (tx, rx) = unbounded::<u32>();
    drop(tx);
    let made = Cell::new(0);
    let gone = select! {
        _v = { made.set(made.get() + 1); &rx } => false;
        disconnected => true,
    };
    assert!(gone);
    assert_eq!(made.get(), 1, "evaluations of the arm's expression");
}

/// The same over a wait: the timeout arm ends it after the `select!` registered, waited and
/// tried again.
#[test]
#[cfg_attr(miri, ignore)] // threads and clocks
fn an_arm_makes_its_channel_once_over_a_wait() {
    let made = within(|| {
        let (_quiet, rx) = unbounded::<u32>();
        let made = Cell::new(0);
        let timed_out = select! {
            _v = { made.set(made.get() + 1); &rx } => false,
            _at = after(LIMIT) => true,
        };
        (timed_out, made.get())
    });
    assert_eq!(
        made,
        Some((true, 1)),
        "whether the timeout arm ran, and the evaluations of the other arm's expression"
    );
}

/// Every arm's channel is made, in the order written, before the first is tried: also the
/// channel of an arm behind the one that runs.
#[test]
fn the_arms_make_their_channels_in_order_before_the_first_try() {
    let (first_tx, first) = unbounded::<u32>();
    let (_second_tx, second) = unbounded::<u32>();
    first_tx.send(1);
    let order = RefCell::new(Vec::new());
    let got = select! {
        v = { order.borrow_mut().push("first"); &first } => { order.borrow_mut().push("body"); v },
        v = { order.borrow_mut().push("second"); &second } => v,
    };
    assert_eq!(got, 1);
    assert_eq!(*order.borrow(), ["first", "second", "body"]);
}

struct Worker {
    rx: kovan_channel::unbounded::Receiver<u32>,
    seen: Vec<u32>,
}

impl Worker {
    fn on(&mut self, v: u32) {
        self.seen.push(v);
    }

    fn step(&mut self) {
        select! { v = self.rx => self.on(v) }
    }

    /// `continue` runs the `select!` again, as in 0.2.6: the message 0 is skipped.
    fn step_past_zero(&mut self) {
        select! {
            v = self.rx => {
                if v == 0 {
                    continue;
                }
                self.on(v);
            }
        }
    }
}

#[test]
fn a_body_uses_the_owner_of_its_channel_mutably() {
    let (tx, rx) = unbounded::<u32>();
    let mut worker = Worker {
        rx,
        seen: Vec::new(),
    };
    for v in [1, 0, 0, 2] {
        tx.send(v);
    }
    worker.step();
    worker.step_past_zero();
    assert_eq!(worker.seen, [1, 2]);
}

#[test]
fn a_body_moves_its_receiver() {
    let (tx, rx) = unbounded::<u32>();
    tx.send(1);
    let got = select! { v = rx => { drop(rx); v } };
    assert_eq!(got, 1);
}

/// What an arm's channel may be written as: a place, a reference, a box, a lock's guard, a
/// call.
#[test]
fn an_arm_takes_its_channel_from_any_expression() {
    fn same<T>(
        rx: &kovan_channel::unbounded::Receiver<T>,
    ) -> &kovan_channel::unbounded::Receiver<T> {
        rx
    }
    let (tx, rx) = unbounded::<u32>();
    for v in 1..=5 {
        tx.send(v);
    }
    assert_eq!(select! { v = rx => v }, 1);
    assert_eq!(select! { v = &rx => v }, 2);
    assert_eq!(select! { v = same(&rx) => v }, 3);
    let boxed = Box::new(rx);
    assert_eq!(select! { v = *boxed => v }, 4);
    let shared = Mutex::new(boxed);
    assert_eq!(select! { v = shared.lock().unwrap() => v }, 5);
}

#[test]
fn arms_of_three_types_and_a_disconnected_arm() {
    let (numbers_tx, numbers) = unbounded::<u32>();
    let (_names_tx, names) = unbounded::<String>();
    numbers_tx.send(5);
    let got = select! {
        v = numbers => v.to_string(),
        v = names => v,
        _at = after(Duration::from_secs(3600)) => String::from("late"),
    };
    assert_eq!(got, "5");
    drop(numbers_tx);
    let gone = select! {
        _v = numbers => false;
        disconnected => true,
    };
    assert!(gone);
}

/// A `select!` with no arm at all has nothing to wait for, and says so.
#[test]
#[should_panic(expected = "every channel is disconnected and empty")]
fn a_select_with_no_arm_panics() {
    select! {}
}

/// The rule the expansion of 0.2.6 went through by name: kept, for a program that wrote it out.
#[test]
fn the_waiting_rule_of_0_2_6_expands() {
    let (tx, rx) = unbounded::<u32>();
    tx.send(9);
    let got = select!(@wait v = rx => v ; { unreachable!() });
    assert_eq!(got, 9);
}
