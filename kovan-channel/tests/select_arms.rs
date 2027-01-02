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

/// A waiting `select!` over the receivers named, each made here, the one at `$ready` with a
/// message: the name of the arm that ran with what it received, and the name of the ready one.
macro_rules! select_over {
    ($ready:expr; $($rx:ident)*) => {{
        let names = [$(stringify!($rx)),*];
        let mut senders = Vec::new();
        $(
            let $rx = {
                let (tx, rx) = unbounded::<usize>();
                senders.push(tx);
                rx
            };
        )*
        senders[$ready].send($ready);
        let ran = select! { $(v = $rx => (stringify!($rx), v)),* };
        (ran, names[$ready])
    }};
}

#[test]
fn a_select_of_eight_arms_or_nine_runs_the_arm_of_the_ready_channel() {
    for ready in 0..8 {
        let (ran, name) = select_over!(ready; b0 b1 b2 b3 b4 b5 b6 b7);
        assert_eq!(ran, (name, ready));
    }
    for ready in 0..9 {
        let (ran, name) = select_over!(ready; c0 c1 c2 c3 c4 c5 c6 c7 c8);
        assert_eq!(ran, (name, ready));
    }
}

#[test]
fn a_select_of_more_arms_than_the_recursion_limit_runs_the_arm_of_the_ready_channel() {
    // 130 arms, each with a channel of its own; each in turn is the ready one.
    for ready in 0..130 {
        #[rustfmt::skip]
        let (ran, name) = select_over!(ready;
            a000 a001 a002 a003 a004 a005 a006 a007 a008 a009 a010 a011 a012 a013 a014 a015 a016
            a017 a018 a019 a020 a021 a022 a023 a024 a025 a026 a027 a028 a029 a030 a031 a032 a033
            a034 a035 a036 a037 a038 a039 a040 a041 a042 a043 a044 a045 a046 a047 a048 a049 a050
            a051 a052 a053 a054 a055 a056 a057 a058 a059 a060 a061 a062 a063 a064 a065 a066 a067
            a068 a069 a070 a071 a072 a073 a074 a075 a076 a077 a078 a079 a080 a081 a082 a083 a084
            a085 a086 a087 a088 a089 a090 a091 a092 a093 a094 a095 a096 a097 a098 a099 a100 a101
            a102 a103 a104 a105 a106 a107 a108 a109 a110 a111 a112 a113 a114 a115 a116 a117 a118
            a119 a120 a121 a122 a123 a124 a125 a126 a127 a128 a129
        );
        assert_eq!(ran, (name, ready));
    }
}
