//! CH-4: a task awaiting a channel of `after` or `tick` on a runtime's timer is woken only
//! through the waker of its first poll. `Future::poll` promises the wake to the waker of the
//! most recent one.

mod common;

use common::{Count, block_on, poll};
use kovan_channel::{after, set_timer, tick};
use std::pin::pin;
use std::sync::Once;
use std::task::Waker;
use std::thread;
use std::time::{Duration, Instant};

const DUE: Duration = Duration::from_millis(30);
const LIMIT: Duration = Duration::from_secs(5);

fn timer(at: Instant, waker: Waker) {
    thread::spawn(move || {
        thread::sleep(at.saturating_duration_since(Instant::now()));
        waker.wake();
    });
}

fn install() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| assert!(set_timer(timer)));
}

/// Polled once with another waker (a `now_or_never`, a task it was moved from), then awaited.
#[test]
fn a_clock_receive_polled_with_a_new_waker_wakes_it() {
    install();
    for (name, make) in [("after", after as fn(Duration) -> _), ("tick", tick)] {
        let clock = make(DUE);
        let mut receive = pin!(clock.recv_async());
        let (first, waker) = Count::new();
        assert!(poll(receive.as_mut(), &waker).is_pending());
        let got = block_on(receive, Instant::now() + LIMIT);
        assert!(
            got.is_some(),
            "{name}: due after {DUE:?}, the task that awaits it was not woken in {LIMIT:?}; the \
             waker of the first poll was woken {} time(s)",
            first.wakes()
        );
    }
}

/// Control: with one waker the task is woken once the message is due.
#[test]
fn control_a_clock_receive_polled_with_one_waker_wakes_it() {
    install();
    for make in [after as fn(Duration) -> _, tick] {
        let clock = make(DUE);
        assert!(block_on(pin!(clock.recv_async()), Instant::now() + LIMIT).is_some());
    }
}
