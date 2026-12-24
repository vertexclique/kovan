//! Channels of a zero-sized value: a signal with nothing to say, as `bounded::<()>(1)` used
//! for a reply that only says "done".

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/clock.rs"]
mod clock;
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_channel::flavors::{bounded, unbounded};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

/// How long a hand-over that correct code makes at once may take.
const DEADLINE: Duration = Duration::from_secs(60);

/// Runs `body` on a thread of its own and answers what it returned, or fails once
/// [`DEADLINE`] passed: a receive that never returns must fail the test, not hang it.
fn within_the_deadline<R: Send + 'static>(body: impl FnOnce() -> R + Send + 'static) -> R {
    let (done, answer) = mpsc::channel();
    thread::spawn(move || done.send(body()));
    answer
        .recv_timeout(DEADLINE)
        .expect("the channel did not hand its value over")
}

#[test]
fn a_bounded_channel_hands_over_a_zero_sized_value() {
    let got = within_the_deadline(|| {
        let (tx, rx) = bounded::channel::<()>(1);
        let sender = thread::spawn(move || tx.send(()));
        let got = rx.recv();
        sender.join().unwrap();
        got
    });
    assert_eq!(got, Some(()));
}

#[test]
fn a_bounded_channel_hands_over_a_zero_sized_value_sent_before_the_receive() {
    let got = within_the_deadline(|| {
        let (tx, rx) = bounded::channel::<()>(1);
        tx.send(());
        (rx.try_recv(), rx.try_recv())
    });
    assert_eq!(got, (Some(()), None));
}

#[test]
fn a_bounded_channel_of_zero_sized_values_keeps_its_count() {
    let got = within_the_deadline(|| {
        let (tx, rx) = bounded::channel::<()>(4);
        let sender = thread::spawn(move || (0..1000).for_each(|_| tx.send(())));
        let got = (0..1000).filter(|_| rx.recv().is_some()).count();
        sender.join().unwrap();
        (got, rx.recv())
    });
    assert_eq!(got, (1000, None));
}

#[test]
fn a_rendezvous_channel_hands_over_a_zero_sized_value() {
    let got = within_the_deadline(|| {
        let (tx, rx) = bounded::channel::<()>(0);
        let sender = thread::spawn(move || tx.send(()));
        let got = rx.recv();
        sender.join().unwrap();
        got
    });
    assert_eq!(got, Some(()));
}

#[test]
fn an_unbounded_channel_hands_over_zero_sized_values() {
    let got = within_the_deadline(|| {
        let (tx, rx) = unbounded::channel::<()>();
        let sender = thread::spawn(move || (0..1000).for_each(|_| tx.send(())));
        let got = (0..1000).filter(|_| rx.recv().is_some()).count();
        sender.join().unwrap();
        (got, rx.recv())
    });
    assert_eq!(got, (1000, None));
}
