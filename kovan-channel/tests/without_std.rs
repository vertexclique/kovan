//! What a build without `std` does of its own: `Instant`, the waits that poll
//! through `kovan::yield_now`, and `clock!`. Every test runs with `std` too;
//! the checks that a wait reached the yield are for the build without it.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;
// Not gated: with `std` its `clock!` line must build too, and define nothing.
#[path = "support/clock.rs"]
mod clock;

use kovan_channel::{Instant, RecvDeadline, after, bounded, select, unbounded};
use std::thread;
use std::time::Duration;

/// Runs `wait` on this thread until one run of it had to wait, and checks,
/// without `std`, that the wait reached the yield. `wait` answers whether what
/// it waited for came only after it started, which a loaded machine can miss.
fn waited(mut wait: impl FnMut() -> bool) {
    for _ in 0..100 {
        #[cfg(all(feature = "no-std", not(feature = "std")))]
        let before = local::yields();
        if wait() {
            #[cfg(all(feature = "no-std", not(feature = "std")))]
            assert!(local::yields() > before, "a wait did not yield");
            return;
        }
    }
    panic!("every run found what it waited for before it waited");
}

/// Sends `value` from another thread, a while from now.
fn later(send: impl FnOnce() + Send + 'static) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        send();
    })
}

#[test]
#[cfg_attr(miri, ignore)] // clocks
fn instants_are_ordered_and_add_up() {
    let first = Instant::now();
    let second = Instant::now();
    assert!(second >= first);
    let step = Duration::from_secs(5);
    let late = first + step;
    assert!(late > first);
    assert_eq!(late - first, step);
    assert_eq!(late - step, first);
    assert_eq!(late.duration_since(first), step);
    assert_eq!(late.checked_duration_since(first), Some(step));
    assert_eq!(late.saturating_duration_since(first), step);
    assert_eq!(first.checked_add(step), Some(late));
    assert_eq!(late.checked_sub(step), Some(first));
    assert_eq!(first - late, Duration::ZERO);
    assert_eq!(first.checked_duration_since(late), None);
    assert_eq!(first.checked_add(Duration::MAX), None);
    let mut moved = first;
    moved += step;
    assert_eq!(moved, late);
    moved -= step;
    assert_eq!(moved, first);
    assert!(first.elapsed() < Duration::from_secs(60));
}

/// Without `std` no instant is before the clock's fixed point, and none is
/// past the range of a `Duration`.
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[test]
fn an_instant_stays_within_its_clocks_range() {
    let now = Instant::now();
    let fixed = now - Duration::MAX;
    assert_eq!(fixed, now - Duration::MAX / 2);
    assert!(fixed <= now);
    assert_eq!(now.checked_sub(Duration::MAX), None);
    let end = now + Duration::MAX;
    assert_eq!(end, end + Duration::from_secs(1));
    assert_eq!(end - fixed, Duration::MAX);
}

#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_blocking_receive_gets_a_message_sent_later() {
    waited(|| {
        let (s, r) = unbounded::<u32>();
        let sender = later(move || s.send(1));
        let early = r.try_recv();
        let got = early.or_else(|| r.recv());
        sender.join().unwrap();
        assert_eq!(got, Some(1));
        early.is_none()
    });
    waited(|| {
        let (s, r) = bounded::<u32>(1);
        let sender = later(move || s.send(2));
        let early = r.try_recv();
        let got = early.or_else(|| r.recv());
        sender.join().unwrap();
        assert_eq!(got, Some(2));
        early.is_none()
    });
}

#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_blocking_send_waits_for_room() {
    waited(|| {
        let (s, r) = bounded::<u32>(1);
        s.send(1);
        let taker = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            (r.recv(), r.recv())
        });
        s.send(2);
        assert_eq!(taker.join().unwrap(), (Some(1), Some(2)));
        true
    });
}

#[test]
#[cfg_attr(miri, ignore)] // clocks
fn a_receive_deadline_passes() {
    waited(|| {
        let (_s, r) = unbounded::<u32>();
        let deadline = Instant::now() + Duration::from_millis(100);
        let early = Instant::now() < deadline;
        assert_eq!(r.recv_deadline(deadline), RecvDeadline::Timeout);
        assert!(Instant::now() >= deadline);
        early
    });
    let (_s, r) = bounded::<u32>(1);
    let past = Instant::now() - Duration::from_secs(1);
    assert_eq!(r.recv_deadline(past), RecvDeadline::Timeout);
}

#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_select_waits_for_a_message_sent_later() {
    waited(|| {
        let (s, r) = unbounded::<u32>();
        let (_quiet, never_sent) = unbounded::<u32>();
        let sender = later(move || s.send(3));
        let early = r.try_recv();
        let got = early.unwrap_or_else(|| {
            select! {
                v = r => v,
                v = never_sent => v,
            }
        });
        sender.join().unwrap();
        assert_eq!(got, 3);
        early.is_none()
    });
}

/// A `select!` over a clock waits for a message of another channel too, not
/// only for the clock's due time.
#[test]
#[cfg_attr(miri, ignore)] // threads and clocks
fn a_select_over_a_clock_takes_a_message_before_it_is_due() {
    waited(|| {
        let (s, r) = unbounded::<u32>();
        let timeout = after(Duration::from_secs(60));
        let sender = later(move || s.send(4));
        let early = r.try_recv();
        let got = early.unwrap_or_else(|| {
            select! {
                v = r => v,
                _ = timeout => 0,
            }
        });
        sender.join().unwrap();
        assert_eq!(got, 4);
        early.is_none()
    });
}

#[test]
#[cfg_attr(miri, ignore)] // clocks
fn a_blocking_receive_on_a_clock_waits_until_due() {
    waited(|| {
        let start = Instant::now();
        let r = after(Duration::from_millis(100));
        let early = !r.is_disconnected();
        let at = r.recv().expect("an after delivered nothing");
        assert!(at >= start + Duration::from_millis(100));
        assert!(Instant::now() >= at);
        early
    });
}

/// A waiting `select!` brings `Arc`, `Ordering`, `fence` and `Signal` into its
/// arms, as in every release: an arm may name them without an import of its
/// own. This module imports none of them.
mod arm_names {
    use kovan_channel::{select, unbounded};

    #[test]
    fn a_select_arm_names_what_the_macro_brings_without_importing_it() {
        let (sender, receiver) = unbounded::<u32>();
        sender.send(7);
        let got = select! {
            value = receiver => {
                let shared = Arc::new(value);
                fence(Ordering::SeqCst);
                let _signal = Signal::new();
                *shared
            }
        };
        assert_eq!(got, 7);
    }
}
