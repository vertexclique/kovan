//! Receivers of one `after` channel: the one that does not get the message
//! finds the channel over (`recv` and `recv_async` answer `None`, `select!`
//! takes its `disconnected` arm) whenever the other takes it, also between
//! two looks of a receive that is about to wait.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use futures::executor::block_on;
use kovan_channel::bounded::Receiver;
use kovan_channel::{Instant, after, select};
use std::hint::spin_loop;
use std::pin::pin;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

type Clock = Receiver<Instant>;

/// How long a receive may go on once the message was taken: it takes
/// microseconds.
const LIMIT: Duration = Duration::from_secs(60);

fn recv(clock: &Clock) -> Option<Instant> {
    clock.recv()
}

fn recv_async(clock: &Clock) -> Option<Instant> {
    block_on(pin!(clock.recv_async()))
}

fn select(clock: &Clock) -> Option<Instant> {
    select! {
        at = clock => Some(at);
        disconnected => None,
    }
}

/// For `RACE`, round after round: `receive` is called up to 13 microseconds
/// before a channel's message is due, and this thread takes the message as
/// soon as it is.
fn race(receive: fn(&Clock) -> Option<Instant>) {
    const DUE: Duration = Duration::from_micros(40);
    const RACE: Duration = Duration::from_secs(3);
    let (give, given) = mpsc::channel::<(Clock, Duration, Instant)>();
    let (answer, answers) = mpsc::channel();
    thread::spawn(move || {
        for (clock, early, due) in given {
            while Instant::now() + early < due {
                spin_loop();
            }
            if answer.send(receive(&clock)).is_err() {
                return;
            }
        }
    });
    let end = Instant::now() + RACE;
    let mut round = 0u32;
    while Instant::now() < end {
        let clock = after(DUE);
        let early = Duration::from_nanos(u64::from(round % 128) * 100);
        give.send((clock.clone(), early, Instant::now() + DUE))
            .unwrap();
        loop {
            if clock.try_recv().is_some() {
                let other = answers.recv_timeout(LIMIT);
                assert!(
                    other.is_ok(),
                    "round {round}: another receiver took the message, and {LIMIT:?} later the \
                     receive still waits (channel disconnected: {})",
                    clock.is_disconnected()
                );
                assert_eq!(other.unwrap(), None, "the message was received twice");
                break;
            }
            if let Ok(got) = answers.try_recv() {
                assert!(got.is_some(), "round {round}: the message was lost");
                break;
            }
        }
        round += 1;
    }
}

#[test]
#[cfg_attr(miri, ignore)] // threads and clocks
fn a_recv_returns_once_another_receiver_took_the_message() {
    race(recv);
}

#[test]
#[cfg_attr(miri, ignore)] // threads and clocks
fn a_recv_async_completes_once_another_receiver_took_the_message() {
    race(recv_async);
}

#[test]
#[cfg_attr(miri, ignore)] // threads and clocks
fn a_select_ends_once_another_receiver_took_the_message() {
    race(select);
}

/// With no other receiver each gets the message, and then finds the end.
#[test]
#[cfg_attr(miri, ignore)] // clocks
fn a_receive_alone_gets_the_message_and_then_the_end() {
    for receive in [recv, recv_async, select] {
        for _ in 0..100 {
            let clock = after(Duration::from_micros(40));
            assert!(receive(&clock).is_some());
            assert_eq!(receive(&clock), None);
        }
    }
}

/// Without `std` the clock is the program's. This one runs a step of the test
/// in the middle of a reading, so "another receiver takes the message between
/// two looks of this one" is a case to enumerate, not a race to win.
#[cfg(all(feature = "no-std", not(feature = "std")))]
mod stepped {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::rc::Rc;
    use std::sync::OnceLock;

    /// The readings of the clock a thread makes before one runs the step,
    /// and the step.
    type Step = (usize, Box<dyn FnOnce()>);

    thread_local! {
        static STEP: RefCell<Option<Step>> = const { RefCell::new(None) };
    }

    fn clock() -> Duration {
        static FIRST: OnceLock<std::time::Instant> = OnceLock::new();
        let now = FIRST.get_or_init(std::time::Instant::now).elapsed();
        let step = STEP.with_borrow_mut(|step| match step {
            Some((0, _)) => step.take().map(|(_, run)| run),
            Some((left, _)) => {
                *left -= 1;
                None
            }
            None => None,
        });
        // After the reading: the caller goes on with a time that has passed.
        if let Some(run) = step {
            run();
        }
        now
    }

    kovan_channel::clock!(clock);

    /// One receive on a thread of its own, whose reading number `at` of the
    /// clock is followed by another receiver taking the message once it is
    /// due: what the receive answered, and what the other receiver got.
    fn taken_at(
        receive: fn(&Clock) -> Option<Instant>,
        at: usize,
    ) -> (Option<Instant>, Option<Instant>) {
        let (answer, answers) = mpsc::channel();
        thread::spawn(move || {
            let clock = after(Duration::from_millis(2));
            let other = clock.clone();
            let taken = Rc::new(Cell::new(None));
            let took = Rc::clone(&taken);
            STEP.set(Some((
                at,
                Box::new(move || {
                    while !other.is_disconnected() {
                        spin_loop();
                    }
                    took.set(other.try_recv());
                }),
            )));
            let got = receive(&clock);
            // A receive that made fewer readings never reached the step.
            STEP.set(None);
            let _ = answer.send((got, taken.get()));
        });
        answers.recv_timeout(LIMIT).unwrap_or_else(|_| {
            panic!(
                "another receiver took the message after reading {at} of the clock, and \
                 {LIMIT:?} later the receive still waits"
            )
        })
    }

    #[test]
    #[cfg_attr(miri, ignore)] // threads and clocks
    fn a_receive_finds_the_end_wherever_another_receiver_takes_the_message() {
        for (name, receive) in [
            ("recv", recv as fn(&Clock) -> Option<Instant>),
            ("recv_async", recv_async),
            ("select!", select),
        ] {
            for at in 0..12 {
                let (got, taken) = taken_at(receive, at);
                assert!(
                    got.is_some() != taken.is_some(),
                    "{name}, reading {at}: the receive answered {got:?} and the other receiver \
                     got {taken:?}"
                );
            }
        }
    }
}
