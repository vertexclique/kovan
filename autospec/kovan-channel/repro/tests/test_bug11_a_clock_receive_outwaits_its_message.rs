//! CH-11: a receive of an `after` channel waits for good when another receiver takes the
//! message as it comes due.
//!
//! The receive finds the channel neither ready nor ended, and then asks when its message is
//! due. Taken in between, the message is due "never", as one of a duration past what the
//! clock can hold is: `recv` parks with no time to wake at, `recv_async` answers `Pending`
//! with no timer set, and `select!` waits for a wakeup no one sends.

mod common;

use common::{DEADLINE, block_on};
use kovan_channel::bounded::Receiver;
use kovan_channel::{after, select};
use std::hint::spin_loop;
use std::pin::pin;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

type Clock = Receiver<Instant>;

const ROUNDS: u64 = 1_000_000;
/// When the message of a round's channel is due.
const DUE: Duration = Duration::from_micros(40);
/// How long a receive may go on after the message was taken: it should take microseconds.
const LIMIT: Duration = Duration::from_secs(5);

/// In each round, `receive` is called up to 13 microseconds before the message is due, and
/// this thread takes the message as soon as it is.
fn race(receive: fn(&Clock) -> Option<Instant>) {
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
    for round in 0..ROUNDS {
        let clock = after(DUE);
        let early = Duration::from_nanos(round % 128 * 100);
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
    }
}

fn recv(clock: &Clock) -> Option<Instant> {
    clock.recv()
}

fn recv_async(clock: &Clock) -> Option<Instant> {
    block_on(pin!(clock.recv_async()), Instant::now() + DEADLINE).flatten()
}

fn select(clock: &Clock) -> Option<Instant> {
    select! {
        at = clock => Some(at);
        disconnected => None,
    }
}

#[test]
fn a_recv_returns_once_another_receiver_took_the_message() {
    race(recv);
}

#[test]
fn a_recv_async_completes_once_another_receiver_took_the_message() {
    race(recv_async);
}

#[test]
fn a_select_ends_once_another_receiver_took_the_message() {
    race(select);
}

/// Control: with no other receiver each gets the message, and then finds the end.
#[test]
fn control_a_receive_alone_gets_the_message_and_then_the_end() {
    for receive in [recv, recv_async, select] {
        for _ in 0..1_000 {
            let clock = after(DUE);
            assert!(receive(&clock).is_some());
            assert_eq!(receive(&clock), None);
        }
    }
}
