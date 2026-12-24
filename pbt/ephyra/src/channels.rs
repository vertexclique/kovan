//! The unbounded and bounded channels as one, generic over the message.

use crate::DEADLINE;
use crate::wakers::block_on;
use ephyra::prelude::*;
use kovan_channel::signal::Notifier;
use kovan_channel::{RecvDeadline, bounded, select, unbounded};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// A sender of either flavor.
pub enum Tx<T: 'static> {
    /// Of an unbounded channel.
    Unbounded(unbounded::Sender<T>),
    /// Of a bounded one.
    Bounded(bounded::Sender<T>),
}

/// A receiver of either flavor.
pub enum Rx<T: 'static> {
    /// Of an unbounded channel.
    Unbounded(unbounded::Receiver<T>),
    /// Of a bounded one.
    Bounded(bounded::Receiver<T>),
}

/// Runs `body` on whichever flavor `end` is.
macro_rules! either {
    ($end:ident, $on:expr, |$inner:ident| $body:expr) => {
        match $on {
            $end::Unbounded($inner) => $body,
            $end::Bounded($inner) => $body,
        }
    };
}

// Written out: a derive would ask the message to be `Clone`.
impl<T: 'static> Clone for Tx<T> {
    fn clone(&self) -> Self {
        match self {
            Tx::Unbounded(tx) => Tx::Unbounded(tx.clone()),
            Tx::Bounded(tx) => Tx::Bounded(tx.clone()),
        }
    }
}

impl<T: 'static> Clone for Rx<T> {
    fn clone(&self) -> Self {
        match self {
            Rx::Unbounded(rx) => Rx::Unbounded(rx.clone()),
            Rx::Bounded(rx) => Rx::Bounded(rx.clone()),
        }
    }
}

/// A channel of the capacity asked, unbounded for `None`.
pub fn channel<T: 'static>(capacity: Option<usize>) -> (Tx<T>, Rx<T>) {
    match capacity {
        None => {
            let (tx, rx) = unbounded();
            (Tx::Unbounded(tx), Rx::Unbounded(rx))
        }
        Some(capacity) => {
            let (tx, rx) = bounded(capacity);
            (Tx::Bounded(tx), Rx::Bounded(rx))
        }
    }
}

/// The way a message is sent.
#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum SendBy {
    /// `send`.
    Send,
    /// `send_async` under [`block_on`]. An unbounded sender has none: a plain send.
    Async,
}

/// A time in microseconds, at most 200.
#[derive(Debug, Clone, Copy, Arbitrary)]
pub struct Micros(#[ephyra(gen = gens::int(0u16..=200))] pub u16);

/// The way a message is received.
#[derive(Debug, Clone, Copy, Arbitrary)]
pub enum ReceiveBy {
    /// `recv`.
    Recv,
    /// `try_recv`, yielding between tries.
    TryRecv,
    /// `recv_deadline` this far ahead, again after each timeout.
    Within(Micros),
    /// `recv_async` under [`block_on`].
    Async,
    /// A `select!` with one arm and a `disconnected` arm.
    Select,
}

impl<T: 'static> Tx<T> {
    /// The channel's `send`.
    pub fn send(&self, message: T) {
        either!(Tx, self, |tx| tx.send(message))
    }

    /// The channel's `is_disconnected`.
    pub fn is_disconnected(&self) -> bool {
        either!(Tx, self, |tx| tx.is_disconnected())
    }

    /// Whether the channel is full, for the flavor that can be.
    pub fn is_full(&self) -> Option<bool> {
        match self {
            Tx::Unbounded(_) => None,
            Tx::Bounded(tx) => Some(tx.is_full()),
        }
    }

    /// Sends in the way asked. Fails when an async send is not done by [`DEADLINE`].
    pub fn send_by(&self, how: SendBy, message: T) {
        match (how, self) {
            (SendBy::Async, Tx::Bounded(tx)) => {
                block_on(tx.send_async(message), Instant::now() + DEADLINE)
                    .expect("an async send did not finish in time");
            }
            _ => self.send(message),
        }
    }
}

impl<T: 'static> Rx<T> {
    /// The channel's `try_recv`.
    pub fn try_recv(&self) -> Option<T> {
        either!(Rx, self, |rx| rx.try_recv())
    }

    /// The channel's `recv`.
    pub fn recv(&self) -> Option<T> {
        either!(Rx, self, |rx| rx.recv())
    }

    /// The channel's `recv_deadline`.
    pub fn recv_deadline(&self, deadline: Instant) -> RecvDeadline<T> {
        either!(Rx, self, |rx| rx.recv_deadline(deadline))
    }

    /// The channel's `is_empty`.
    pub fn is_empty(&self) -> bool {
        either!(Rx, self, |rx| rx.is_empty())
    }

    /// The channel's `is_disconnected`.
    pub fn is_disconnected(&self) -> bool {
        either!(Rx, self, |rx| rx.is_disconnected())
    }

    /// The channel's `register_signal`, for `select!`.
    pub fn register_signal(&self, signal: Arc<dyn Notifier>) {
        either!(Rx, self, |rx| rx.register_signal(signal))
    }

    /// The channel's `unregister_signal`, for `select!`.
    pub fn unregister_signal(&self, signal: &dyn Notifier) {
        either!(Rx, self, |rx| rx.unregister_signal(signal))
    }

    /// The channel's `wake_one_waiter`, for `select!`.
    pub fn wake_one_waiter(&self) {
        either!(Rx, self, |rx| rx.wake_one_waiter())
    }

    /// The channel's `next_due`, for `select!`.
    pub fn next_due(&self) -> Option<std::time::Instant> {
        either!(Rx, self, |rx| rx.next_due())
    }

    /// Waits for the next message in the way asked. `None` once every sender is gone. A try,
    /// a timed or an async receive fails after [`DEADLINE`]; `recv` and `select!` wait in the
    /// channel, where the limit of a case ends them.
    pub fn next(&self, how: ReceiveBy) -> Option<T> {
        let deadline = Instant::now() + DEADLINE;
        let late = || {
            assert!(
                Instant::now() < deadline,
                "no message and no disconnection in {DEADLINE:?} ({how:?})"
            );
        };
        match how {
            ReceiveBy::Recv => self.recv(),
            ReceiveBy::TryRecv => loop {
                if let Some(message) = self.try_recv() {
                    return Some(message);
                }
                if self.is_disconnected() {
                    // A message may have come between the try and the disconnection.
                    return self.try_recv();
                }
                late();
                thread::yield_now();
            },
            ReceiveBy::Within(Micros(micros)) => loop {
                let until = Instant::now() + Duration::from_micros(micros.into());
                match self.recv_deadline(until) {
                    RecvDeadline::Msg(message) => return Some(message),
                    RecvDeadline::Disconnected => return None,
                    RecvDeadline::Timeout => late(),
                }
            },
            ReceiveBy::Async => either!(Rx, self, |rx| block_on(rx.recv_async(), deadline))
                .expect("an async receive did not finish in time"),
            ReceiveBy::Select => select! {
                message = self => Some(message);
                disconnected => None,
            },
        }
    }
}
