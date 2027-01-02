//! The unbounded and bounded channels against a plain queue.
//!
//! What is checked, and where kovan-channel says so:
//!
//! - Messages come out in the order they went in, each once, through any handle of either
//!   end.
//! - `Sender::is_disconnected`: "`true` if every receiver has been dropped: a send then drops
//!   its value and returns at once." `Receiver::is_disconnected`: "`true` if all senders have
//!   been dropped."
//! - `recv`: "`None` when the channel is empty **and** all senders have been dropped."
//!   `recv_deadline` tells the two apart (`RecvDeadline`): `Timeout` while a sender lives,
//!   `Disconnected` once none does, and a message that is there is received whatever the
//!   deadline.
//! - A bounded channel holds its capacity and no more (`is_full`); `is_empty` says whether a
//!   receive would find nothing.
//! - `select!` with a `default` arm takes the head of a channel that has one and runs
//!   `default` only when none has.
//! - Every message sent is dropped exactly once, received or not.
//! - On several threads, through a bounded channel of any capacity (`bounded(0)`, the
//!   rendezvous channel, too) or an unbounded one, every message sent is received exactly
//!   once and each receiver gets a sender's messages in the order they were sent.

use ephyra::prelude::*;
use kovan_channel::{RecvDeadline, bounded, select, unbounded};
use kovan_pbt_ephyra::{Ledger, Tracked, serial, together};
use std::collections::VecDeque;
use std::time::Instant;

type Value = (u64, u64);

fn value(tracked: &Tracked) -> Value {
    (tracked.id(), tracked.tag())
}

/// A sender of either flavor.
#[derive(Clone)]
enum Tx {
    Unbounded(unbounded::Sender<Tracked>),
    Bounded(bounded::Sender<Tracked>),
}

/// A receiver of either flavor.
#[derive(Clone)]
enum Rx {
    Unbounded(unbounded::Receiver<Tracked>),
    Bounded(bounded::Receiver<Tracked>),
}

/// A channel of the capacity asked, unbounded for `None`.
fn channel(capacity: Option<usize>) -> (Tx, Rx) {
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

impl Tx {
    fn send(&self, message: Tracked) {
        match self {
            Tx::Unbounded(tx) => tx.send(message),
            Tx::Bounded(tx) => tx.send(message),
        }
    }

    fn is_disconnected(&self) -> bool {
        match self {
            Tx::Unbounded(tx) => tx.is_disconnected(),
            Tx::Bounded(tx) => tx.is_disconnected(),
        }
    }

    /// Whether the channel is full, for the flavor that can be.
    fn is_full(&self) -> Option<bool> {
        match self {
            Tx::Unbounded(_) => None,
            Tx::Bounded(tx) => Some(tx.is_full()),
        }
    }
}

impl Rx {
    fn try_recv(&self) -> Option<Tracked> {
        match self {
            Rx::Unbounded(rx) => rx.try_recv(),
            Rx::Bounded(rx) => rx.try_recv(),
        }
    }

    fn recv(&self) -> Option<Tracked> {
        match self {
            Rx::Unbounded(rx) => rx.recv(),
            Rx::Bounded(rx) => rx.recv(),
        }
    }

    fn recv_deadline(&self, deadline: Instant) -> RecvDeadline<Tracked> {
        match self {
            Rx::Unbounded(rx) => rx.recv_deadline(deadline),
            Rx::Bounded(rx) => rx.recv_deadline(deadline),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Rx::Unbounded(rx) => rx.is_empty(),
            Rx::Bounded(rx) => rx.is_empty(),
        }
    }

    fn is_disconnected(&self) -> bool {
        match self {
            Rx::Unbounded(rx) => rx.is_disconnected(),
            Rx::Bounded(rx) => rx.is_disconnected(),
        }
    }
}

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Pick(#[ephyra(gen = gens::int(0usize..=7))] usize);

#[derive(Debug, Clone, Arbitrary)]
enum Move {
    Send(Pick),
    TryRecv(Pick),
    /// A blocking receive, made only when it cannot wait: a message is there, or no sender is.
    Recv(Pick),
    /// A receive whose deadline is already past.
    RecvByNow(Pick),
    CloneSender(Pick),
    /// Drops a sender. The last one goes only one time in four (the second number is
    /// zero): most cases keep both ends for most of their moves.
    DropSender(Pick, #[ephyra(gen = gens::int(0u8..=3))] u8),
    CloneReceiver(Pick),
    /// Drops a receiver, the last one as rarely as the last sender.
    DropReceiver(Pick, #[ephyra(gen = gens::int(0u8..=3))] u8),
}

/// The capacity of a channel: none for an unbounded one. A bounded channel of capacity zero
/// hands over only between two threads, so the single-threaded property leaves it out.
fn capacities(least: usize) -> impl Gen<Value = Option<usize>> {
    gens::option(gens::int(least..=4))
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn a_channel_is_a_fifo_that_tells_when_an_end_is_gone(
    #[ephyra(gen = capacities(1))] capacity: Option<usize>,
    #[ephyra(gen = gens::vec(any::<Move>()).len(0..=64))] moves: Vec<Move>,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let (tx, rx) = channel(capacity);
    let mut senders = vec![tx];
    let mut receivers = vec![rx];
    let mut queue: VecDeque<Value> = VecDeque::new();
    let mut tags = 0u64;

    for (at, step) in moves.iter().enumerate() {
        match *step {
            Move::Send(Pick(pick)) => {
                if !senders.is_empty() {
                    let sender = &senders[pick % senders.len()];
                    let full = capacity.is_some_and(|capacity| queue.len() >= capacity);
                    if receivers.is_empty() {
                        tags += 1;
                        let message = ledger.make(tags);
                        let id = message.id();
                        sender.send(message);
                        assert!(
                            !ledger.is_alive(id),
                            "step {at}: a message sent with every receiver gone was kept"
                        );
                    } else if !full {
                        tags += 1;
                        let message = ledger.make(tags);
                        queue.push_back(value(&message));
                        sender.send(message);
                    }
                    // A send into a full channel with a receiver alive would wait: not made.
                }
            }
            Move::TryRecv(Pick(pick)) => {
                if !receivers.is_empty() {
                    let got = receivers[pick % receivers.len()].try_recv();
                    assert_eq!(
                        got.as_ref().map(value),
                        queue.pop_front(),
                        "step {at}: try_recv"
                    );
                }
            }
            Move::Recv(Pick(pick)) => {
                if !receivers.is_empty() && (!queue.is_empty() || senders.is_empty()) {
                    let got = receivers[pick % receivers.len()].recv();
                    assert_eq!(
                        got.as_ref().map(value),
                        queue.pop_front(),
                        "step {at}: recv"
                    );
                }
            }
            Move::RecvByNow(Pick(pick)) => {
                if !receivers.is_empty() {
                    let got = receivers[pick % receivers.len()].recv_deadline(Instant::now());
                    let expected = match queue.pop_front() {
                        Some(message) => Ok(message),
                        None => Err(senders.is_empty()),
                    };
                    let got = match &got {
                        RecvDeadline::Msg(message) => Ok(value(message)),
                        RecvDeadline::Disconnected => Err(true),
                        RecvDeadline::Timeout => Err(false),
                    };
                    assert_eq!(
                        got, expected,
                        "step {at}: recv_deadline (Err(true) is Disconnected, Err(false) Timeout)"
                    );
                }
            }
            Move::CloneSender(Pick(pick)) => {
                if !senders.is_empty() {
                    senders.push(senders[pick % senders.len()].clone());
                }
            }
            Move::DropSender(Pick(pick), last) => {
                if senders.len() > 1 || (senders.len() == 1 && last == 0) {
                    drop(senders.remove(pick % senders.len()));
                }
            }
            Move::CloneReceiver(Pick(pick)) => {
                if !receivers.is_empty() {
                    receivers.push(receivers[pick % receivers.len()].clone());
                }
            }
            Move::DropReceiver(Pick(pick), last) => {
                if receivers.len() > 1 || (receivers.len() == 1 && last == 0) {
                    drop(receivers.remove(pick % receivers.len()));
                }
            }
        }

        for receiver in &receivers {
            assert_eq!(
                receiver.is_empty(),
                queue.is_empty(),
                "step {at}: is_empty after {step:?}"
            );
            assert_eq!(
                receiver.is_disconnected(),
                senders.is_empty(),
                "step {at}: a receiver's is_disconnected after {step:?}"
            );
        }
        for sender in &senders {
            assert_eq!(
                sender.is_disconnected(),
                receivers.is_empty(),
                "step {at}: a sender's is_disconnected after {step:?}"
            );
            if let (Some(full), Some(capacity), false) =
                (sender.is_full(), capacity, receivers.is_empty())
            {
                assert_eq!(
                    full,
                    queue.len() >= capacity,
                    "step {at}: is_full after {step:?}"
                );
            }
        }
    }

    drop(senders);
    drop(receivers);
    ledger.settle(0, "after both ends dropped");
}

#[derive(Debug, Clone, Arbitrary)]
enum Offer {
    SendFirst,
    SendSecond,
    Select,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn a_select_with_a_default_takes_the_head_of_a_channel_that_has_one(
    #[ephyra(gen = gens::vec(any::<Offer>()).len(0..=48))] offers: Vec<Offer>,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let (first_tx, first) = unbounded::<Tracked>();
    let (second_tx, second) = bounded::<Tracked>(4);
    let mut first_queue: VecDeque<Value> = VecDeque::new();
    let mut second_queue: VecDeque<Value> = VecDeque::new();
    let mut tags = 0u64;

    for (at, offer) in offers.iter().enumerate() {
        tags += 1;
        match offer {
            Offer::SendFirst => {
                let message = ledger.make(tags);
                first_queue.push_back(value(&message));
                first_tx.send(message);
            }
            Offer::SendSecond => {
                if second_queue.len() < 4 {
                    let message = ledger.make(tags);
                    second_queue.push_back(value(&message));
                    second_tx.send(message);
                }
            }
            Offer::Select => {
                let nothing_ready = first_queue.is_empty() && second_queue.is_empty();
                let taken = select! {
                    message = first => Some((value(&message), first_queue.pop_front())),
                    message = second => Some((value(&message), second_queue.pop_front()));
                    default => None,
                };
                match taken {
                    Some((got, head)) => assert_eq!(
                        Some(got),
                        head,
                        "step {at}: select took a message that is not its channel's head"
                    ),
                    None => assert!(
                        nothing_ready,
                        "step {at}: select ran default with a message ready"
                    ),
                }
            }
        }
    }

    drop((first_tx, first, second_tx, second));
    ledger.settle(0, "after both channels dropped");
}

#[derive(Debug, Clone, Arbitrary)]
struct Traffic {
    #[ephyra(gen = capacities(0))]
    capacity: Option<usize>,
    #[ephyra(gen = gens::int(1usize..=3))]
    senders: usize,
    #[ephyra(gen = gens::int(1usize..=3))]
    receivers: usize,
    #[ephyra(gen = gens::int(0u64..=200))]
    each: u64,
}

/// One thread's end of the channel.
enum End {
    Sends(u64, Tx),
    Receives(Rx),
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn every_message_sent_is_received_once_in_its_senders_order(traffic: Traffic) {
    let _serial = serial();
    let ledger = Ledger::new();
    let (tx, rx) = channel(traffic.capacity);
    // Every handle goes to a thread: a sender's thread ends with its handle, and the
    // receivers stop at the disconnection that the last of them brings.
    let ends: Vec<End> = (0..traffic.senders as u64)
        .map(|sender| End::Sends(sender, tx.clone()))
        .chain((0..traffic.receivers).map(|_| End::Receives(rx.clone())))
        .collect();
    drop((tx, rx));

    let received = together(ends, |_, end| match end {
        End::Sends(sender, tx) => {
            for number in 0..traffic.each {
                tx.send(ledger.make((sender << 32) | number));
            }
            Vec::new()
        }
        End::Receives(rx) => {
            let mut got = Vec::new();
            while let Some(message) = rx.recv() {
                got.push(message.tag());
            }
            got
        }
    });

    for (thread, got) in received.iter().enumerate() {
        let mut next = vec![0u64; traffic.senders];
        for tag in got {
            let (sender, number) = ((tag >> 32) as usize, tag & 0xffff_ffff);
            assert!(
                number >= next[sender],
                "thread {thread} received message {number} of sender {sender} after message {}",
                next[sender]
            );
            next[sender] = number + 1;
        }
    }
    let mut all: Vec<u64> = received.into_iter().flatten().collect();
    all.sort_unstable();
    let sent: Vec<u64> = (0..traffic.senders as u64)
        .flat_map(|sender| (0..traffic.each).map(move |number| (sender << 32) | number))
        .collect();
    assert_eq!(all, sent, "the messages received are not the messages sent");
    ledger.settle(0, "after every thread ended");
}
