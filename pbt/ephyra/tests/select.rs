//! `select!` against a plain queue per channel.
//!
//! What is checked, and where kovan-channel says so:
//!
//! - `select!` with a `default` arm takes the head of a channel that has one and runs
//!   `default` only when none has.
//! - A `select!` that waits makes each arm's channel once, so a timeout written as an arm
//!   (`_ = after(limit) => ..`) ends it at its time (the docs of `select!`).

use ephyra::prelude::*;
use kovan_channel::{Instant, after, bounded, select, unbounded};
use kovan_pbt_ephyra::{Ledger, Tracked, serial};
use std::cell::Cell;
use std::collections::VecDeque;
use std::time::Duration;

type Value = (u64, u64);

fn value(tracked: &Tracked) -> Value {
    (tracked.id(), tracked.tag())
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

/// What ends a `select!` over three channels.
#[derive(Debug, Clone, Copy, PartialEq, Arbitrary)]
enum End {
    /// A message that is there when it starts, on the channel of this index.
    Message(#[ephyra(gen = gens::int(0usize..=2))] usize),
    /// No message: a timeout of so many microseconds, an arm made in place.
    Timeout(#[ephyra(gen = gens::int(0u64..=500))] u64),
    /// No message and no sender: the `disconnected` arm.
    Gone,
}

/// What ran: the arm of a channel, the timeout arm, the `disconnected` arm.
#[derive(Debug, PartialEq)]
enum Ran {
    Arm(usize, u64),
    Timeout,
    Gone,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 500)]
fn a_select_makes_each_arm_channel_once(
    end: End,
    #[ephyra(gen = gens::int(1u64..=1_000))] tag: u64,
) {
    let _serial = serial();
    let (tx0, rx0) = unbounded::<u64>();
    let (tx1, rx1) = bounded::<u64>(1);
    let (tx2, rx2) = unbounded::<u64>();
    let made = [Cell::new(0u32), Cell::new(0), Cell::new(0), Cell::new(0)];
    let count = |arm: usize| made[arm].set(made[arm].get() + 1);
    match end {
        End::Message(0) => tx0.send(tag),
        End::Message(1) => tx1.send(tag),
        End::Message(_) => tx2.send(tag),
        End::Timeout(_) => {}
        End::Gone => {}
    }

    let start = Instant::now();
    let ran = match end {
        End::Gone => {
            drop((tx0, tx1, tx2));
            select! {
                v = { count(0); &rx0 } => Ran::Arm(0, v),
                v = { count(1); &rx1 } => Ran::Arm(1, v),
                v = { count(2); &rx2 } => Ran::Arm(2, v);
                disconnected => Ran::Gone,
            }
        }
        End::Message(_) => select! {
            v = { count(0); &rx0 } => Ran::Arm(0, v),
            v = { count(1); &rx1 } => Ran::Arm(1, v),
            v = { count(2); &rx2 } => Ran::Arm(2, v),
        },
        End::Timeout(micros) => {
            let limit = Duration::from_micros(micros);
            let ran = select! {
                v = { count(0); &rx0 } => Ran::Arm(0, v),
                v = { count(1); &rx1 } => Ran::Arm(1, v),
                v = { count(2); &rx2 } => Ran::Arm(2, v),
                at = { count(3); after(limit) } => {
                    assert!(at >= start + limit, "the timeout arm ran before its time");
                    Ran::Timeout
                },
            };
            assert_eq!(
                made[3].get(),
                1,
                "the timeout arm's expression ran {} times",
                made[3].get()
            );
            ran
        }
    };

    let expected = match end {
        End::Message(arm) => Ran::Arm(arm, tag),
        End::Timeout(_) => Ran::Timeout,
        End::Gone => Ran::Gone,
    };
    assert_eq!(ran, expected);
    for (arm, made) in made[..3].iter().enumerate() {
        assert_eq!(
            made.get(),
            1,
            "the expression of arm {arm} ran {} times",
            made.get()
        );
    }
}
