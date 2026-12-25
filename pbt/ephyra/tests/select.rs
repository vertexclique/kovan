//! `select!` against a plain queue per channel.
//!
//! What is checked, and where kovan-channel says so:
//!
//! - `select!` with a `default` arm takes the head of a channel that has one and runs
//!   `default` only when none has.

use ephyra::prelude::*;
use kovan_channel::{bounded, select, unbounded};
use kovan_pbt_ephyra::{Ledger, Tracked, serial};
use std::collections::VecDeque;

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
