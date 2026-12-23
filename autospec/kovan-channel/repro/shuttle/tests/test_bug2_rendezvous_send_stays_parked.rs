//! CH-2: a send on `bounded(0)` stays parked after its value was taken.
//!
//! Two senders send one value each and one receiver takes both. Every value is taken, so
//! every send must return. A handle of each kind lives until the end, so no disconnect wakes
//! a send that was left behind: shuttle reports it as a deadlock.

use kovan_channel::bounded;
use shuttle::{future, thread};

const RUNS: usize = 200_000;

fn two_blocking_sends_one_receiver() {
    let (tx, rx) = bounded::<u32>(0);
    let senders: Vec<_> = [1, 2]
        .map(|v| {
            let tx = tx.clone();
            thread::spawn(move || tx.send(v))
        })
        .into();
    let mut got = [rx.recv(), rx.recv()];
    got.sort_unstable();
    assert_eq!(got, [Some(1), Some(2)]);
    senders.into_iter().for_each(|s| s.join().unwrap());
    drop((tx, rx));
}

fn two_async_sends_one_receiver() {
    let (tx, rx) = bounded::<u32>(0);
    let senders: Vec<_> = [1, 2]
        .map(|v| {
            let tx = tx.clone();
            thread::spawn(move || future::block_on(tx.send_async(v)))
        })
        .into();
    let mut got = [rx.recv(), rx.recv()];
    got.sort_unstable();
    assert_eq!(got, [Some(1), Some(2)]);
    senders.into_iter().for_each(|s| s.join().unwrap());
    drop((tx, rx));
}

/// Control: one sender of two values. Its sends are never both under way.
fn one_sender_one_receiver() {
    let (tx, rx) = bounded::<u32>(0);
    let sender = {
        let tx = tx.clone();
        thread::spawn(move || (1..3).for_each(|v| tx.send(v)))
    };
    assert_eq!([rx.recv(), rx.recv()], [Some(1), Some(2)]);
    sender.join().unwrap();
    drop((tx, rx));
}

#[test]
fn every_rendezvous_send_returns_once_its_value_is_taken() {
    shuttle::check_pct(two_blocking_sends_one_receiver, RUNS, 5);
}

#[test]
fn every_async_rendezvous_send_completes_once_its_value_is_taken() {
    shuttle::check_pct(two_async_sends_one_receiver, RUNS, 5);
}

#[test]
fn control_the_sends_of_one_sender_return() {
    shuttle::check_pct(one_sender_one_receiver, RUNS, 5);
}
