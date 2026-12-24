//! CH-2: a send on `bounded(0)` stays parked after its value was taken.
//!
//! Each sender sends one value and one receiver takes them all. Every value is taken, so
//! every send must return. A handle of each kind lives until the end, so no disconnect wakes
//! a send that was left behind: shuttle reports it as a deadlock. The seed is fixed: with
//! `--test-threads 1` every run takes the same schedules (side by side the tests share kovan's
//! state, and each run takes others).

use kovan_channel::bounded;
use shuttle::scheduler::PctScheduler;
use shuttle::{Runner, future, thread};

const RUNS: usize = 200_000;
const SEED: u64 = 1;

fn check(case: fn()) {
    Runner::new(
        PctScheduler::new_from_seed(SEED, 5, RUNS),
        Default::default(),
    )
    .run(case);
}

fn blocking_sends_one_receiver<const SENDERS: u32>() {
    let (tx, rx) = bounded::<u32>(0);
    let senders: Vec<_> = (0..SENDERS)
        .map(|v| {
            let tx = tx.clone();
            thread::spawn(move || tx.send(v))
        })
        .collect();
    let mut got: Vec<_> = (0..SENDERS).map_while(|_| rx.recv()).collect();
    got.sort_unstable();
    assert_eq!(got, (0..SENDERS).collect::<Vec<_>>());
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

/// The first sender sends two values, the second sends one: a send can start, and wait, between
/// a receive's count of the value before it and its wakeup.
fn a_sender_that_sends_twice() {
    let (tx, rx) = bounded::<u32>(0);
    let senders: Vec<_> = [vec![1, 2], vec![3]]
        .map(|values| {
            let tx = tx.clone();
            thread::spawn(move || values.into_iter().for_each(|v| tx.send(v)))
        })
        .into();
    let mut got: Vec<_> = (0..3).map_while(|_| rx.recv()).collect();
    got.sort_unstable();
    assert_eq!(got, [1, 2, 3]);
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
    check(blocking_sends_one_receiver::<2>);
}

/// This one and the next fail too with the two counters of `try_recv` in the other order.
#[test]
fn every_rendezvous_send_of_three_returns_once_its_value_is_taken() {
    check(blocking_sends_one_receiver::<3>);
}

#[test]
fn every_rendezvous_send_returns_beside_a_sender_that_sends_twice() {
    check(a_sender_that_sends_twice);
}

#[test]
fn every_async_rendezvous_send_completes_once_its_value_is_taken() {
    check(two_async_sends_one_receiver);
}

#[test]
fn control_the_sends_of_one_sender_return() {
    check(one_sender_one_receiver);
}
