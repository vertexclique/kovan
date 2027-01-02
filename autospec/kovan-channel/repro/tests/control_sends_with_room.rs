//! Controls of CH-1: the same sends finish with the blocking `send`, which retries when it
//! loses the slot count, and with `send_async` from one thread, which loses it to no one.

mod common;

use common::{DEADLINE, block_on, within};
use kovan_channel::bounded;
use std::pin::pin;
use std::thread;
use std::time::Instant;

const SENDERS: usize = 8;
const EACH: usize = 2_000;

#[test]
fn blocking_sends_with_room_return() {
    let (tx, rx) = bounded::<usize>(SENDERS * EACH);
    let done = within(DEADLINE, move || {
        let threads: Vec<_> = (0..SENDERS)
            .map(|s| {
                let tx = tx.clone();
                thread::spawn(move || (0..EACH).for_each(|i| tx.send(s * EACH + i)))
            })
            .collect();
        threads.into_iter().for_each(|t| t.join().unwrap());
    });
    assert!(done.is_some(), "a blocking send with room did not return");
    assert_eq!(std::iter::from_fn(|| rx.try_recv()).count(), SENDERS * EACH);
}

#[test]
fn async_sends_of_one_thread_with_room_complete() {
    let (tx, rx) = bounded::<usize>(SENDERS * EACH);
    let deadline = Instant::now() + DEADLINE;
    for i in 0..SENDERS * EACH {
        assert!(
            block_on(pin!(tx.send_async(i)), deadline).is_some(),
            "an async send with room, alone, waited"
        );
    }
    assert_eq!(std::iter::from_fn(|| rx.try_recv()).count(), SENDERS * EACH);
}
