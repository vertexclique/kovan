//! CH-1: `bounded::Sender::send_async` waits although the channel has room.
//!
//! The channel holds as many values as all the senders send, so it is never full and no send
//! has anything to wait for. A sender that loses the compare-and-swap of the slot count twice
//! in one poll answers `Pending`; only a receive wakes it, and none comes before the sends
//! are done.

mod common;

use common::block_on;
use kovan_channel::bounded;
use std::pin::pin;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const SENDERS: usize = 8;
const EACH: usize = 2_000;
const ROUNDS: usize = 200;
/// How long a send with room may take.
const LIMIT: Duration = Duration::from_secs(5);

#[test]
fn an_async_send_does_not_wait_while_the_channel_has_room() {
    (0..ROUNDS).for_each(round);
}

fn round(round: usize) {
    let (tx, rx) = bounded::<usize>(SENDERS * EACH);
    let start = Arc::new(Barrier::new(SENDERS));
    let threads: Vec<_> = (0..SENDERS)
        .map(|s| {
            let (tx, start) = (tx.clone(), start.clone());
            thread::spawn(move || {
                start.wait();
                let deadline = Instant::now() + LIMIT;
                for i in 0..EACH {
                    if block_on(pin!(tx.send_async(s * EACH + i)), deadline).is_none() {
                        return Some((i, tx.is_full()));
                    }
                }
                None
            })
        })
        .collect();
    let stuck: Vec<_> = threads
        .into_iter()
        .filter_map(|t| t.join().unwrap())
        .collect();
    let mut queued = 0;
    while rx.try_recv().is_some() {
        queued += 1;
    }
    assert!(
        stuck.is_empty(),
        "round {round}: {} of {SENDERS} senders waited for room {LIMIT:?} with {queued} of {} \
         slots in use (channel full: {})",
        stuck.len(),
        SENDERS * EACH,
        stuck.iter().any(|&(_, full)| full),
    );
}
