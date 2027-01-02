//! CH-8: a bounded channel keeps what is queued when its last receiver goes until the last
//! sender goes too. The unbounded flavor drops it at once. A request that carries the sender
//! of its answer then never hangs up on the client that waits for the answer.

mod common;

use common::within;
use kovan_channel::{bounded, unbounded};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(5);

struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_bounded_channel_drops_what_is_queued_with_its_last_receiver() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = bounded(4);
    (0..3).for_each(|_| tx.send(Counted(drops.clone())));
    drop(rx);
    assert!(tx.is_disconnected());
    assert_eq!(
        drops.load(Ordering::SeqCst),
        3,
        "values no receiver can take are kept while a sender lives"
    );
}

/// The client holds a sender of the requests, as it does to send the next one.
#[test]
fn a_client_whose_server_is_gone_is_not_left_waiting() {
    let answered = within(LIMIT, || {
        let (requests, server) = bounded::<kovan_channel::unbounded::Sender<u32>>(4);
        let (answer_to, answer) = unbounded::<u32>();
        requests.send(answer_to);
        drop(server);
        let got = answer.recv();
        drop(requests);
        got
    });
    assert_eq!(
        answered,
        Some(None),
        "the server is gone and the client still waits for its answer after {LIMIT:?}"
    );
}

/// Control: the same two over the unbounded flavor.
#[test]
fn control_an_unbounded_channel_drops_what_is_queued_with_its_last_receiver() {
    let drops = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = unbounded();
    (0..3).for_each(|_| tx.send(Counted(drops.clone())));
    drop(rx);
    assert_eq!(drops.load(Ordering::SeqCst), 3);

    let answered = within(LIMIT, || {
        let (requests, server) = unbounded::<kovan_channel::unbounded::Sender<u32>>();
        let (answer_to, answer) = unbounded::<u32>();
        requests.send(answer_to);
        drop(server);
        let got = answer.recv();
        drop(requests);
        got
    });
    assert_eq!(answered, Some(None));
}
