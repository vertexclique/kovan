//! CH-9: a thread that kovan has no ID for panics in `pin`, and the channel changes its
//! state before it pins. A bounded `send` that panicked keeps its slot for good, so a channel
//! with nothing in it is full; and the end of a channel whose last sender (or receiver) such a
//! thread drops wakes no one.
//!
//! The panic itself is kovan's ("exceeded maximum thread count"): these tests are about what
//! the other threads of the program find afterwards.

mod common;

use common::{Count, MAX_IDS, keep_ids, poll};
use kovan_channel::{bounded, unbounded};
use std::pin::pin;
use std::sync::Mutex;
use std::thread;

/// Runs `body` on a thread that holds the one thread ID left: every other is handed out for
/// the rest of the process.
fn with_the_last_id(body: impl FnOnce() + Send + 'static) {
    static HANDED_OUT: Mutex<bool> = Mutex::new(false);
    let mut handed_out = HANDED_OUT.lock().unwrap_or_else(|e| e.into_inner());
    if !std::mem::replace(&mut *handed_out, true) {
        keep_ids(MAX_IDS - 1);
    }
    let done = thread::spawn(|| {
        drop(kovan::pin());
        body();
    })
    .join();
    if let Err(panic) = done {
        std::panic::resume_unwind(panic);
    }
}

/// Runs `call` on a thread that gets no ID: it has to panic, or the case was not reached.
fn with_no_id(call: impl FnOnce() + Send + 'static) {
    assert!(
        thread::spawn(call).join().is_err(),
        "the call did not panic: the thread got an ID"
    );
}

#[test]
fn a_send_that_panicked_leaves_the_channel_its_room() {
    with_the_last_id(|| {
        for capacity in [1, 0] {
            let (tx, rx) = bounded::<u32>(capacity);
            let other = tx.clone();
            with_no_id(move || other.send(1));
            assert_eq!(rx.try_recv(), None, "the send that panicked sent its value");
            assert!(
                !tx.is_full(),
                "bounded({capacity}): nothing is queued, no send is under way, and the channel \
                 is full: every later send waits for good"
            );
        }
    });
}

#[test]
fn the_end_of_a_channel_wakes_a_receiver_whoever_drops_the_last_sender() {
    with_the_last_id(|| {
        let (tx, rx) = unbounded::<u32>();
        let mut receive = pin!(rx.recv_async());
        let (count, waker) = Count::new();
        assert!(poll(receive.as_mut(), &waker).is_pending());
        with_no_id(move || drop(tx));
        assert!(
            count.wakes() > 0,
            "the channel is disconnected ({}) and the receiver that waits was not woken",
            rx.is_disconnected()
        );
    });
}

/// Control: a send on an unbounded channel, which has nothing to reserve, leaves it as it was.
#[test]
fn control_an_unbounded_channel_is_as_it_was_after_a_send_that_panicked() {
    with_the_last_id(|| {
        let (tx, rx) = unbounded::<u32>();
        let other = tx.clone();
        with_no_id(move || other.send(1));
        tx.send(2);
        assert_eq!((rx.try_recv(), rx.try_recv()), (Some(2), None));
    });
}

/// Control: the same sends and drops by the thread that has an ID.
#[test]
fn control_the_thread_that_has_an_id_sends_and_ends_the_channel() {
    with_the_last_id(|| {
        let (tx, rx) = bounded::<u32>(1);
        tx.send(1);
        assert_eq!(rx.try_recv(), Some(1));
        assert!(!tx.is_full());
        let mut receive = pin!(rx.recv_async());
        let (count, waker) = Count::new();
        assert!(poll(receive.as_mut(), &waker).is_pending());
        drop(tx);
        assert_eq!(count.wakes(), 1);
    });
}
