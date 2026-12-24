//! Every thread ID in use: a channel is made and dropped without one, and an
//! operation that needs one panics and changes nothing (see
//! `tests/support/no_id.rs` in kovan).

#![cfg(not(miri))]

#[cfg(not(feature = "std"))]
#[path = "support/clock.rs"]
mod clock;
#[cfg(not(feature = "std"))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/no_id.rs"]
mod no_id;

use kovan_channel::signal::Signal;
use kovan_channel::{after, bounded, never, tick, unbounded};
use no_id::thread_exit::{self, Val};
use no_id::with_no_id;
use no_id::{Holder, assert_no_id_left, hand_out_every_id, in_a_process_of_its_own, is_child};
use std::sync::Arc;
use std::time::Duration;

#[test]
#[ignore = "run by the test below, in a process of its own"]
fn case_channels_dropped_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    let base = thread_exit::live();

    // Unbounded, with values queued and nodes already received.
    let (tx, rx) = unbounded::<Val>();
    let (tx, rx) = holders[0].run(move || {
        for _ in 0..20 {
            tx.send(Val::new());
        }
        for _ in 0..5 {
            assert!(rx.try_recv().is_some());
        }
        (tx, rx)
    });
    // Bounded and a rendezvous, with values queued: the rendezvous value is
    // of a send future dropped while it waited for it to be taken.
    let (btx, brx) = bounded::<Val>(8);
    let (ztx, zrx) = bounded::<Val>(0);
    let (btx, brx, ztx, zrx) = holders[0].run(move || {
        for _ in 0..8 {
            btx.send(Val::new());
        }
        assert!(futures::FutureExt::now_or_never(ztx.send_async(Val::new())).is_none());
        (btx, brx, ztx, zrx)
    });
    // A wait list holding entries, past its first chunk.
    let nothing = never::<Val>();
    let signals: Vec<_> = (0..20).map(|_| Arc::new(Signal::new())).collect();
    let (nothing, signals) = holders[0].run(move || {
        for s in &signals {
            nothing.register_signal(s.clone());
        }
        (nothing, signals)
    });
    assert_no_id_left();

    with_no_id(move || {
        drop(tx);
        drop(rx);
        drop(btx);
        drop(brx);
        drop(ztx);
        drop(zrx);
        drop(nothing);
        drop(after(Duration::from_secs(60)));
        drop(tick(Duration::from_secs(60)));
    })
    .expect("a channel's drop panicked on a thread with no ID");
    assert!(
        signals.iter().all(|s| Arc::strong_count(s) == 1),
        "a wait list's drop left an entry"
    );
    assert_eq!(thread_exit::live(), base, "a channel's drop leaked a value");

    // Making a channel, cloning, asking and dropping its handles need no ID,
    // nor does a send once every receiver is gone.
    with_no_id(|| {
        let (tx, rx) = unbounded::<Val>();
        let tx2 = tx.clone();
        assert!(!tx.is_disconnected() && !rx.is_disconnected());
        assert!(rx.next_due().is_none());
        drop(tx);
        drop(tx2);
        drop(rx);
        let (btx, brx) = bounded::<Val>(2);
        assert!(!btx.is_full() && !btx.is_disconnected() && !brx.is_disconnected());
        drop(brx);
        btx.send(Val::new());
        drop(btx);
    })
    .expect("an operation that enters no section panicked on a thread with no ID");
    assert_eq!(thread_exit::live(), base);
    assert_eq!(thread_exit::take_double_drops(), 0);
    holders.into_iter().for_each(Holder::end);
}

/// No thread ID left: channels holding values and waiters are dropped, and
/// every value and waiter goes with them.
#[test]
fn a_channel_needs_no_thread_id_to_be_dropped() {
    in_a_process_of_its_own("case_channels_dropped_with_no_id_left");
}
