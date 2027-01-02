//! Every thread ID in use: a channel is made and dropped without one, and an
//! operation that needs one panics and changes nothing (see
//! `tests/support/no_id.rs` in kovan).

#![cfg(not(miri))]

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/clock.rs"]
mod clock;
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/no_id.rs"]
mod no_id;

use futures::FutureExt;
use futures::executor::block_on;
use kovan_channel::signal::Signal;
use kovan_channel::{Instant, after, bounded, never, tick, unbounded};
use no_id::thread_exit::{self, Val};
use no_id::{
    Holder, assert_no_id_left, assert_said_no_id, hand_out_every_id, in_a_process_of_its_own,
    is_child, with_no_id,
};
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

/// Calls `op` on a thread with no ID: it panics, and every value it was given
/// is dropped.
fn needs_an_id<R: Send + 'static>(what: &str, op: impl FnOnce() -> R + Send + 'static) {
    let base = thread_exit::live();
    assert_said_no_id(with_no_id(op), what);
    assert_eq!(
        thread_exit::live(),
        base,
        "{what} leaked the value it was given"
    );
}

/// Calls each method of `$h.1` that reads the queue or a wait list.
macro_rules! receiver_needs_an_id {
    ($h:ident) => {{
        let h = $h.clone();
        needs_an_id("try_recv", move || {
            let _ = h.1.try_recv();
        });
        let h = $h.clone();
        needs_an_id("recv", move || {
            let _ = h.1.recv();
        });
        let h = $h.clone();
        needs_an_id("recv_deadline", move || {
            h.1.recv_deadline(Instant::now() + Duration::from_secs(60));
        });
        let h = $h.clone();
        needs_an_id("recv_async", move || {
            let _ = block_on(h.1.recv_async());
        });
        let h = $h.clone();
        needs_an_id("is_empty", move || h.1.is_empty());
    }};
}

/// `register_signal` with no ID keeps nothing; with an entry registered,
/// `unregister_signal` and `wake_one_waiter` with no ID leave it there, and
/// `wake` (a send or a receive) still reaches it.
macro_rules! waiters_need_an_id {
    ($holder:expr, $h:ident, $side:tt, $wake:expr) => {{
        let signal = Arc::new(Signal::new());
        let (h, s) = ($h.clone(), signal.clone());
        needs_an_id("register_signal", move || h.$side.register_signal(s));
        assert_eq!(
            Arc::strong_count(&signal),
            1,
            "a register_signal that found no thread ID kept its signal"
        );
        let (h, s) = ($h.clone(), signal.clone());
        $holder.run(move || h.$side.register_signal(s));
        let (h, s) = ($h.clone(), signal.clone());
        needs_an_id("unregister_signal", move || h.$side.unregister_signal(&*s));
        let h = $h.clone();
        needs_an_id("wake_one_waiter", move || h.$side.wake_one_waiter());
        assert!(!signal.is_notified());
        let h = $h.clone();
        $holder.run(move || $wake(&*h));
        assert!(signal.is_notified(), "the registered waiter was lost");
    }};
}

#[test]
#[ignore = "run by the test below, in a process of its own"]
fn case_operations_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    let holder = &holders[0];
    let base = thread_exit::live();

    // Unbounded.
    let h = Arc::new(unbounded::<Val>());
    let c = h.clone();
    needs_an_id("send", move || c.0.send(Val::new()));
    let c = h.clone();
    let first = holder.run(move || {
        assert!(c.1.try_recv().is_none(), "a send that panicked sent");
        let value = Val::new();
        let first = value.id;
        c.0.send(value);
        first
    });
    receiver_needs_an_id!(h);
    let c = h.clone();
    holder.run(move || {
        assert_eq!(c.1.try_recv().map(|v| v.id), Some(first));
        assert!(c.1.is_empty());
    });
    waiters_need_an_id!(holder, h, 1, |h: &(
        kovan_channel::unbounded::Sender<Val>,
        kovan_channel::unbounded::Receiver<Val>
    )| h.0.send(Val::new()));
    let c = h.clone();
    holder.run(move || assert!(c.1.try_recv().is_some()));

    // Bounded, with room: no slot stays reserved.
    let h = Arc::new(bounded::<Val>(1));
    let c = h.clone();
    needs_an_id("a bounded send", move || c.0.send(Val::new()));
    assert!(!h.0.is_full(), "a send that panicked kept its slot");
    let c = h.clone();
    needs_an_id("a bounded send_async", move || {
        block_on(c.0.send_async(Val::new()))
    });
    assert!(!h.0.is_full(), "a send_async that panicked kept its slot");
    let c = h.clone();
    holder.run(move || {
        assert!(c.0.send_async(Val::new()).now_or_never().is_some());
    });
    // Full: the send registers to wait, and a receive still wakes a sender.
    let c = h.clone();
    needs_an_id("a send to a full channel", move || c.0.send(Val::new()));
    let c = h.clone();
    needs_an_id("a send_async to a full channel", move || {
        block_on(c.0.send_async(Val::new()))
    });
    waiters_need_an_id!(holder, h, 0, |h: &(
        kovan_channel::bounded::Sender<Val>,
        kovan_channel::bounded::Receiver<Val>
    )| assert!(h.1.try_recv().is_some()));
    let c = h.clone();
    holder.run(move || c.0.send(Val::new()));
    receiver_needs_an_id!(h);
    let c = h.clone();
    holder.run(move || {
        assert!(c.1.try_recv().is_some());
        assert!(c.1.try_recv().is_none());
    });
    waiters_need_an_id!(holder, h, 1, |h: &(
        kovan_channel::bounded::Sender<Val>,
        kovan_channel::bounded::Receiver<Val>
    )| h.0.send(Val::new()));
    let c = h.clone();
    holder.run(move || assert!(c.1.try_recv().is_some()));

    // A rendezvous: no slot and no ticket is taken, so the next send's value
    // goes in and its send ends once the value is taken.
    let h = Arc::new(bounded::<Val>(0));
    let c = h.clone();
    needs_an_id("a rendezvous send", move || c.0.send(Val::new()));
    let c = h.clone();
    needs_an_id("a rendezvous send_async", move || {
        block_on(c.0.send_async(Val::new()))
    });
    let c = h.clone();
    holder.run(move || {
        let mut send = Box::pin(c.0.send_async(Val::new()));
        assert!((&mut send).now_or_never().is_none());
        assert!(c.1.try_recv().is_some(), "the slot was still reserved");
        assert!((&mut send).now_or_never().is_some(), "a ticket was lost");
    });

    // A clock channel: a receive that reads its empty queue first needs an
    // ID and leaves the message; a task's receive reads the clock alone.
    let due = Arc::new(after(Duration::ZERO));
    let c = due.clone();
    needs_an_id("try_recv of a clock", move || {
        let _ = c.try_recv();
    });
    let c = due.clone();
    needs_an_id("recv of a clock", move || {
        let _ = c.recv();
    });
    let c = due.clone();
    with_no_id(move || {
        assert!(!c.is_empty(), "the message was taken");
        assert!(block_on(c.recv_async()).is_some());
    })
    .expect("a task's receive from a clock needed a thread ID");

    // The last receiver's drop while a sender lives drops what is queued,
    // which needs an ID: without one it panics once, the channel is
    // disconnected all the same, and the values go with the last sender.
    let (tx, rx) = unbounded::<Val>();
    let tx = holder.run(move || {
        tx.send(Val::new());
        tx
    });
    assert_said_no_id(
        with_no_id(move || drop(rx)),
        "the drop of an unbounded channel's last receiver",
    );
    assert!(tx.is_disconnected());
    drop(tx);
    let (tx, rx) = bounded::<Val>(2);
    let tx = holder.run(move || {
        tx.send(Val::new());
        tx
    });
    assert_said_no_id(
        with_no_id(move || drop(rx)),
        "the drop of a bounded channel's last receiver",
    );
    assert!(tx.is_disconnected());
    drop(tx);

    drop(h);
    assert_eq!(thread_exit::live(), base);
    assert_eq!(thread_exit::take_double_drops(), 0);
    holders.into_iter().for_each(Holder::end);
}

/// No thread ID left: an operation that needs one panics before it takes a
/// slot, a ticket, a place in a wait list or memory, the value it was given
/// is dropped, and the channel goes on working.
#[test]
fn an_operation_with_no_thread_id_changes_nothing() {
    in_a_process_of_its_own("case_operations_with_no_id_left");
}
