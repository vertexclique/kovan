//! Every value sent into either channel leaves it exactly once: received
//! once, or dropped once with the channel, with a send that finds every
//! receiver gone, or with a send future dropped while it waited for room;
//! never leaked, never dropped twice, never received twice. Values are
//! counted by id outside their memory (see kovan's
//! `tests/support/thread_exit.rs`).

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/clock.rs"]
mod clock;
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/thread_exit.rs"]
mod thread_exit;

use futures::FutureExt;
use futures::executor::block_on;
use kovan_channel::signal::Notifier;
use kovan_channel::{bounded, never, unbounded};
use std::collections::BTreeSet;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};
use std::thread;
use thread_exit::{Val, alive, balanced, eventually, live, lock, take_double_drops};

fn start() -> usize {
    take_double_drops();
    live()
}

#[test]
fn an_unbounded_channel_drops_each_value_once() {
    let _l = lock();
    let base = start();
    let (tx, rx) = unbounded();
    for _ in 0..300 {
        tx.send(Val::new());
    }
    for _ in 0..100 {
        assert!(rx.try_recv().is_some_and(|v| alive(v.id)));
    }
    drop(tx);
    // Disconnected: what is left is still received, then nothing.
    for _ in 0..100 {
        assert!(rx.recv().is_some_and(|v| alive(v.id)));
    }
    assert!(block_on(rx.recv_async()).is_some());
    // The rest go with the channel.
    drop(rx);
    let (tx, rx) = unbounded::<Val>();
    drop(rx);
    tx.send(Val::new());
    drop(tx);
    balanced(base, "unbounded channel");
}

#[test]
fn a_bounded_channel_drops_each_value_once() {
    let _l = lock();
    let base = start();
    let (tx, rx) = bounded(4);
    for _ in 0..4 {
        tx.send(Val::new());
    }
    // Full: a send future waits for room, and its value drops with it.
    assert!(tx.send_async(Val::new()).now_or_never().is_none());
    assert!(rx.try_recv().is_some_and(|v| alive(v.id)));
    assert!(tx.send_async(Val::new()).now_or_never().is_some());
    drop(rx);
    // Every receiver gone: a send drops its value and returns.
    tx.send(Val::new());
    block_on(tx.send_async(Val::new()));
    drop(tx);
    balanced(base, "bounded channel");
}

/// Many senders and receivers on each kind: every value comes out once, by
/// id, and the rest go with the channel.
#[test]
#[cfg_attr(miri, ignore)] // threads
fn racing_sends_and_receives_hand_each_value_out_once() {
    let _l = lock();
    let base = start();
    let seen = Arc::new(Mutex::new(BTreeSet::new()));
    let (utx, urx) = unbounded::<Val>();
    let (btx, brx) = bounded::<Val>(16);
    let handles: Vec<_> = (0..8)
        .map(|t| {
            let (utx, urx, btx, brx, seen) = (
                utx.clone(),
                urx.clone(),
                btx.clone(),
                brx.clone(),
                Arc::clone(&seen),
            );
            thread::spawn(move || {
                for i in 0..3_000 {
                    if (t + i) % 2 == 0 {
                        utx.send(Val::new());
                        if !btx.is_full() {
                            btx.send_async(Val::new()).now_or_never();
                        }
                    } else {
                        for v in [urx.try_recv(), brx.try_recv()].into_iter().flatten() {
                            assert!(alive(v.id), "a received value was already dropped");
                            assert!(seen.lock().unwrap().insert(v.id), "a value received twice");
                        }
                    }
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    drop((utx, urx, btx, brx));
    balanced(base, "racing channels");
}

/// Values left in a channel drop with it, at once and on the dropping
/// thread, while another thread that pinned after they were sent holds its
/// guard: they are not handed to kovan, which would free them once that
/// guard goes, on that thread (a value that is not `Send` must never be
/// dropped there).
#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_channel_drops_the_values_left_in_it_at_once_on_its_thread() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    static DROPS: AtomicUsize = AtomicUsize::new(0);
    static ELSEWHERE: AtomicUsize = AtomicUsize::new(0);
    struct Here(thread::ThreadId);
    impl Drop for Here {
        fn drop(&mut self) {
            if thread::current().id() != self.0 {
                ELSEWHERE.fetch_add(1, Ordering::SeqCst);
            }
            DROPS.fetch_add(1, Ordering::SeqCst);
        }
    }
    let _l = lock();
    let me = thread::current().id();
    let (tx, rx) = unbounded();
    for _ in 0..100 {
        tx.send(Here(me));
    }
    let (pinned_tx, pinned_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    // A protected load publishes the holder's reservation at the epoch it
    // reads, which covers the values sent before it: their batches would be
    // placed in its slot, and freed when it lets go, on its thread.
    let cell = std::sync::Arc::new(kovan::Atom::new(0u8));
    let holder = thread::spawn(move || {
        let guard = kovan::pin();
        let _ = *cell.load();
        pinned_tx.send(()).unwrap();
        let _ = go_rx.recv();
        drop(guard);
    });
    pinned_rx.recv().unwrap();
    drop((tx, rx));
    let dropped = DROPS.load(Ordering::SeqCst);
    go_tx.send(()).unwrap();
    holder.join().unwrap();
    assert_eq!(dropped, 100, "values left in a channel outlived its drop");
    assert_eq!(
        ELSEWHERE.load(Ordering::SeqCst),
        0,
        "a value dropped on another thread"
    );
}

/// Once every receiver is gone, a send drops its value at once and what was
/// queued is dropped with the last receiver: nothing piles up for no one
/// while a sender lives on. Every value sent then was kept until the last
/// sender went.
#[test]
fn sends_once_every_receiver_is_gone_keep_nothing() {
    let _l = lock();
    let base = start();
    let (tx, rx) = unbounded();
    for _ in 0..10 {
        tx.send(Val::new());
    }
    let rx2 = rx.clone();
    drop(rx);
    assert!(!tx.is_disconnected(), "a receiver is left");
    drop(rx2);
    assert!(tx.is_disconnected());
    for _ in 0..100 {
        tx.send(Val::new());
    }
    balanced(base, "sends once every receiver is gone");
    drop(tx);
}

/// The last receiver of a bounded channel drops what is queued, as the
/// unbounded flavor does: before, the values stayed until the last sender
/// went, and what they owned with them.
#[test]
fn a_bounded_channel_drops_what_is_queued_with_its_last_receiver() {
    let _l = lock();
    let base = start();
    let (tx, rx) = bounded(4);
    for _ in 0..3 {
        tx.send(Val::new());
    }
    let rx2 = rx.clone();
    drop(rx);
    assert!(!tx.is_disconnected(), "a receiver is left");
    assert_eq!(live(), base + 3, "a receiver is left, with the values");
    drop(rx2);
    assert!(tx.is_disconnected());
    balanced(base, "a bounded channel whose last receiver is gone");
    tx.send(Val::new());
    balanced(base, "a send once every receiver is gone");
    drop(tx);
}

/// The same on a rendezvous: the value of a send that waits for it to be
/// taken goes with the last receiver, and the send ends.
#[test]
fn a_rendezvous_drops_a_parked_value_with_its_last_receiver() {
    let _l = lock();
    let base = start();
    let (tx, rx) = bounded(0);
    let mut send = Box::pin(tx.send_async(Val::new()));
    assert!((&mut send).now_or_never().is_none());
    assert_eq!(live(), base + 1);
    drop(rx);
    balanced(base, "a rendezvous whose last receiver is gone");
    assert!(
        (&mut send).now_or_never().is_some(),
        "the send whose receiver is gone did not end"
    );
    drop(send);
    drop(tx);
}

/// A request that carries the sender of its answer: when the server goes
/// the request goes with it, and the client's receive ends.
#[test]
fn a_client_whose_server_is_gone_is_not_left_waiting() {
    let (requests, server) = bounded::<kovan_channel::unbounded::Sender<u32>>(4);
    let (answer_to, answer) = unbounded::<u32>();
    requests.send(answer_to);
    drop(server);
    assert!(
        answer.is_disconnected(),
        "the request outlived the server, and the sender of its answer with it"
    );
    assert_eq!(answer.recv(), None);
    drop(requests);
}

/// A value, or a waiter's notifier, whose destructor panics when `armed`.
struct Bomb {
    _val: Val,
    armed: bool,
}

impl Drop for Bomb {
    fn drop(&mut self) {
        if self.armed {
            panic!("this destructor panics");
        }
    }
}

impl Notifier for Bomb {
    fn notify(&self) {}
}

fn bomb(armed: bool) -> Bomb {
    Bomb {
        _val: Val::new(),
        armed,
    }
}

/// Where the value that panics sits among `IN` of them: first, middle, last.
const IN: usize = 10;
const PANICS_AT: [usize; 3] = [0, IN / 2, IN - 1];

/// Runs `drop_it`, which drops a container of values one of which panics: the
/// panic reaches the caller, and every value is dropped, once.
fn drops_the_rest(base: usize, what: &str, drop_it: impl FnOnce()) {
    assert!(
        catch_unwind(AssertUnwindSafe(drop_it)).is_err(),
        "{what}: the panic was lost"
    );
    balanced(base, what);
}

#[test]
fn a_channel_whose_value_panics_on_drop_drops_the_rest() {
    let _l = lock();
    for at in PANICS_AT {
        let base = start();
        let (tx, rx) = unbounded();
        (0..IN).for_each(|i| tx.send(bomb(i == at)));
        drop(tx);
        drops_the_rest(base, "unbounded, dropped with its values", || drop(rx));

        // A sender lives on: the last receiver drops what is queued.
        let (tx, rx) = unbounded();
        (0..IN).for_each(|i| tx.send(bomb(i == at)));
        drops_the_rest(base, "unbounded, its receiver dropped", || drop(rx));
        drop(tx);

        let (tx, rx) = bounded(IN);
        (0..IN).for_each(|i| assert!(tx.send_async(bomb(i == at)).now_or_never().is_some()));
        drop(tx);
        drops_the_rest(base, "bounded, dropped with its values", || drop(rx));

        // A sender lives on: the last receiver drops what is queued.
        let (tx, rx) = bounded(IN);
        (0..IN).for_each(|i| assert!(tx.send_async(bomb(i == at)).now_or_never().is_some()));
        drops_the_rest(base, "bounded, its receiver dropped", || drop(rx));
        drop(tx);
    }
}

/// A rendezvous holds the value of a send that waits; the last receiver's
/// drop drops it, the panic of its destructor reaches that drop's caller,
/// and the send returns.
#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_rendezvous_drops_a_parked_value_that_panics() {
    let _l = lock();
    let base = start();
    let (tx, rx) = bounded(0);
    thread::scope(|s| {
        s.spawn(|| tx.send(bomb(true)));
        assert!(eventually(|| !rx.is_empty()), "the value never went in");
        drops_the_rest(base, "rendezvous", || drop(rx));
    });
    drop(tx);
}

/// Waiters a caller registered and never withdrew go with the channel, past
/// the first chunk of its wait list.
#[test]
fn a_waiter_that_panics_on_drop_leaves_the_others_dropped() {
    let _l = lock();
    for at in PANICS_AT {
        let base = start();
        let rx = never::<u8>();
        (0..IN).for_each(|i| rx.register_signal(Arc::new(bomb(i == at))));
        drops_the_rest(base, "wait list", || drop(rx));
    }
}
