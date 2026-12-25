//! Scenarios that stop a thread right after a chosen operation (`stop`) while others go on.
//! They take a run through paths the scheduler seldom takes: the trigger paths of the
//! defects found (`../../../confirmed-bugs.md`), and the losing side of each race.

use crate::party::{Run, Then};
use kovan_channel::autospec::{open, opened, reached, stop, through};
use std::thread::sleep;
use std::time::Duration;

pub const ALL: &[(&str, fn(&mut Run))] = &[
    ("room", room),
    ("ack", ack),
    ("waker", waker),
    ("kept", kept),
    ("queue_race", queue_race),
    ("late_send", late_send),
    ("late_full", late_full),
    ("late_ack", late_ack),
    ("late_end", late_end),
    ("late_deadline", late_deadline),
    ("late_tasks", late_tasks),
    ("late_select", late_select),
    ("ended_select", ended_select),
    ("takeover", takeover),
    ("deliver", deliver),
    ("waking", waking),
    ("stolen", stolen),
    ("abandoned", abandoned),
    ("unregistered", unregistered),
    ("second_chunk", second_chunk),
];

/// Long enough for a thread let go at its gate to be asleep.
fn settle() {
    sleep(Duration::from_millis(1));
}

/// CH-1: a send_async loses its exchange of `len` twice in one poll while the channel has
/// room, and answers Pending.
fn room(run: &mut Run) {
    let (mut tx, mut rx) = run.bounded(3, (2, 1));
    let (t1, s1, r1) = (tx.remove(0), tx.remove(0), rx.remove(0));
    run.party("t1", move |p| {
        stop("first look", "LenLoad", 0);
        stop("second look", "LenLoad", 0);
        stop("lost twice", "LenTake", 0);
        p.send_async(&t1, &[]);
    });
    run.party("s1", move |p| {
        for gate in ["first look", "second look"] {
            reached(gate);
            p.send(&s1);
            open(gate);
        }
    });
    run.party("r1", move |p| {
        through("lost twice");
        settle();
        for _ in 0..3 {
            p.recv(&r1);
        }
    });
}

/// CH-2: two sends of a rendezvous wait to be taken, the later one registered first. The
/// receive of the earlier value wakes the later send, and the earlier one sleeps on.
fn ack(run: &mut Run) {
    let (mut tx, mut rx) = run.bounded(0, (2, 1));
    let (s1, s2, r1) = (tx.remove(0), tx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        stop("first linked", "SendSwing", 0);
        stop("first waits", "WaitState", 0);
        p.send(&s1);
    });
    run.party("s2", move |p| {
        reached("slot given");
        stop("second waits", "WaitState", 0);
        stop("second waits again", "WaitState", 1);
        p.send(&s2);
    });
    run.party("r1", move |p| {
        reached("first linked");
        stop("slot given", "LenGive", 0);
        p.recv(&r1);
        through("second waits again");
        settle();
        p.recv(&r1);
        settle();
        p.drop_rx(r1);
    });
    run.director(|| {
        through("second waits");
        open("first linked");
        through("first waits");
        settle();
        open("slot given");
    });
}

/// CH-3: a pending recv_async is polled with a new waker while a send wakes the one before;
/// another receiver has the value. The next send finds nobody to wake.
fn waker(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 2));
    let (s1, t1, r1) = (tx.remove(0), rx.remove(0), rx.remove(0));
    run.party("t1", move |p| {
        stop("pending", "DiscLoad", 1);
        stop("not woken yet", "BeginPoll", 0);
        stop("pending again", "DiscLoad", 1);
        p.recv_async(&t1, &[Then::Fresh, Then::Again]);
    });
    run.party("s1", move |p| {
        through("pending");
        reached("not woken yet");
        p.send(&s1);
        open("sent");
        reached("pending again");
        p.send(&s1);
        open("pending again");
    });
    run.party("r1", move |p| {
        opened("sent");
        p.try_recv(&r1);
        open("not woken yet");
    });
}

/// CH-8: the last receiver of a bounded channel goes while a value is queued.
fn kept(run: &mut Run) {
    let (mut tx, mut rx) = run.bounded(2, (1, 1));
    let (s1, r1) = (tx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        p.send(&s1);
        p.send(&s1);
        open("two queued");
        opened("no receiver");
        p.send(&s1);
        p.drop_tx(s1);
    });
    run.party("r1", move |p| {
        opened("two queued");
        p.recv(&r1);
        p.drop_rx(r1);
        open("no receiver");
    });
}

/// The queue: a tail left behind is moved on by a receiver and by a sender; an exchange of
/// the tail's link and one of the head are lost.
fn queue_race(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((2, 2));
    let (s1, s2, r1, r2) = (tx.remove(0), tx.remove(0), rx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        stop("linked", "SendLink", 0);
        p.send(&s1);
        stop("linked again", "SendLink", 0);
        p.send(&s1);
        stop("end of the queue", "SendNext", 0);
        p.send(&s1);
        open("all sent");
    });
    run.party("s2", move |p| {
        reached("linked again");
        p.send(&s2);
        open("linked again");
        reached("end of the queue");
        p.send(&s2);
        open("end of the queue");
    });
    run.party("r1", move |p| {
        reached("linked");
        p.try_recv(&r1);
        open("linked");
        opened("all sent");
        stop("first of the queue", "TryNext", 0);
        p.try_recv(&r1);
    });
    run.party("r2", move |p| {
        reached("first of the queue");
        p.try_recv(&r2);
        open("first of the queue");
        p.try_recv(&r2);
    });
}

/// A send that found a receiver links its value after the last one went.
fn late_send(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 1));
    let (s1, r1) = (tx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        p.send(&s1);
        stop("a receiver", "GoneLoad", 0);
        p.send(&s1);
        p.send(&s1);
    });
    run.party("r1", move |p| {
        reached("a receiver");
        p.drop_rx(r1);
        open("a receiver");
    });
}

/// A send loses its exchange of `len`; one that found the channel full registers after room
/// came, and one after the last receiver went.
fn late_full(run: &mut Run) {
    let (mut tx, mut rx) = run.bounded(1, (2, 1));
    let (s1, s2, r1) = (tx.remove(0), tx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        stop("room", "LenLoad", 0);
        p.send(&s1);
        stop("full", "LenLoad", 0);
        p.send(&s1);
        stop("full twice", "LenLoad", 1);
        p.send(&s1);
    });
    run.party("s2", move |p| {
        reached("room");
        p.send(&s2);
        open("room");
    });
    run.party("r1", move |p| {
        opened("room");
        settle();
        p.try_recv(&r1);
        reached("full");
        p.try_recv(&r1);
        open("full");
        reached("full twice");
        p.drop_rx(r1);
        open("full twice");
    });
}

/// A rendezvous send registers after its value was taken, and one after the receiver went.
fn late_ack(run: &mut Run) {
    let (mut tx, mut rx) = run.bounded(0, (1, 1));
    let (s1, r1) = (tx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        stop("not taken", "TakenLoad", 0);
        p.send(&s1);
        stop("a receiver", "GoneLoad", 1);
        p.send(&s1);
        p.send(&s1);
    });
    run.party("r1", move |p| {
        reached("not taken");
        p.try_recv(&r1);
        open("not taken");
        reached("a receiver");
        p.drop_rx(r1);
        open("a receiver");
    });
}

/// A receiver registers after the last sender went; one stands between its registration and
/// its second look at the end when that comes.
fn late_end(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 2));
    let (s1, r1, r2) = (tx.remove(0), rx.remove(0), rx.remove(0));
    run.party("r1", move |p| {
        stop("a sender", "DiscLoad", 0);
        p.recv(&r1);
    });
    run.party("r2", move |p| {
        stop("registered", "RegTake", 0);
        p.recv(&r2);
    });
    run.party("s1", move |p| {
        reached("a sender");
        reached("registered");
        p.drop_tx(s1);
        open("a sender");
        open("registered");
    });
}

/// A value, and then the end, arrive between a passed deadline and the withdrawal.
fn late_deadline(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 1));
    let (s1, r1) = (tx.remove(0), rx.remove(0));
    run.party("r1", move |p| {
        p.recv_within(&r1, Duration::ZERO);
        stop("passed", "WaitClock", 0);
        p.recv_within(&r1, Duration::ZERO);
        stop("passed again", "WaitClock", 0);
        p.recv_within(&r1, Duration::ZERO);
    });
    run.party("s1", move |p| {
        reached("passed");
        p.send(&s1);
        open("passed");
        reached("passed again");
        p.drop_tx(s1);
        open("passed again");
    });
}

/// The futures: the end between a registration and the second look; a rendezvous value taken,
/// and the receiver gone, there; a future dropped after a notifier woke it.
fn late_tasks(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 2));
    let (mut tx0, mut rx0) = run.bounded(0, (1, 1));
    let (s1, t1, t2) = (tx.remove(0), rx.remove(0), rx.remove(0));
    let (t3, r1) = (tx0.remove(0), rx0.remove(0));
    run.party("t1", move |p| {
        stop("pending", "DiscLoad", 1);
        p.recv_async(&t1, &[Then::Drop]);
        open("dropped");
    });
    run.party("t2", move |p| {
        reached("pending");
        stop("second in the list", "RegTake", 0);
        p.recv_async(&t2, &[]);
        stop("registered", "RegTake", 0);
        p.recv_async(&t2, &[]);
    });
    run.party("s1", move |p| {
        through("second in the list");
        settle();
        p.send(&s1);
        open("pending");
        opened("dropped");
        reached("registered");
        p.drop_tx(s1);
        open("registered");
    });
    run.party("t3", move |p| {
        stop("not taken", "RegTake", 0);
        p.send_async(&t3, &[]);
        stop("not taken again", "RegTake", 0);
        p.send_async(&t3, &[]);
    });
    run.party("r1", move |p| {
        reached("not taken");
        p.try_recv(&r1);
        open("not taken");
        reached("not taken again");
        p.drop_rx(r1);
        open("not taken again");
    });
}

/// A select! whose arm gets a value, and one whose arm ends, between its registration and its
/// second look: it passes the wakeup on to the receiver that waits on the other arm.
fn late_select(run: &mut Run) {
    let (mut tx1, mut rx1) = run.unbounded((1, 1));
    let (mut tx2, mut rx2) = run.unbounded((1, 2));
    let (s1, s2) = (tx1.remove(0), tx2.remove(0));
    let (a, b, r1) = (rx1.remove(0), rx2.remove(0), rx2.remove(0));
    run.party("w1", move |p| {
        stop("on both", "RegTake", 1);
        p.select(&a, &b);
        stop("on both again", "RegTake", 1);
        p.select(&a, &b);
    });
    run.party("s1", move |p| {
        reached("on both again");
        opened("receiver waits");
        settle();
        p.drop_tx(s1);
        open("on both again");
    });
    run.party("s2", move |p| {
        reached("on both");
        p.send(&s2);
        open("on both");
        opened("on both again");
        settle();
        p.send(&s2);
        p.send(&s2);
        p.drop_tx(s2);
    });
    run.party("r1", move |p| {
        reached("on both again");
        stop("receiver waits", "WaitState", 0);
        p.recv(&r1);
    });
    run.director(|| through("receiver waits"));
}

/// The last channel of a select! ends after the select! found it open and before it
/// registers: there is nothing to register on.
fn ended_select(run: &mut Run) {
    let (mut tx1, mut rx1) = run.unbounded((1, 1));
    let (mut tx2, mut rx2) = run.unbounded((1, 1));
    let (s1, s2) = (tx1.remove(0), tx2.remove(0));
    let (a, b) = (rx1.remove(0), rx2.remove(0));
    run.party("s1", move |p| {
        p.drop_tx(s1);
        open("one ended");
    });
    run.party("w1", move |p| {
        opened("one ended");
        stop("one left", "DiscLoad", 1);
        p.select(&a, &b);
    });
    run.party("s2", move |p| {
        reached("one left");
        p.drop_tx(s2);
        open("one left");
    });
}

/// A registration takes the slot of an entry whose signal another list woke.
fn takeover(run: &mut Run) {
    let (mut tx1, mut rx1) = run.unbounded((1, 1));
    let (mut tx2, mut rx2) = run.unbounded((1, 2));
    let (s1, s2) = (tx1.remove(0), tx2.remove(0));
    let (a, b, r1) = (rx1.remove(0), rx2.remove(0), rx2.remove(0));
    run.party("w1", move |p| {
        stop("waits", "WaitState", 0);
        stop("woken", "WaitState", 0);
        p.select(&a, &b);
    });
    run.party("s1", move |p| {
        through("waits");
        settle();
        p.send(&s1);
    });
    run.party("r1", move |p| {
        reached("woken");
        stop("took the slot", "WaitState", 0);
        p.recv(&r1);
    });
    run.party("s2", move |p| {
        through("took the slot");
        open("woken");
        settle();
        p.send(&s2);
    });
}

/// A wake meets the registration of the waker, which then delivers it.
fn deliver(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 1));
    let (s1, t1) = (tx.remove(0), rx.remove(0));
    run.party("t1", move |p| {
        stop("in the cell", "CellTake", 1);
        p.recv_async(&t1, &[Then::Again]);
    });
    run.party("s1", move |p| {
        reached("in the cell");
        p.send(&s1);
        open("in the cell");
    });
}

/// A registration of the waker meets a wake that has the cell, and wakes itself.
fn waking(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 2));
    let (s1, t1, r1) = (tx.remove(0), rx.remove(0), rx.remove(0));
    run.party("t1", move |p| {
        stop("not woken yet", "BeginPoll", 0);
        stop("cell taken", "CellTake", 0);
        p.recv_async(&t1, &[Then::Again]);
    });
    run.party("s1", move |p| {
        reached("not woken yet");
        stop("has the cell", "WakeOr", 0);
        p.send(&s1);
        settle();
        p.drop_tx(s1);
    });
    run.party("r1", move |p| {
        reached("has the cell");
        p.try_recv(&r1);
        open("not woken yet");
        through("cell taken");
        open("has the cell");
    });
}

/// A notifier finds an entry that its owner then takes back; it scans again and wakes the
/// receiver that has the slot now.
fn stolen(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 2));
    let (s1, r1, r2) = (tx.remove(0), rx.remove(0), rx.remove(0));
    run.party("r1", move |p| {
        stop("registered", "RegTake", 0);
        p.recv(&r1);
        open("withdrawn");
    });
    run.party("s1", move |p| {
        reached("registered");
        stop("found it", "NoSlot", 0);
        p.send(&s1);
        settle();
        p.send(&s1);
    });
    run.party("r2", move |p| {
        reached("found it");
        open("registered");
        opened("withdrawn");
        stop("waits", "WaitState", 0);
        p.recv(&r2);
    });
    run.director(|| {
        through("waits");
        settle();
        open("found it");
    });
}

/// A receiver that found a value withdraws an entry that a notifier takes meanwhile.
fn abandoned(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 1));
    let (s1, r1) = (tx.remove(0), rx.remove(0));
    run.party("r1", move |p| {
        stop("registered", "RegTake", 0);
        stop("found its entry", "AbLoad", 0);
        p.recv(&r1);
    });
    run.party("s1", move |p| {
        reached("registered");
        stop("found it", "NoSlot", 0);
        p.send(&s1);
        open("found its entry");
    });
    run.director(|| {
        reached("found it");
        open("registered");
        reached("found its entry");
        open("found it");
    });
}

/// A select! woken by one channel takes its entry back from the other while a notifier takes
/// it there.
fn unregistered(run: &mut Run) {
    let (mut tx1, mut rx1) = run.unbounded((1, 1));
    let (mut tx2, mut rx2) = run.unbounded((1, 1));
    let (s1, s2) = (tx1.remove(0), tx2.remove(0));
    let (a, b) = (rx1.remove(0), rx2.remove(0));
    run.party("w1", move |p| {
        stop("waits", "WaitState", 0);
        stop("found its entry", "UnSlot", 0);
        p.select(&a, &b);
        p.select(&a, &b);
    });
    run.party("s1", move |p| {
        through("waits");
        settle();
        p.send(&s1);
    });
    run.party("s2", move |p| {
        reached("found its entry");
        p.send(&s2);
        open("found its entry");
    });
}

/// Two receivers find the first chunk of the list full and link another at the same time.
fn second_chunk(run: &mut Run) {
    const NAMES: [&str; 8] = ["r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8"];
    let (mut tx, mut rx) = run.unbounded((1, 10));
    let s1 = tx.remove(0);
    for (i, name) in NAMES.into_iter().enumerate() {
        let r = rx.remove(0);
        run.party(name, move |p| {
            if i > 0 {
                reached(NAMES[i - 1]);
            }
            stop(name, "WaitState", 0);
            p.recv(&r);
        });
    }
    let (r9, r10) = (rx.remove(0), rx.remove(0));
    run.party("r9", move |p| {
        reached(NAMES[7]);
        NAMES.into_iter().for_each(open);
        stop("no chunk", "RegChunk", 0);
        p.recv(&r9);
    });
    run.party("r10", move |p| {
        reached("no chunk");
        stop("in the new chunk", "WaitState", 0);
        p.recv(&r10);
    });
    run.party("s1", move |p| {
        through("in the new chunk");
        open("no chunk");
        settle();
        p.send(&s1);
        p.drop_tx(s1);
    });
}
