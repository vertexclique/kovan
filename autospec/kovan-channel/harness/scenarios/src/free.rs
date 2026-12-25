//! Scenarios whose threads run as the machine lets them: which of their paths a run takes is
//! up to the scheduler. Each ends whatever happens: where a known defect could leave a
//! thread asleep (`../../../confirmed-bugs.md`), the close of the channel wakes it.

use crate::party::{Run, Then};
use std::thread::sleep;
use std::time::Duration;

pub const ALL: &[(&str, fn(&mut Run))] = &[
    ("queue", queue),
    ("recv", recv),
    ("close", close),
    ("gone", gone),
    ("deadline", deadline),
    ("tasks", tasks),
    ("full", full),
    ("full_close", full_close),
    ("full_gone", full_gone),
    ("full_tasks", full_tasks),
    ("rendezvous", rendezvous),
    ("rendezvous_gone", rendezvous_gone),
    ("rendezvous_tasks", rendezvous_tasks),
    ("rendezvous_tasks_gone", rendezvous_tasks_gone),
    ("select", select),
    ("select_same", select_same),
    ("select_mixed", select_mixed),
    ("crowd", crowd),
];

const US: fn(u64) -> Duration = Duration::from_micros;

/// Two senders, two receivers that never wait.
fn queue(run: &mut Run) {
    let (tx, rx) = run.unbounded((2, 2));
    for (name, tx) in ["s1", "s2"].into_iter().zip(tx) {
        run.party(name, move |p| (0..3).for_each(|_| p.send(&tx)));
    }
    for (name, rx) in ["r1", "r2"].into_iter().zip(rx) {
        run.party(name, move |p| {
            for _ in 0..4 {
                p.try_recv(&rx);
            }
        });
    }
}

/// Two senders, two receivers that wait for as many values as are sent.
fn recv(run: &mut Run) {
    let (tx, rx) = run.unbounded((2, 2));
    for (name, tx) in ["s1", "s2"].into_iter().zip(tx) {
        run.party(name, move |p| (0..3).for_each(|_| p.send(&tx)));
    }
    for (name, rx) in ["r1", "r2"].into_iter().zip(rx) {
        run.party(name, move |p| {
            for _ in 0..3 {
                p.recv(&rx);
            }
        });
    }
}

/// The senders go, and the receivers take what is left, then find the end.
fn close(run: &mut Run) {
    let (tx, rx) = run.unbounded((2, 2));
    for (name, tx) in ["s1", "s2"].into_iter().zip(tx) {
        run.party(name, move |p| {
            (0..2).for_each(|_| p.send(&tx));
            p.drop_tx(tx);
        });
    }
    for (name, rx) in ["r1", "r2"].into_iter().zip(rx) {
        run.party(name, move |p| {
            while p.recv(&rx).is_some() {}
            p.drop_rx(rx);
        });
    }
}

/// The receivers go while the senders send.
fn gone(run: &mut Run) {
    let (tx, rx) = run.unbounded((2, 2));
    for (name, tx) in ["s1", "s2"].into_iter().zip(tx) {
        run.party(name, move |p| (0..4).for_each(|_| p.send(&tx)));
    }
    for (name, rx) in ["r1", "r2"].into_iter().zip(rx) {
        run.party(name, move |p| {
            p.try_recv(&rx);
            p.drop_rx(rx);
        });
    }
}

/// Receivers with deadlines, some of which pass.
fn deadline(run: &mut Run) {
    let (mut tx, rx) = run.unbounded((1, 2));
    let tx = tx.remove(0);
    run.party("s1", move |p| {
        for wait in [60, 5, 150] {
            sleep(US(wait));
            p.send(&tx);
        }
        sleep(US(100));
        p.drop_tx(tx);
    });
    for (name, rx) in ["r1", "r2"].into_iter().zip(rx) {
        run.party(name, move |p| {
            for limit in [40, 120, 80, 100_000] {
                p.recv_within(&rx, US(limit));
            }
        });
    }
}

/// Tasks that wait for a value; one also polls when nobody woke it, and gives up once.
fn tasks(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 2));
    let (tx, r1, r2) = (tx.remove(0), rx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        for _ in 0..4 {
            p.send(&tx);
            sleep(US(20));
        }
        p.drop_tx(tx);
    });
    run.party("t1", move |p| while p.recv_async(&r1, &[]).is_some() {});
    run.party("t2", move |p| {
        p.recv_async(&r2, &[Then::Again, Then::Drop]);
        p.recv_async(&r2, &[Then::Again, Then::Again]);
        p.recv_async(&r2, &[Then::Drop]);
        while p.recv_async(&r2, &[]).is_some() {}
    });
}

/// Senders that wait for room.
fn full(run: &mut Run) {
    let (tx, mut rx) = run.bounded(1, (2, 1));
    for (name, tx) in ["s1", "s2"].into_iter().zip(tx) {
        run.party(name, move |p| (0..3).for_each(|_| p.send(&tx)));
    }
    let rx = rx.remove(0);
    run.party("r1", move |p| {
        for _ in 0..6 {
            p.recv(&rx);
        }
    });
}

/// The end of a bounded channel, with receivers that wait and one with a deadline.
fn full_close(run: &mut Run) {
    let (tx, mut rx) = run.bounded(2, (2, 2));
    for (name, tx) in ["s1", "s2"].into_iter().zip(tx) {
        run.party(name, move |p| {
            (0..2).for_each(|_| p.send(&tx));
            p.drop_tx(tx);
        });
    }
    let (r1, r2) = (rx.remove(0), rx.remove(0));
    run.party("r1", move |p| while p.recv(&r1).is_some() {});
    run.party("r2", move |p| {
        for limit in [30, 60, 100_000, 100_000] {
            p.recv_within(&r2, US(limit));
        }
    });
}

/// The receiver of a full channel goes: its senders are woken, and what they send is dropped.
fn full_gone(run: &mut Run) {
    let (tx, mut rx) = run.bounded(1, (2, 1));
    for (name, tx) in ["s1", "s2"].into_iter().zip(tx) {
        run.party(name, move |p| (0..3).for_each(|_| p.send(&tx)));
    }
    let rx = rx.remove(0);
    run.party("r1", move |p| {
        for _ in 0..2 {
            p.recv(&rx);
        }
        p.drop_rx(rx);
    });
}

/// A task and a thread that wait for the one slot; the task gives up once.
fn full_tasks(run: &mut Run) {
    let (mut tx, mut rx) = run.bounded(1, (2, 2));
    let (s1, t1, r1, t2) = (tx.remove(0), tx.remove(0), rx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        (0..2).for_each(|_| p.send(&s1));
        p.drop_tx(s1);
    });
    run.party("t1", move |p| {
        p.send_async(&t1, &[Then::Again]);
        p.send_async(&t1, &[Then::Drop]);
        p.send_async(&t1, &[]);
        p.drop_tx(t1);
    });
    run.party("r1", move |p| while p.recv(&r1).is_some() {});
    run.party("t2", move |p| while p.recv_async(&t2, &[]).is_some() {});
}

/// One sender and one receiver of a rendezvous: each send waits until its value is taken.
fn rendezvous(run: &mut Run) {
    let (mut tx, mut rx) = run.bounded(0, (1, 1));
    let (tx, rx) = (tx.remove(0), rx.remove(0));
    run.party("s1", move |p| {
        (0..3).for_each(|_| p.send(&tx));
        p.drop_tx(tx);
    });
    run.party("r1", move |p| while p.recv(&rx).is_some() {});
}

/// Two senders of a rendezvous, whose receiver goes.
fn rendezvous_gone(run: &mut Run) {
    let (tx, mut rx) = run.bounded(0, (2, 1));
    for (name, tx) in ["s1", "s2"].into_iter().zip(tx) {
        run.party(name, move |p| (0..2).for_each(|_| p.send(&tx)));
    }
    let rx = rx.remove(0);
    run.party("r1", move |p| {
        p.recv(&rx);
        p.try_recv(&rx);
        sleep(US(50));
        p.try_recv(&rx);
        p.drop_rx(rx);
    });
}

/// A rendezvous of two tasks; the sender gives up on one send that is not taken yet.
fn rendezvous_tasks(run: &mut Run) {
    let (mut tx, mut rx) = run.bounded(0, (1, 1));
    let (tx, rx) = (tx.remove(0), rx.remove(0));
    run.party("t1", move |p| {
        p.send_async(&tx, &[Then::Again]);
        p.send_async(&tx, &[Then::Drop]);
        p.send_async(&tx, &[]);
        p.send_async(&tx, &[Then::Again, Then::Again]);
        p.drop_tx(tx);
    });
    run.party("t2", move |p| {
        while p.recv_async(&rx, &[]).is_some() {
            sleep(US(30));
        }
    });
}

/// Two tasks that send to a rendezvous whose receiver goes.
fn rendezvous_tasks_gone(run: &mut Run) {
    let (tx, mut rx) = run.bounded(0, (2, 1));
    for (name, tx) in ["t1", "t2"].into_iter().zip(tx) {
        run.party(name, move |p| (0..2).for_each(|_| p.send_async(&tx, &[])));
    }
    let rx = rx.remove(0);
    run.party("r1", move |p| {
        p.recv(&rx);
        sleep(US(60));
        p.try_recv(&rx);
        sleep(US(60));
        p.drop_rx(rx);
    });
}

/// A select! over two channels, one of which has a receiver of its own as well.
fn select(run: &mut Run) {
    let (mut tx1, mut rx1) = run.unbounded((1, 1));
    let (mut tx2, mut rx2) = run.unbounded((1, 2));
    for (name, tx, n) in [("s1", tx1.remove(0), 2), ("s2", tx2.remove(0), 3)] {
        run.party(name, move |p| {
            for _ in 0..n {
                p.send(&tx);
                sleep(US(15));
            }
            p.drop_tx(tx);
        });
    }
    let (a, b, r) = (rx1.remove(0), rx2.remove(0), rx2.remove(0));
    run.party("w1", move |p| while p.select(&a, &b).is_some() {});
    run.party("r1", move |p| while p.recv(&r).is_some() {});
}

/// A select! with the same channel in both arms.
fn select_same(run: &mut Run) {
    let (mut tx, mut rx) = run.unbounded((1, 3));
    let tx = tx.remove(0);
    run.party("s1", move |p| {
        for _ in 0..3 {
            p.send(&tx);
            sleep(US(15));
        }
        p.drop_tx(tx);
    });
    let (a, b, r) = (rx.remove(0), rx.remove(0), rx.remove(0));
    run.party("w1", move |p| while p.select(&a, &b).is_some() {});
    run.party("r1", move |p| while p.recv(&r).is_some() {});
}

/// Two select! calls over an unbounded and a bounded channel.
fn select_mixed(run: &mut Run) {
    let (mut tx1, mut rx1) = run.unbounded((1, 2));
    let (mut tx2, mut rx2) = run.bounded(1, (1, 2));
    let (s1, s2) = (tx1.remove(0), tx2.remove(0));
    run.party("s1", move |p| {
        (0..2).for_each(|_| p.send(&s1));
        p.drop_tx(s1);
    });
    run.party("s2", move |p| {
        (0..3).for_each(|_| p.send(&s2));
        p.drop_tx(s2);
    });
    for name in ["w1", "w2"] {
        let (a, b) = (rx1.remove(0), rx2.remove(0));
        run.party(name, move |p| while p.select_mixed(&a, &b).is_some() {});
    }
}

/// More receivers that wait than a chunk of the wait list has slots.
fn crowd(run: &mut Run) {
    let (mut tx, rx) = run.unbounded((1, 10));
    let tx = tx.remove(0);
    run.party("s1", move |p| {
        sleep(Duration::from_millis(5));
        (0..2).for_each(|_| p.send(&tx));
        p.drop_tx(tx);
    });
    for (i, rx) in rx.into_iter().enumerate() {
        run.party(&format!("r{i}"), move |p| {
            p.recv(&rx);
        });
    }
}
