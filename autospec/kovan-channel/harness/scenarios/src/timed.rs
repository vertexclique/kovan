//! Scenarios over the channels of `after` and `tick`, for clock.tla: receivers of one clock,
//! and the runtime's timer that a task sleeps on. Times are nanoseconds from the clock's
//! start. The last ones stop a thread after a chosen operation, as in `gated`.

use crate::party::{Boxed, FIRES, Party, Run, Then, end};
use kovan_channel::autospec::{self as trace, open, opened, reached, stop, through};
use kovan_channel::{RecvDeadline, after, bounded, select, set_timer, tick};
use std::sync::{Condvar, Mutex};
use std::task::Waker;
use std::thread::sleep;
use std::time::{Duration, Instant};

pub const ALL: &[(&str, fn(&mut Run))] = &[
    ("after", an_after),
    ("tick", a_tick),
    ("after_tasks", after_tasks),
    ("tick_tasks", tick_tasks),
    ("no_timer", no_timer),
    ("after_select", after_select),
    ("tick_select", tick_select),
    ("due_late", due_late),
    ("due_late_task", due_late_task),
    ("due_late_until", due_late_until),
    ("due_late_arm", due_late_arm),
    ("swap_lost", swap_lost),
    ("swap_again", swap_again),
    ("clock_waker", clock_waker),
    ("taken_recv", taken_recv),
    ("taken_async", taken_async),
];

type Clock = bounded::Receiver<Instant>;

const MS: Duration = Duration::from_millis(1);

fn start(op: &str, deadline: i64) -> String {
    format!(",\"op\":\"{op}\",\"deadline\":{deadline}")
}

fn answer(at: Option<Instant>, res: &str) -> bool {
    end(at.map(trace::since), res).is_some()
}

/// Waits until `left` before the clock's first message is due.
fn near(rx: &Clock, left: Duration) {
    if let Some(due) = trace::quietly(|| rx.next_due()) {
        sleep((due - left).saturating_duration_since(Instant::now()));
    }
}

impl Party {
    fn try_clock(&mut self, rx: &Clock) -> bool {
        trace::op("OpStart", start("try", 0));
        answer(rx.try_recv(), "none")
    }

    fn recv_clock(&mut self, rx: &Clock) -> bool {
        trace::op("OpStart", start("recv", 0));
        answer(rx.recv(), "end")
    }

    fn until_clock(&mut self, rx: &Clock, limit: Duration) -> bool {
        let deadline = Instant::now() + limit;
        trace::op("OpStart", start("until", trace::since(deadline)));
        match rx.recv_deadline(deadline) {
            RecvDeadline::Msg(at) => answer(Some(at), ""),
            RecvDeadline::Timeout => answer(None, "timeout"),
            RecvDeadline::Disconnected => answer(None, "end"),
        }
    }

    fn async_clock(&mut self, rx: &Clock, plan: &[Then]) -> bool {
        self.start_task(start("async", 0));
        let fut: Boxed<'_, Option<Instant>> = Box::pin(rx.recv_async());
        answer(self.drive(fut, plan).flatten(), "end")
    }

    fn select_clock(&mut self, rx: &Clock) -> bool {
        trace::op("OpStart", start("select", 0));
        let got = select! {
            at = rx => Some(at);
            disconnected => None
        };
        answer(got, "end")
    }
}

/// What the runtime's timer holds; `None` once the scenario is over.
static HELD: Mutex<Option<Vec<(Instant, Waker)>>> = Mutex::new(Some(Vec::new()));
static CHANGED: Condvar = Condvar::new();

fn timer(at: Instant, waker: Waker) {
    if let Some(held) = HELD.lock().unwrap().as_mut() {
        held.push((at, waker));
    }
    CHANGED.notify_one();
}

/// The runtime's timer: wakes each waker once its instant has passed.
fn run_timer() {
    let mut held = HELD.lock().unwrap();
    while let Some(all) = held.as_mut() {
        let first = (0..all.len()).min_by_key(|&i| all[i].0);
        let left = first.map_or(MS, |i| all[i].0.saturating_duration_since(Instant::now()));
        if let (Some(i), true) = (first, left.is_zero()) {
            let (at, waker) = all.swap_remove(i);
            drop(held);
            FIRES.set(Some(trace::since(at)));
            waker.wake();
            held = HELD.lock().unwrap();
        } else {
            held = CHANGED.wait_timeout(held, left).unwrap().0;
        }
    }
}

/// The receivers of a clock, one a party, and the end of the scenario for its timer.
fn clock(run: &mut Run, rx: Clock, parties: usize, with_timer: bool) -> Vec<Clock> {
    run.timed = true;
    if with_timer {
        assert!(set_timer(timer));
        run.party("timer", |_| run_timer());
        run.finally(|| {
            *HELD.lock().unwrap() = None;
            CHANGED.notify_one();
        });
    }
    (0..parties).map(|_| rx.clone()).collect()
}

/// An `after` with receivers that wait, that give up, and that try as it comes due.
fn an_after(run: &mut Run) {
    let mut rx = clock(run, after(5 * MS), 4, false);
    let (a, b, c, d) = (rx.remove(0), rx.remove(0), rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        p.try_clock(&a);
        p.recv_clock(&a);
        p.try_clock(&a);
    });
    run.party("p2", move |p| {
        p.until_clock(&b, MS);
        near(&b, Duration::from_micros(60));
        p.until_clock(&b, Duration::from_micros(80));
        p.until_clock(&b, MS);
    });
    run.party("p3", move |p| {
        near(&c, Duration::from_micros(50));
        (0..12).any(|_| p.try_clock(&c));
        p.recv_clock(&c);
    });
    run.party("p4", move |p| {
        near(&d, Duration::from_micros(30));
        (0..12).any(|_| p.try_clock(&d));
    });
    run.rescue(20 * MS);
}

/// A `tick`, whose messages are for whoever comes first.
fn a_tick(run: &mut Run) {
    let mut rx = clock(run, tick(3 * MS), 3, false);
    let (a, b, c) = (rx.remove(0), rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        p.recv_clock(&a);
        p.recv_clock(&a);
    });
    run.party("p2", move |p| {
        p.until_clock(&b, MS);
        p.until_clock(&b, 4 * MS);
        near(&b, Duration::from_micros(40));
        (0..10).any(|_| p.try_clock(&b));
    });
    run.party("p3", move |p| {
        near(&c, Duration::from_micros(40));
        (0..10).any(|_| p.try_clock(&c));
        p.recv_clock(&c);
    });
}

/// Tasks that wait for an `after` on the runtime's timer.
fn after_tasks(run: &mut Run) {
    let mut rx = clock(run, after(4 * MS), 3, true);
    let (a, b, c) = (rx.remove(0), rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        p.async_clock(&a, &[]);
        p.async_clock(&a, &[]);
    });
    run.party("p2", move |p| {
        near(&b, Duration::from_micros(40));
        p.async_clock(&b, &[]);
    });
    run.party("p3", move |p| {
        near(&c, Duration::from_micros(40));
        (0..12).any(|_| p.try_clock(&c));
    });
}

/// Tasks that wait for the messages of a `tick` on the runtime's timer.
fn tick_tasks(run: &mut Run) {
    let mut rx = clock(run, tick(2 * MS), 2, true);
    let (a, b) = (rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        (0..3).for_each(|_| {
            p.async_clock(&a, &[]);
        });
    });
    run.party("p2", move |p| {
        p.async_clock(&b, &[]);
        p.until_clock(&b, MS);
        p.async_clock(&b, &[]);
    });
}

/// A task that asks to be polled again and again, for want of a timer.
fn no_timer(run: &mut Run) {
    let mut rx = clock(run, tick(MS), 2, false);
    let (a, b) = (rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        near(&a, Duration::from_micros(200));
        p.async_clock(&a, &[]);
    });
    run.party("p2", move |p| {
        near(&b, Duration::from_micros(200));
        p.async_clock(&b, &[]);
    });
}

/// A select! on an `after`, before and after its message.
fn after_select(run: &mut Run) {
    let mut rx = clock(run, after(3 * MS), 2, false);
    let (a, b) = (rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        p.select_clock(&a);
        open("taken");
        p.select_clock(&a);
    });
    run.party("p2", move |p| {
        p.try_clock(&b);
        opened("taken");
        p.select_clock(&b);
    });
}

/// Two select! and a receiver on one `tick`.
fn tick_select(run: &mut Run) {
    let mut rx = clock(run, tick(2 * MS), 3, false);
    let (a, b, c) = (rx.remove(0), rx.remove(0), rx.remove(0));
    for (name, rx) in [("p1", a), ("p2", b)] {
        run.party(name, move |p| {
            p.select_clock(&rx);
            p.select_clock(&rx);
        });
    }
    run.party("p3", move |p| {
        near(&c, Duration::from_micros(40));
        (0..10).any(|_| p.try_clock(&c));
    });
}

/// The message comes due between a look that finds nothing and the look at the end that
/// follows it: one more take gets it, whatever the operation is.
fn due_late(run: &mut Run) {
    late(run, "ClockRead", 0, |p, rx| p.select_clock(rx));
}

fn due_late_task(run: &mut Run) {
    late(run, "ClockRead", 0, |p, rx| p.async_clock(rx, &[]));
}

/// The same after the deadline, which passed first.
fn due_late_until(run: &mut Run) {
    late(run, "ClockRead", 2, |p, rx| {
        p.until_clock(rx, Duration::ZERO)
    });
}

/// The message comes due between a select!'s last try and its look at each arm.
fn due_late_arm(run: &mut Run) {
    late(run, "ClockRead", 1, |p, rx| p.select_clock(rx));
}

fn late(run: &mut Run, event: &'static str, skip: usize, op: fn(&mut Party, &Clock) -> bool) {
    let a = clock(run, after(3 * MS), 1, false).remove(0);
    run.party("p1", move |p| {
        stop("not due", event, skip);
        op(p, &a);
        op(p, &a);
    });
    run.director(|| {
        reached("not due");
        sleep(4 * MS);
        open("not due");
    });
}

/// Two receivers find the same message due: the second exchange is lost.
fn swap_lost(run: &mut Run) {
    let mut rx = clock(run, after(MS), 2, false);
    let (a, b) = (rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        near(&a, Duration::ZERO);
        stop("due", "ClockRead", 0);
        p.try_clock(&a);
        p.until_clock(&a, MS);
    });
    run.party("p2", move |p| {
        reached("due");
        p.try_clock(&b);
        open("due");
    });
}

/// The exchange of a `tick` is lost to a receiver that read the clock a period earlier: the
/// next message is due already, and taken in the second round.
fn swap_again(run: &mut Run) {
    let mut rx = clock(run, tick(MS), 2, false);
    let (a, b) = (rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        reached("read early");
        sleep(3 * MS);
        stop("read late", "ClockRead", 0);
        p.try_clock(&a);
    });
    run.party("p2", move |p| {
        near(&b, Duration::ZERO);
        stop("read early", "ClockRead", 0);
        p.try_clock(&b);
        open("read late");
    });
    run.director(|| {
        reached("read late");
        open("read early");
    });
}

/// CH-4: a task polled again with a new waker: the timer keeps the first one.
fn clock_waker(run: &mut Run) {
    let a = clock(run, after(2 * MS), 1, true).remove(0);
    run.party("p1", move |p| {
        p.async_clock(&a, &[Then::Fresh]);
    });
}

/// CH-11: a receiver gets ready to wait for the message of an `after` while another takes it.
fn taken_recv(run: &mut Run) {
    let mut rx = clock(run, after(3 * MS), 2, false);
    let (a, b) = (rx.remove(0), rx.remove(0));
    run.party("p2", move |p| {
        reached("ready to wait");
        near(&b, Duration::ZERO);
        p.recv_clock(&b);
        open("ready to wait");
    });
    run.party("p1", move |p| {
        stop("ready to wait", "ClockRead", 2);
        p.recv_clock(&a);
    });
    run.rescue(20 * MS);
}

/// CH-11 for a task: the message is taken between the two looks of `is_disconnected`.
fn taken_async(run: &mut Run) {
    let mut rx = clock(run, after(3 * MS), 2, true);
    let (a, b) = (rx.remove(0), rx.remove(0));
    run.party("p1", move |p| {
        stop("not ended", "DueLoad", 1);
        p.async_clock(&a, &[]);
    });
    run.party("p2", move |p| {
        reached("not ended");
        near(&b, Duration::ZERO);
        p.recv_clock(&b);
        through("not ended");
    });
}
