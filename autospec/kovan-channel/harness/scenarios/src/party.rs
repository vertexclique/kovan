//! The threads of a scenario and what they do: each operation recorded with its start and
//! its end (`OpStart`, `OpReturn`), and for a future the polls after the first (`OpPoll`)
//! and its drop (`OpDrop`). The instrumented copy records every step in between.

use kovan_channel::autospec as trace;
use kovan_channel::{RecvDeadline, bounded, select, unbounded};
use std::cell::Cell;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

pub type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// A handle of channel `c`. It is dropped by `drop_tx` or `drop_rx` alone, never by the end
/// of the thread that holds it.
pub struct Held<H> {
    c: usize,
    h: ManuallyDrop<H>,
}

pub trait Tx {
    fn put(&self, v: i64);
}

pub trait Rx {
    fn take(&self) -> Option<i64>;
    fn wait(&self) -> Option<i64>;
    fn wait_until(&self, deadline: Instant) -> RecvDeadline<i64>;
    fn take_async(&self) -> Boxed<'_, Option<i64>>;
}

macro_rules! flavor {
    ($m:ident) => {
        impl Tx for $m::Sender<i64> {
            fn put(&self, v: i64) {
                self.send(v)
            }
        }
        impl Rx for $m::Receiver<i64> {
            fn take(&self) -> Option<i64> {
                self.try_recv()
            }
            fn wait(&self) -> Option<i64> {
                self.recv()
            }
            fn wait_until(&self, deadline: Instant) -> RecvDeadline<i64> {
                self.recv_deadline(deadline)
            }
            fn take_async(&self) -> Boxed<'_, Option<i64>> {
                Box::pin(self.recv_async())
            }
        }
    };
}
flavor!(unbounded);
flavor!(bounded);

/// The waker of a task: whether it was woken, and a way to wait for that. (Not `park`: the
/// token of `park` is part of what the traces check.)
struct Flag {
    /// The task, and the number of this waker among its wakers.
    task: String,
    w: i64,
    woken: Mutex<bool>,
    wakes: Condvar,
}

thread_local! {
    /// The due time for which the calling thread, the runtime's timer, wakes a waker now.
    pub static FIRES: Cell<Option<i64>> = const { Cell::new(None) };
}

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        let wake = || {
            trace::woke(&self.task, self.w);
            *self.woken.lock().unwrap() = true;
            self.wakes.notify_one();
        };
        match FIRES.get() {
            None => wake(),
            Some(at) => trace::step(true, "Fire", wake, |_| {
                format!(",\"at\":{at},\"p\":\"{}\",\"w\":{}", self.task, self.w)
            }),
        }
    }
}

impl Flag {
    fn new(task: String, w: i64) -> Arc<Self> {
        Arc::new(Self {
            task,
            w,
            woken: Mutex::default(),
            wakes: Condvar::new(),
        })
    }

    fn take(&self) -> bool {
        std::mem::take(&mut self.woken.lock().unwrap())
    }

    /// Waits to be woken, for good or for `limit`; whether it was.
    fn wait(&self, limit: Option<Duration>) -> bool {
        let woken = self.woken.lock().unwrap();
        let asleep = |woken: &mut bool| !*woken;
        match limit {
            None => *self.wakes.wait_while(woken, asleep).unwrap(),
            Some(limit) => !self
                .wakes
                .wait_timeout_while(woken, limit, asleep)
                .unwrap()
                .1
                .timed_out(),
        }
    }
}

/// What the owner of a future does after it answered Pending: waits for its waker (and no
/// longer than the party's limit, then polls it with a new one), polls it at once with the same
/// waker or with a new one, or drops it.
#[derive(Clone, Copy)]
pub enum Then {
    Wait,
    Again,
    Fresh,
    Drop,
}

fn start(op: &str, c: usize, v: i64) -> String {
    format!(",\"op\":\"{op}\",\"c\":{c},\"v\":{v},\"arms\":[]")
}

pub fn end(msg: Option<i64>, res: &str) -> Option<i64> {
    let v = msg.unwrap_or(-1);
    trace::op("OpReturn", format!(",\"msg\":{v},\"res\":\"{res}\""));
    msg
}

/// A traced thread: its number, from which its values are made, and its waker.
pub struct Party {
    n: i64,
    sent: i64,
    flag: Arc<Flag>,
    /// How long it waits to be woken: for good, but in the timed scenarios.
    limit: Option<Duration>,
}

impl Party {
    /// The value this party sends next: 1000 times its number, and its place in the order
    /// of what the party sends.
    fn value(&mut self) -> i64 {
        self.sent += 1;
        let v = self.n * 1000 + self.sent;
        trace::send_next(v);
        v
    }

    pub fn send<S: Tx>(&mut self, tx: &Held<S>) {
        let v = self.value();
        trace::op("OpStart", start("send", tx.c, v));
        tx.h.put(v);
        end(None, "");
    }

    pub fn try_recv<R: Rx>(&mut self, rx: &Held<R>) -> Option<i64> {
        trace::op("OpStart", start("try_recv", rx.c, -1));
        end(rx.h.take(), "none")
    }

    pub fn recv<R: Rx>(&mut self, rx: &Held<R>) -> Option<i64> {
        trace::op("OpStart", start("recv", rx.c, -1));
        end(rx.h.wait(), "end")
    }

    pub fn recv_within<R: Rx>(&mut self, rx: &Held<R>, limit: Duration) -> Option<i64> {
        trace::op("OpStart", start("recv_deadline", rx.c, -1));
        match rx.h.wait_until(Instant::now() + limit) {
            RecvDeadline::Msg(v) => end(Some(v), ""),
            RecvDeadline::Timeout => end(None, "timeout"),
            RecvDeadline::Disconnected => end(None, "end"),
        }
    }

    pub fn send_async(&mut self, tx: &Held<bounded::Sender<i64>>, plan: &[Then]) {
        let v = self.value();
        self.start_async("send_async", tx.c, v);
        match self.drive(Box::pin(tx.h.send_async(v)), plan) {
            Some(()) => end(None, ""),
            None => end(None, "cancelled"),
        };
    }

    pub fn recv_async<R: Rx>(&mut self, rx: &Held<R>, plan: &[Then]) -> Option<i64> {
        self.start_async("recv_async", rx.c, -1);
        match self.drive(rx.h.take_async(), plan) {
            Some(got) => end(got, "end"),
            None => end(None, "cancelled"),
        }
    }

    fn start_async(&self, op: &str, c: usize, v: i64) {
        self.start_task(start(op, c, v));
    }

    /// The start of a future: from now on the flag says whether its waker was woken.
    pub fn start_task(&self, fields: String) {
        trace::step(true, "OpStart", || self.flag.take(), |_| fields);
    }

    /// Polls `fut` to its end, or drops it, doing after each Pending what `plan` says, and
    /// waiting once it says no more.
    pub fn drive<T>(&mut self, mut fut: Boxed<'_, T>, plan: &[Then]) -> Option<T> {
        let mut plan = plan.iter();
        loop {
            let waker = Waker::from(self.flag.clone());
            if let Poll::Ready(r) = fut.as_mut().poll(&mut Context::from_waker(&waker)) {
                return Some(r);
            }
            let last = self.flag.clone();
            let mut then = *plan.next().unwrap_or(&Then::Wait);
            if matches!(then, Then::Wait) && !last.wait(self.limit) {
                then = Then::Fresh;
            }
            match then {
                Then::Wait | Then::Again => {}
                Then::Fresh => self.flag = Flag::new(last.task.clone(), last.w + 1),
                Then::Drop => {
                    trace::op("OpDrop", String::new());
                    drop(fut);
                    return None;
                }
            }
            let w = self.flag.w;
            trace::step(
                true,
                "OpPoll",
                || last.take(),
                |woken| format!(",\"w\":{w},\"woken\":{woken}"),
            );
        }
    }

    pub fn drop_tx<S>(&mut self, tx: Held<S>) {
        trace::op("OpStart", start("drop_tx", tx.c, -1));
        drop(ManuallyDrop::into_inner(tx.h));
        end(None, "");
    }

    pub fn drop_rx<R>(&mut self, rx: Held<R>) {
        trace::op("OpStart", start("drop_rx", rx.c, -1));
        drop(ManuallyDrop::into_inner(rx.h));
        end(None, "");
    }
}

macro_rules! selects {
    ($name:ident, $a:ident, $b:ident) => {
        impl Party {
            pub fn $name(
                &mut self,
                a: &Held<$a::Receiver<i64>>,
                b: &Held<$b::Receiver<i64>>,
            ) -> Option<i64> {
                trace::op(
                    "OpStart",
                    format!(
                        ",\"op\":\"select\",\"c\":0,\"v\":-1,\"arms\":[{},{}]",
                        a.c, b.c
                    ),
                );
                let (a, b) = (&*a.h, &*b.h);
                let got = select! {
                    v = a => Some(v),
                    v = b => Some(v);
                    disconnected => None
                };
                end(got, "end")
            }
        }
    };
}
selects!(select, unbounded, unbounded);
selects!(select_mixed, unbounded, bounded);

type Handles<S, R> = (Vec<Held<S>>, Vec<Held<R>>);

/// One run of a scenario: its channels and its threads.
#[derive(Default)]
pub struct Run {
    chans: Vec<String>,
    threads: Vec<JoinHandle<()>>,
    go: Arc<AtomicBool>,
    /// Orders the threads of a scenario that no thread of its own can order.
    director: Option<Box<dyn FnOnce()>>,
    /// Called once every thread but the first has ended, to end that one.
    last: Option<Box<dyn FnOnce()>>,
    /// Whether the threads make pauses of their own.
    pub free: bool,
    /// Whether the scenario is about the clock of `after` and `tick`.
    pub timed: bool,
}

impl Run {
    fn open<S: Clone, R: Clone>(
        &mut self,
        (flavor, cap): (&str, usize),
        make: impl FnOnce() -> (S, R),
        keep: impl FnOnce(&S),
        (tx, rx): (usize, usize),
    ) -> Handles<S, R> {
        let c = self.chans.len() + 1;
        trace::channel(c);
        let (s, r) = make();
        keep(&s);
        self.chans.push(format!(
            "{{\"flavor\":\"{flavor}\",\"cap\":{cap},\"tx\":{tx},\"rx\":{rx}}}"
        ));
        fn held<H: Clone>(c: usize, h: H, n: usize) -> Vec<Held<H>> {
            let mut all: Vec<H> = (1..n).map(|_| h.clone()).collect();
            all.push(h);
            let held = |h| Held {
                c,
                h: ManuallyDrop::new(h),
            };
            all.into_iter().map(held).collect()
        }
        (held(c, s, tx), held(c, r, rx))
    }

    /// An unbounded channel with that many handles of each side.
    pub fn unbounded(
        &mut self,
        handles: (usize, usize),
    ) -> Handles<unbounded::Sender<i64>, unbounded::Receiver<i64>> {
        let keep = unbounded::Sender::autospec_keep;
        self.open(("unbounded", 0), kovan_channel::unbounded, keep, handles)
    }

    /// A bounded channel; of capacity 0, a rendezvous, which has one slot (bounded.rs:805).
    pub fn bounded(
        &mut self,
        cap: usize,
        handles: (usize, usize),
    ) -> Handles<bounded::Sender<i64>, bounded::Receiver<i64>> {
        let kind = if cap == 0 {
            ("rendezvous", 1)
        } else {
            ("bounded", cap)
        };
        let keep = bounded::Sender::autospec_keep;
        self.open(kind, || kovan_channel::bounded(cap), keep, handles)
    }

    /// A traced thread, which starts with all the others once `go` is called.
    pub fn party(&mut self, name: &str, body: impl FnOnce(&mut Party) + Send + 'static) {
        let (name, go, free) = (name.to_owned(), self.go.clone(), self.free);
        let limit = self.timed.then_some(Duration::from_millis(40));
        let n = self.threads.len() as i64 + 1;
        self.threads.push(thread::spawn(move || {
            trace::thread(&name);
            if free {
                trace::pauses();
            }
            trace::spin(&go);
            body(&mut Party {
                n,
                sent: 0,
                flag: Flag::new(name, 1),
                limit,
            });
        }));
    }

    /// The first thread serves the others, and ends when `last` tells it to.
    pub fn finally(&mut self, last: impl FnOnce() + 'static) {
        self.last = Some(Box::new(last));
    }

    /// After `limit`, every thread that is parked for good gets a token: a park may return
    /// for no reason, and a scenario has to end whatever a defect does.
    pub fn rescue(&mut self, limit: Duration) {
        let threads: Vec<Thread> = self.threads.iter().map(|t| t.thread().clone()).collect();
        self.director(move || {
            thread::sleep(limit);
            threads.iter().for_each(Thread::unpark);
        });
    }

    /// What the thread that started the others does while they run. It is not traced.
    pub fn director(&mut self, orders: impl FnOnce() + 'static) {
        self.director = Some(Box::new(orders));
    }

    /// Lets the threads go, waits for them to end, and writes the trace.
    pub fn end(mut self, dir: &str) -> std::io::Result<()> {
        self.go.store(true, Ordering::Release);
        if let Some(orders) = self.director.take() {
            orders();
        }
        let join = |t: JoinHandle<()>| t.join().expect("a thread of the scenario panicked");
        let server = self.last.take().map(|last| (self.threads.remove(0), last));
        self.threads.drain(..).for_each(join);
        if let Some((server, last)) = server {
            last();
            join(server);
        }
        let chans = || format!("{{\"chans\":[{}]}}\n", self.chans.join(","));
        let header = if self.timed {
            trace::clock_header()
        } else {
            chans()
        };
        trace::dump(dir, &header)
    }
}
