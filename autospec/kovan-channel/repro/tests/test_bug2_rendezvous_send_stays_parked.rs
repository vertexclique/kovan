//! CH-2: a send on `bounded(0)` stays parked after its value was taken.
//!
//! Real threads and the crate as it is built for release. The schedule needs a receive that
//! stops between two adjacent instructions: it has given the slot back and has not yet counted
//! the value as taken. A scheduler can stop a thread there, and hardly ever does
//! (`stress_bug2_rendezvous_on_real_threads.rs`), so this test does it: it runs a thread one
//! instruction at a time, with the trap flag of x86-64, and looks at the channel through the
//! public API after each. Every run takes the same schedule.

#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use kovan_channel::bounded;
use std::arch::asm;
use std::cell::Cell;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Once, mpsc};
use std::time::{Duration, Instant};
use std::{fs, mem, ptr, thread};

/// How long a send may take to return once its value was taken: it should take microseconds.
const LIMIT: Duration = Duration::from_secs(5);

const TRAP_FLAG: i64 = 0x100;

/// What a stepped thread does next: it waits in the handler of its trap, runs one
/// instruction, or runs on by itself.
const STOPPED: i32 = 0;
const STEP: i32 = 1;
const FREE: i32 = 2;

/// A thread this test started. Its fields are set by the thread and leaked with it.
#[derive(Default)]
struct Thread {
    id: AtomicI32,
    next: AtomicI32,
}

thread_local! {
    static THIS: Cell<*const Thread> = const { Cell::new(ptr::null()) };
}

/// SIGTRAP, after each instruction of a stepped thread.
extern "C" fn trapped(_: i32, _: *mut libc::siginfo_t, context: *mut libc::c_void) {
    // SAFETY: a stepped thread sets it, to a leaked value, before its first trap.
    let next = unsafe { &(*THIS.get()).next };
    next.store(STOPPED, Ordering::SeqCst);
    while next.load(Ordering::SeqCst) == STOPPED {
        // SAFETY: a plain system call.
        unsafe { libc::sched_yield() };
    }
    if next.load(Ordering::SeqCst) == FREE {
        // SAFETY: the context of this thread, which the kernel hands to the handler.
        let context = unsafe { &mut *context.cast::<libc::ucontext_t>() };
        context.uc_mcontext.gregs[libc::REG_EFL as usize] &= !TRAP_FLAG;
    }
}

impl Thread {
    fn start(stepped: bool, work: impl FnOnce() + Send + 'static) -> &'static Self {
        static HANDLER: Once = Once::new();
        HANDLER.call_once(|| {
            // SAFETY: a handler of the three-argument form, installed before any trap.
            unsafe {
                let mut action: libc::sigaction = mem::zeroed();
                action.sa_sigaction = trapped as *const () as usize;
                action.sa_flags = libc::SA_SIGINFO;
                assert_eq!(libc::sigaction(libc::SIGTRAP, &action, ptr::null_mut()), 0);
            }
        });
        let this: &'static Self = Box::leak(Box::default());
        this.next.store(STEP, Ordering::SeqCst);
        thread::spawn(move || {
            THIS.set(this);
            // SAFETY: a plain system call.
            this.id.store(unsafe { libc::gettid() }, Ordering::SeqCst);
            if stepped {
                // SAFETY: this thread traps after each instruction from here on, and `trapped`
                // handles it.
                unsafe { asm!("pushfq", "or qword ptr [rsp], 0x100", "popfq") };
            }
            work();
        });
        wait("the thread to start", || {
            this.id.load(Ordering::SeqCst) != 0
        });
        this
    }

    /// Runs the thread until `there`, asked after each of its instructions, and leaves it
    /// stopped at that one.
    fn step_until(&self, there: impl Fn() -> bool) {
        loop {
            wait("an instruction to end", || {
                self.next.load(Ordering::SeqCst) == STOPPED
            });
            if there() {
                return;
            }
            self.next.store(STEP, Ordering::SeqCst);
        }
    }

    /// Lets a stopped thread run on by itself, until it is parked or has ended.
    fn run_on(&self) {
        self.next.store(FREE, Ordering::SeqCst);
        self.settle();
    }

    /// Waits until the thread is parked or has ended.
    fn settle(&self) {
        let stat = format!("/proc/self/task/{}/stat", self.id.load(Ordering::SeqCst));
        wait("the thread to park or to end", || {
            // The state is the letter after the name, which is in parentheses.
            fs::read_to_string(&stat).map_or(true, |stat| {
                stat.rsplit(") ")
                    .next()
                    .is_some_and(|rest| rest.starts_with('S'))
            })
        });
    }
}

fn wait(what: &str, done: impl Fn() -> bool) {
    let limit = Instant::now() + 4 * LIMIT;
    while !done() {
        assert!(Instant::now() < limit, "the schedule waited for {what}");
        thread::yield_now();
    }
}

/// Two senders send one value each, and one or both values are taken: the senders whose send
/// returned. `in_order`: the senders wait in the order of their values.
fn sends_that_return(in_order: bool, receives: usize) -> Vec<u32> {
    let (tx, rx) = bounded::<u32>(0);
    let (returned, returns) = mpsc::channel();
    let send = |value| {
        let (tx, returned) = (tx.clone(), returned.clone());
        move || {
            tx.send(value);
            let _ = returned.send(value);
        }
    };

    // Sender 1 sends value 1 and stops with the value in the channel.
    let one = Thread::start(true, send(1));
    one.step_until(|| !rx.is_empty());
    if in_order {
        one.run_on();
    }
    // A receive takes value 1 and stops once the slot is given back: value 1 is not counted.
    let (took, takes) = mpsc::channel();
    let receive = Thread::start(true, {
        let rx = rx.clone();
        move || took.send(rx.try_recv()).unwrap()
    });
    receive.step_until(|| !tx.is_full());
    // Sender 2 sends value 2, finds it not taken and waits.
    let two = Thread::start(false, send(2));
    two.settle();
    assert!(tx.is_full() && !rx.is_empty(), "sender 2 has not sent");
    // Sender 1 goes on, finds value 1 not counted and waits: behind sender 2 on the list.
    if !in_order {
        one.run_on();
    }
    // The receive counts value 1 and wakes the first on the list. Sender 2, woken for value 1,
    // finds value 2 not taken and waits again: behind sender 1 now.
    receive.run_on();
    assert_eq!(takes.recv(), Ok(Some(1)));
    two.settle();
    if receives == 2 {
        // The next receive counts value 2 and wakes the first on the list.
        assert_eq!(rx.try_recv(), Some(2));
    }

    let mut senders: Vec<u32> = (0..receives)
        .map_while(|_| returns.recv_timeout(LIMIT).ok())
        .collect();
    senders.sort_unstable();
    senders
}

#[test]
fn a_rendezvous_send_returns_once_its_value_is_taken() {
    assert_eq!(
        sends_that_return(false, 1),
        [1],
        "value 1 was taken {LIMIT:?} ago: these are the senders whose send returned"
    );
}

#[test]
fn every_rendezvous_send_returns_once_every_value_is_taken() {
    assert_eq!(
        sends_that_return(false, 2),
        [1, 2],
        "both values were taken {LIMIT:?} ago: these are the senders whose send returned"
    );
}

/// Control: the same stops, and the senders wait in the order of their values.
#[test]
fn control_sends_that_wait_in_the_order_of_their_values_return() {
    assert_eq!(sends_that_return(true, 1), [1]);
    assert_eq!(sends_that_return(true, 2), [1, 2]);
}
