//! Every thread ID in use (65,536 of them), for the tests of what kovan and
//! the structures built on it do on a thread that has none: a `pin()` there
//! panics, and nothing else may. Every kovan crate's tests of that state
//! include this file, so they reach it one way.
//!
//! The IDs handed out for good stay handed out, so each case runs in a
//! process of its own: an ignored test, run by the test below it through
//! [`in_a_process_of_its_own`].

#![allow(dead_code)]

#[path = "thread_exit.rs"]
pub mod thread_exit;

use kovan::{Guard, RetiredNode, flush, pin, retire};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::Command;
use std::sync::{Mutex, mpsc};
use std::thread;
use thread_exit::{DEADLINE, after_exit};

/// The thread IDs kovan hands out (`MAX_PAGES * SLOTS_PER_PAGE`).
pub const MAX_IDS: usize = 65_536;

/// Set in the process a case runs in.
const CHILD: &str = "KOVAN_NO_ID_CHILD";

/// What `pin()` says when no thread ID is left.
pub const NO_ID: &str = "exceeded maximum thread count";

/// A value kovan reclaims and nothing looks at.
#[repr(C)]
struct Plain {
    retired: RetiredNode,
}

/// What a holder is told to do.
pub enum Tell {
    /// Retire a value and flush: the global epoch moves on.
    Advance,
    /// Enter a section and hold it.
    Pin,
    /// End the section it holds.
    Unpin,
    /// Run this, on the holder's thread and under its ID.
    Run(Box<dyn FnOnce() + Send>),
}

/// A thread that holds a thread ID (it pinned once) until [`Holder::end`].
pub struct Holder {
    tell: mpsc::Sender<Tell>,
    done: Mutex<mpsc::Receiver<()>>,
    thread: thread::JoinHandle<()>,
}

impl Holder {
    pub fn start() -> Self {
        let (tell, told) = mpsc::channel::<Tell>();
        let (did, done) = mpsc::channel::<()>();
        let thread = thread::spawn(move || {
            let mut held: Option<Guard> = None;
            drop(pin());
            did.send(()).expect("the test is gone");
            while let Ok(tell) = told.recv() {
                match tell {
                    Tell::Advance => {
                        let plain = Box::into_raw(Box::new(Plain {
                            retired: RetiredNode::new(),
                        }));
                        // SAFETY: never shared, a `RetiredNode` first, retired once.
                        unsafe { retire(plain) };
                        flush();
                    }
                    Tell::Pin => held = Some(pin()),
                    Tell::Unpin => held = None,
                    Tell::Run(work) => work(),
                }
                did.send(()).expect("the test is gone");
            }
            drop(held);
        });
        let holder = Self {
            tell,
            done: Mutex::new(done),
            thread,
        };
        holder.wait();
        holder
    }

    fn wait(&self) {
        self.done
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .recv_timeout(DEADLINE)
            .expect("a holder did not answer");
    }

    pub fn tell(&self, tell: Tell) {
        self.tell.send(tell).expect("the holder is gone");
        self.wait();
    }

    /// Runs `work` on the holder's thread, under its ID, and gives its answer.
    pub fn run<R: Send + 'static>(&self, work: impl FnOnce() -> R + Send + 'static) -> R {
        let (answer, answered) = mpsc::channel();
        self.tell(Tell::Run(Box::new(move || {
            let _ = answer.send(work());
        })));
        answered.recv().expect("the holder's work gave no answer")
    }

    /// Ends the thread: its exit gives its ID back.
    pub fn end(self) {
        drop(self.tell);
        self.thread.join().expect("a holder panicked");
    }
}

/// Hands out every thread ID: `held` of them (one at least) to holders, the
/// others for good, each by a section entered after its thread's exit and
/// never left, which "keeps the reservation and the ID for the rest of the
/// process" (`kovan::Guard`). Those sections reserve the epoch they entered
/// at, so the epoch is moved on before this returns: a value made from here
/// on is born after every one of them, and none of them holds it.
pub fn hand_out_every_id(held: usize) -> Vec<Holder> {
    let holders: Vec<Holder> = (0..held).map(|_| Holder::start()).collect();
    for _ in 0..MAX_IDS - held {
        after_exit(|| std::mem::forget(pin()));
    }
    holders[0].tell(Tell::Advance);
    holders
}

/// Runs `work` on a new thread, which holds no thread ID: its answer, or the
/// message of its panic.
pub fn with_no_id<R: Send + 'static>(
    work: impl FnOnce() -> R + Send + 'static,
) -> Result<R, String> {
    thread::spawn(move || catch_unwind(AssertUnwindSafe(work)).map_err(message))
        .join()
        .expect("the thread with no ID panicked outside its work")
}

/// Fails unless `said` is the panic of a `pin()` that found no thread ID.
pub fn assert_said_no_id<R>(said: Result<R, String>, what: &str) {
    match said {
        Ok(_) => panic!("{what} found a thread ID: not every ID is in use"),
        Err(said) => assert!(
            said.contains(NO_ID),
            "{what} panicked for another reason: {said}"
        ),
    }
}

/// Fails unless a `pin()` on a thread with no ID panics for want of one.
pub fn assert_no_id_left() {
    assert_said_no_id(with_no_id(|| drop(pin())), "a pin");
}

/// The message of a caught panic.
pub fn message(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}

/// Whether this process is the one a case runs in.
pub fn is_child() -> bool {
    std::env::var_os(CHILD).is_some()
}

/// Runs the ignored test `case` of this binary in a process of its own, and
/// fails unless that test ran there and passed.
pub fn in_a_process_of_its_own(case: &str) {
    let out = Command::new(std::env::current_exe().expect("the test's own path"))
        .args(["--exact", case, "--ignored", "--nocapture"])
        .env(CHILD, "1")
        .output()
        .expect("the process of the case did not start");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    let tail: Vec<&str> = stderr.lines().rev().take(12).collect();
    assert!(
        out.status.success() && stdout.contains("1 passed"),
        "the case ended with {:?} (a pass prints \"1 passed\": {}); the end of its stderr, last \
         line first: {:#?}",
        out.status,
        stdout.contains("1 passed"),
        tail
    );
}
