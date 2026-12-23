//! Every thread ID in use (65,536 of them): a `pin()` on a thread that has
//! none panics and leaves the thread as it was, and a retire, a flush and a
//! thread's exit do their work without one. Each case runs in a process of
//! its own, since the IDs it hands out for good stay handed out.

#![cfg(not(miri))] // 65,536 threads a case, and a process of its own

#[cfg(not(feature = "std"))]
#[path = "support/local.rs"]
mod local;

#[path = "support/thread_exit.rs"]
mod thread_exit;

use kovan::{Atomic, Guard, RetiredNode, Shared, flush, pin, retire};
use std::panic::catch_unwind;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use thread_exit::{DEADLINE, after_exit, after_exit_keeping};

/// The thread IDs kovan hands out (`MAX_PAGES * SLOTS_PER_PAGE`).
const MAX_IDS: usize = 65_536;

/// Set in the process a case runs in.
const CHILD: &str = "KOVAN_ID_EXHAUSTION_CHILD";

/// A value kovan reclaims, whose drop is counted outside its memory.
#[repr(C)]
struct Node {
    retired: RetiredNode,
    drops: Arc<AtomicUsize>,
}

impl Node {
    fn boxed(drops: &Arc<AtomicUsize>) -> *mut Self {
        Box::into_raw(Box::new(Self {
            retired: RetiredNode::new(),
            drops: drops.clone(),
        }))
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn counter() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

fn count(drops: &Arc<AtomicUsize>) -> usize {
    drops.load(Ordering::SeqCst)
}

/// Retires `n` values made here, each counted by `drops` when it is freed.
fn retire_new(n: usize, drops: &Arc<AtomicUsize>) {
    for _ in 0..n {
        // SAFETY: never shared, a `RetiredNode` first, retired once.
        unsafe { retire(Node::boxed(drops)) };
    }
}

/// What a holder is told to do.
enum Tell {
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
struct Holder {
    tell: mpsc::Sender<Tell>,
    done: Mutex<mpsc::Receiver<()>>,
    thread: thread::JoinHandle<()>,
}

impl Holder {
    fn start() -> Self {
        let (tell, told) = mpsc::channel::<Tell>();
        let (did, done) = mpsc::channel::<()>();
        let thread = thread::spawn(move || {
            let mut held: Option<Guard> = None;
            drop(pin());
            did.send(()).expect("the test is gone");
            while let Ok(tell) = told.recv() {
                match tell {
                    Tell::Advance => {
                        retire_new(1, &counter());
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

    fn tell(&self, tell: Tell) {
        self.tell.send(tell).expect("the holder is gone");
        self.wait();
    }

    /// Ends the thread: its exit gives its ID back.
    fn end(self) {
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
fn hand_out_every_id(held: usize) -> Vec<Holder> {
    let holders: Vec<Holder> = (0..held).map(|_| Holder::start()).collect();
    for _ in 0..MAX_IDS - held {
        after_exit(|| std::mem::forget(pin()));
    }
    holders[0].tell(Tell::Advance);
    holders
}

/// Fails unless a `pin()` on a thread with no ID panics for want of one.
fn assert_no_id_left() {
    let said = thread::spawn(|| catch_unwind(|| drop(pin())).err().map(message))
        .join()
        .expect("the thread that looks for an ID panicked outside its pin");
    let said = said.expect("a pin found a thread ID: not every ID is in use");
    assert!(
        said.contains("exceeded maximum thread count"),
        "the pin panicked for another reason: {said}"
    );
}

/// The message of a caught panic.
fn message(panic: Box<dyn std::any::Any + Send>) -> String {
    panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default()
}

/// Whether this process is the one a case runs in.
fn is_child() -> bool {
    std::env::var_os(CHILD).is_some()
}

/// Runs the ignored test `case` of this binary in a process of its own, and
/// fails unless that test ran there and passed.
fn in_a_process_of_its_own(case: &str) {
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

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_pin_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(2);
    let drops = counter();
    let atomic = Arc::new(Atomic::new(Node::boxed(&drops)));

    // This thread has no ID and none is left: each pin panics.
    for _ in 0..3 {
        let said = message(catch_unwind(|| drop(pin())).expect_err("an ID was left"));
        assert!(
            said.contains("exceeded maximum thread count"),
            "another panic: {said}"
        );
    }

    // Two IDs come back: one for this thread, one for the thread that retires.
    holders.into_iter().for_each(Holder::end);

    let outer = pin();
    let inner = pin();
    let _shared = atomic.load(Ordering::SeqCst, &outer);
    replace_retire_flush(&atomic, Node::boxed(&counter()));
    assert_eq!(
        count(&drops),
        0,
        "the value was freed while the guard that loaded it was live"
    );
    drop(inner);
    assert_eq!(count(&drops), 0, "a nested guard's drop ended the section");
    drop(outer);
    assert_eq!(
        count(&drops),
        1,
        "the value outlived the section that held it"
    );
    replace_retire_flush(&atomic, std::ptr::null_mut());
}

/// D-1: a `pin()` that panicked for want of a thread ID, the panic caught,
/// left the thread's pin count raised, and every later guard of the thread
/// reserved nothing.
#[test]
fn a_pin_that_found_no_id_leaves_the_thread_as_it_was() {
    in_a_process_of_its_own("case_a_pin_with_no_id_left");
}

/// On a thread of its own: puts `new` where `atomic` points, retires what it
/// replaced and flushes. When this returns the replaced value is freed
/// unless a reservation holds it.
fn replace_retire_flush(atomic: &Arc<Atomic<Node>>, new: *mut Node) {
    let atomic = atomic.clone();
    let new = new as usize;
    thread::spawn(move || {
        let guard = pin();
        // SAFETY: null, or a live box of a `Node`.
        let new = unsafe { Shared::from_raw(new as *mut Node) };
        let old = atomic.swap(new, Ordering::SeqCst, &guard);
        // SAFETY: unlinked by the swap, a `RetiredNode` first, retired once.
        unsafe { retire(old.as_raw()) };
        drop(guard);
        flush();
    })
    .join()
    .expect("the thread that retires panicked");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_retire_and_a_flush_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    let drops = counter();

    // This thread never pinned: it has no ID, and none is left.
    retire_new(1, &drops);
    flush();
    assert_eq!(
        count(&drops),
        1,
        "flush returned and the thread still holds the value it retired"
    );

    // Past the sizes at which a retire submits its batch and moves the epoch.
    retire_new(1000, &drops);
    flush();
    assert_eq!(
        count(&drops),
        1001,
        "values retired with no ID were not freed"
    );
    flush();
    assert_no_id_left();

    // An ID is back: the thread takes it when it next looks for one.
    holders.into_iter().for_each(Holder::end);
    retire_new(1, &drops);
    flush();
    assert_eq!(count(&drops), 1002);
    drop(pin());
}

/// D-4: a retire and a flush on a thread with no ID panicked when none was
/// left, and the flush left the thread's later flushes doing nothing.
#[test]
fn a_retire_and_a_flush_need_no_thread_id() {
    in_a_process_of_its_own("case_a_retire_and_a_flush_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_thread_exits_with_no_id_left() {
    if !is_child() {
        return;
    }
    let _holders = hand_out_every_id(1);
    assert_no_id_left();
    let drops = counter();
    let retired = drops.clone();
    // Fewer values than a batch holds: the thread's exit is what submits them.
    thread::spawn(move || retire_new(3, &retired))
        .join()
        .expect("the thread panicked");
    assert_eq!(
        count(&drops),
        3,
        "the exit left what the thread had retired"
    );
}

/// D-5: the exit of a thread that had retired without an ID claimed one in a
/// thread-local destructor, and with none left ended the process.
#[test]
fn a_thread_that_retired_exits_with_no_id_left() {
    in_a_process_of_its_own("case_a_thread_exits_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_retire_after_the_exit_with_no_id_left() {
    if !is_child() {
        return;
    }
    // One ID is left once the holder ends: the thread below pins with it,
    // its exit gives it back, and a holder started after that exit takes it.
    hand_out_every_id(1).into_iter().for_each(Holder::end);
    let freed = after_exit(|| {
        let holder = Holder::start();
        assert_no_id_left();
        let drops = counter();
        retire_new(1, &drops);
        let freed = count(&drops);
        holder.end();
        freed
    });
    assert_eq!(
        freed, 1,
        "a retire after the thread's exit left its value held"
    );
}

/// D-5, after the exit: a retire from a thread-local destructor that runs
/// after kovan's own claimed an ID for the exit of its own it runs, and with
/// none left ended the process.
#[test]
fn a_retire_after_the_exit_needs_no_thread_id() {
    in_a_process_of_its_own("case_a_retire_after_the_exit_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_births_follow_the_epoch_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(2);
    assert_no_id_left();
    let (reader, mover) = (&holders[0], &holders[1]);

    // A retire that submits its batch: 64 values a batch, never a flush.
    thread::scope(|s| {
        s.spawn(|| {
            let (old, new) = (counter(), counter());
            let born_before: Vec<*mut Node> = (0..64).map(|_| Node::boxed(&old)).collect();
            reader.tell(Tell::Pin);
            mover.tell(Tell::Advance);
            for node in born_before {
                // SAFETY: never shared, a `RetiredNode` first, retired once.
                unsafe { retire(node) };
            }
            assert_eq!(
                count(&old),
                0,
                "freed under a section that began after they were born"
            );
            retire_new(64, &new);
            assert_eq!(
                (count(&new), count(&old)),
                (64, 0),
                "values born after a section's epoch were held by it (freed: new, old)"
            );
            reader.tell(Tell::Unpin);
            assert_eq!(count(&old), 64, "the section's end left what it held");
        });
    });

    // A flush, with the retires before it at counts that move no epoch.
    thread::scope(|s| {
        s.spawn(|| {
            let (old, new) = (counter(), counter());
            retire_new(1, &counter());
            flush();
            let born_before = Node::boxed(&old);
            reader.tell(Tell::Pin);
            mover.tell(Tell::Advance);
            // SAFETY: never shared, a `RetiredNode` first, retired once.
            unsafe { retire(born_before) };
            flush();
            assert_eq!(
                count(&old),
                0,
                "freed under a section that began after it was born"
            );
            retire_new(1, &new);
            flush();
            assert_eq!(
                (count(&new), count(&old)),
                (1, 0),
                "a value born after a section's epoch was held by it (freed: new, old)"
            );
            reader.tell(Tell::Unpin);
            assert_eq!(count(&old), 1, "the section's end left what it held");
        });
    });
    assert_no_id_left();
}

/// A thread with no ID does not advance the epoch (an advance helps first,
/// in slots of its own), yet what it allocates is stamped with the epoch the
/// other threads have reached: a section does not hold the values such a
/// thread makes after the section's epoch has passed.
#[test]
fn a_thread_with_no_id_stamps_births_with_the_epoch_others_reached() {
    in_a_process_of_its_own("case_births_follow_the_epoch_with_no_id_left");
}

/// A value whose destructor ends a holder, whose exit gives its ID back,
/// then retires `retires` values, and pins when told to: with a guard it
/// drops, or one it never drops.
#[repr(C)]
struct GivesAnIdBack {
    retired: RetiredNode,
    holder: Option<Holder>,
    retires: usize,
    pins: bool,
    forgets: bool,
    drops: Arc<AtomicUsize>,
}

impl Drop for GivesAnIdBack {
    fn drop(&mut self) {
        if let Some(holder) = self.holder.take() {
            holder.end();
        }
        retire_new(self.retires, &self.drops);
        if self.pins {
            drop(pin());
        }
        if self.forgets {
            std::mem::forget(pin());
        }
    }
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_an_id_comes_back_during_the_exit_of_a_thread_with_none() {
    if !is_child() {
        return;
    }
    let mut holders = hand_out_every_id(2);
    // 64 values fill a batch, whose placement advances the epoch, which
    // claims the ID that came back; 200 claim it and go on retiring; with 0
    // and 63 nothing claims it, unless the destructor pins.
    let cases = [
        (64, false),
        (200, false),
        (0, false),
        (63, false),
        (0, true),
        (64, true),
    ];
    for (retires, pins) in cases {
        assert_no_id_left();
        let holder = holders.pop().expect("a holder is left");
        let (inside, after) = (counter(), counter());
        let (i, a) = (inside.clone(), after.clone());
        let freed_at_once = after_exit_keeping(
            move || {
                // No pin: the thread has no ID, and its exit is what frees
                // this value, running its destructor there.
                let value = Box::into_raw(Box::new(GivesAnIdBack {
                    retired: RetiredNode::new(),
                    holder: Some(holder),
                    retires,
                    pins,
                    forgets: false,
                    drops: i,
                }));
                // SAFETY: never shared, a `RetiredNode` first, retired once.
                unsafe { retire(value) };
                None
            },
            move |_| {
                retire_new(1, &a);
                count(&a)
            },
        );
        assert_eq!(
            count(&inside),
            retires,
            "the exit left what its destructor retired ({retires} retires, pins: {pins})"
        );
        assert_eq!(
            freed_at_once, 1,
            "a retire after the exit was left in a batch nothing submits ({retires} retires, \
             pins: {pins})"
        );
        // The ID that came back is free again: the exit gave it back.
        holders.push(Holder::start());
    }
}

/// With every ID in use a thread with no ID exits, and a destructor its
/// exit runs gets an ID that came back meanwhile (for the advance of its
/// 64th retire, or for a pin). The exit gives that ID back and is over:
/// what the thread retires in a later thread-local destructor is freed.
///
/// Before the fix the claim inside the exit marked the thread as owing an
/// exit that nothing ran, and its later retires stayed in a batch for good.
#[test]
fn an_id_claimed_inside_the_exit_is_given_back_by_it() {
    in_a_process_of_its_own("case_an_id_comes_back_during_the_exit_of_a_thread_with_none");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_guard_forgotten_inside_the_exit_of_a_thread_with_no_id() {
    if !is_child() {
        return;
    }
    let mut holders = hand_out_every_id(3);
    assert_no_id_left();
    let gives_back = holders.pop().expect("three holders");
    let worker = holders.pop().expect("three holders");
    let drops = counter();
    let atomic = Arc::new(Atomic::new(Node::boxed(&drops)));
    let (a, d) = (atomic.clone(), drops.clone());
    let under_guard = after_exit_keeping(
        move || {
            let value = Box::into_raw(Box::new(GivesAnIdBack {
                retired: RetiredNode::new(),
                holder: Some(gives_back),
                retires: 0,
                pins: false,
                forgets: true,
                drops: counter(),
            }));
            // SAFETY: never shared, a `RetiredNode` first, retired once. The
            // exit of this thread, which has no ID, frees it.
            unsafe { retire(value) };
            None
        },
        move |_| {
            // Nested under the guard the exit's destructor never dropped.
            let guard = pin();
            let _shared = a.load(Ordering::SeqCst, &guard);
            let replaced = a.clone();
            worker.tell(Tell::Run(Box::new(move || {
                let guard = pin();
                // SAFETY: a live box of a `Node`.
                let new = unsafe { Shared::from_raw(Node::boxed(&counter())) };
                let old = replaced.swap(new, Ordering::SeqCst, &guard);
                // SAFETY: unlinked by the swap, a `RetiredNode` first,
                // retired once.
                unsafe { retire(old.as_raw()) };
                drop(guard);
                flush();
            })));
            let under_guard = count(&d);
            drop(guard);
            under_guard
        },
    );
    assert_eq!(
        under_guard, 0,
        "the value was freed while the guard that loaded it was live"
    );
}

/// With every ID in use a thread with no ID exits, and a destructor its
/// exit runs pins with an ID that came back meanwhile and never drops the
/// guard. The exit keeps that section and its ID: a pin in a later
/// thread-local destructor, nested under the guard, protects what it loads.
///
/// Before the fix the exit left the slot under the guard and gave the ID
/// back with the count of guards at 1.
#[test]
fn a_guard_forgotten_inside_the_exit_of_a_thread_with_no_id_keeps_its_section() {
    in_a_process_of_its_own("case_a_guard_forgotten_inside_the_exit_of_a_thread_with_no_id");
}
