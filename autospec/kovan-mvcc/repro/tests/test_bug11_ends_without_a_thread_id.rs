//! D-11: a transaction that ends on a thread for which kovan has no thread ID left ends the
//! process, or stays registered for good.
//!
//! The first map operation of `commit` or of a drop panics there ("exceeded maximum thread
//! count"), as every use of kovan does, and a caller can catch that. But the transaction's own
//! maps (its buffer, its read set) are dropped on the way out, and that uses kovan too: a panic
//! while unwinding aborts the process. A transaction without such a map stays registered.

use kovan_mvcc::KovanMVCC;
use std::cell::RefCell;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::{Command, ExitStatus};
use std::thread;

/// Names the case of the child process.
const CHILD: &str = "KOVAN_MVCC_AUTOSPEC_D11_CHILD";

/// The thread IDs kovan can hand out (`MAX_PAGES * SLOTS_PER_PAGE`, `kovan/src/slot.rs`).
const MAX_IDS: usize = 65_536;

/// Runs its closure when the thread that holds it ends.
struct AtExit(Option<Box<dyn FnOnce()>>);

impl Drop for AtExit {
    fn drop(&mut self) {
        if let Some(run) = self.0.take() {
            run();
        }
    }
}

thread_local! {
    static AT_EXIT: RefCell<AtExit> = const { RefCell::new(AtExit(None)) };
}

/// Hands out `n` thread IDs for the rest of the process, without `n` threads. A section that
/// begins in a thread-local destructor after kovan's own exit and is never dropped "keeps the
/// reservation and the ID for the rest of the process" (`kovan::Guard`). Destructors run in the
/// reverse order of first use, so this one, used before kovan, runs after kovan's.
fn keep_ids(n: usize) {
    for _ in 0..n {
        let keep = || {
            AT_EXIT.with(|at| {
                at.borrow_mut().0 = Some(Box::new(|| std::mem::forget(kovan::pin())));
            });
            drop(kovan::pin());
        };
        thread::spawn(keep).join().expect("a thread ID was left");
    }
}

/// The scenario, in a process of its own (the tests below start it): a transaction begins here
/// and ends on another thread.
#[test]
#[ignore = "run by the tests below, in a process of its own"]
fn child_a_transaction_ends_on_another_thread() {
    let Ok(case) = std::env::var(CHILD) else {
        return;
    };
    let db = KovanMVCC::new();
    let mut txn = db.begin();
    if case != "reader" {
        txn.write("k", b"new".to_vec()).expect("buffered");
    }
    // This thread has one of the IDs. The control leaves one for the other thread.
    keep_ids(MAX_IDS - 1 - usize::from(case == "control"));
    let end = move || {
        let end = AssertUnwindSafe(|| match case.as_str() {
            "drop" => drop(txn),
            _ => drop(txn.commit().expect("no rival")),
        });
        catch_unwind(end).is_ok()
    };
    let returned = thread::spawn(end).join().expect("the panic was caught");
    eprintln!(
        "child: the call returned: {returned}, registered: {}",
        db.active_txns().len()
    );
}

/// How the child process of a case ended, and the end of what it wrote.
fn ended(case: &str) -> (ExitStatus, String) {
    let out = Command::new(std::env::current_exe().expect("the test's own path"))
        .args([
            "--exact",
            "child_a_transaction_ends_on_another_thread",
            "--ignored",
            "--nocapture",
        ])
        .env(CHILD, case)
        .env("RUST_BACKTRACE", "0")
        .output()
        .expect("the child process did not start");
    let wrote = String::from_utf8_lossy(&out.stderr);
    // The messages, without the frames of the backtrace that an abort prints.
    let told = |line: &&str| {
        ["panic", "exceeded", "child:"]
            .iter()
            .any(|w| line.contains(w))
            && !line.contains(" 0x")
    };
    let wrote: Vec<_> = wrote.lines().filter(told).collect();
    (out.status, wrote.join(" / "))
}

#[test]
fn a_commit_on_a_thread_without_an_id_does_not_end_the_process() {
    let (status, wrote) = ended("commit");
    assert!(status.success(), "the process ended with {status}: {wrote}");
}

#[test]
fn a_drop_on_a_thread_without_an_id_does_not_end_the_process() {
    let (status, wrote) = ended("drop");
    assert!(status.success(), "the process ended with {status}: {wrote}");
}

/// It wrote nothing, so it has no map of its own to drop.
#[test]
fn a_reader_that_ends_on_a_thread_without_an_id_is_unregistered() {
    let (status, wrote) = ended("reader");
    assert!(status.success(), "the process ended with {status}: {wrote}");
    assert!(
        wrote.contains("registered: 0"),
        "no transaction is open, and no watermark passes the one that ended: {wrote}"
    );
}

/// The same with one thread ID left for the other thread.
#[test]
fn control_11_a_commit_on_a_thread_with_the_last_id_goes_through() {
    let (status, wrote) = ended("control");
    assert!(status.success(), "the process ended with {status}: {wrote}");
    assert!(
        wrote.contains("the call returned: true, registered: 0"),
        "{wrote}"
    );
}
