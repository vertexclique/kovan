//! STM-2: nothing in a commit catches a panic that leaves the retire of a node it replaced
//! (`transaction.rs`, `Write::commit`). The variable being published and every one after it stay
//! locked for good: no later transaction on them commits.
//!
//! Two ways lead there. A destructor that panics does where kovan is built without its `std`
//! feature, which is what catches the panics of destructors: that build is
//! `../std_free/run.sh`, and it runs the first test of this file as well. With `std` kovan
//! catches them, and the first test passes. The second test is the other way, in the build as it
//! is today: a retire that needs a thread ID when none is left. It takes the state after a
//! caught panic of a first `pin()` that entry 1 of `autospec/kovan/confirmed-bugs.md` describes.
//!
//! What a caller can expect: a transaction happens as a whole or not at all, and one that
//! failed does not stop those that come after it.

mod common;

use common::{DEADLINE, PATIENCE, SLOTS, hand_out_every_id, replace_all, serial, within};
use kovan_stm::{Stm, TVar};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, mpsc};
use std::thread;

static STM: Stm = Stm::new();

/// How many of `slots` a transaction can still read, and how many of those hold `value`.
fn readable<V: Clone + PartialEq + Send + Sync + 'static>(
    slots: &[TVar<V>],
    value: &V,
) -> (usize, usize) {
    let mut patience = PATIENCE / 4;
    let mut read = 0;
    let mut stored = 0;
    for slot in slots {
        match within(patience, &STM, |tx| tx.load(slot)) {
            Ok(v) => {
                read += 1;
                stored += usize::from(v == *value);
            }
            // One wait is enough to know; the others are asked a few times each.
            Err(_) => patience = std::time::Duration::ZERO,
        }
    }
    (read, stored)
}

/// A value whose destructor panics once, when it is told to.
#[derive(Clone, PartialEq)]
struct Fragile(bool);

static BREAKS: AtomicBool = AtomicBool::new(false);

impl Drop for Fragile {
    fn drop(&mut self) {
        if self.0 && BREAKS.swap(false, Ordering::SeqCst) {
            panic!("a destructor panicked");
        }
    }
}

static TABLE: LazyLock<Vec<TVar<Fragile>>> =
    LazyLock::new(|| (0..SLOTS).map(|_| STM.tvar(Fragile(false))).collect());

#[test]
fn a_destructor_that_panics_in_a_commit_leaves_no_lock_behind() {
    let _serial = serial();
    LazyLock::force(&TABLE);
    BREAKS.store(true, Ordering::SeqCst);
    let ended = replace_all(&STM, &TABLE, |_| Fragile(true), |_| Fragile(false)).join();
    assert!(!BREAKS.load(Ordering::SeqCst), "no destructor ran");
    let (read, _) = readable(&TABLE, &Fragile(false));
    println!(
        "the transaction {}; {read} of {SLOTS} variables can still be read",
        if ended.is_ok() {
            "returned"
        } else {
            "panicked"
        }
    );
    assert_eq!(read, SLOTS, "variables a transaction can still read");
}

const CHILD: &str = "KOVAN_STM_AUTOSPEC_CHILD";

/// The scenario, in a process of its own (the test below starts it).
#[test]
#[ignore = "run by the test below, in a process of its own"]
fn child_a_commit_finds_no_thread_id() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let holder = hand_out_every_id();
    let x = Arc::new(STM.tvar(0));
    let (tried_tx, tried_rx) = mpsc::channel();
    let (end_tx, end_rx) = mpsc::channel::<()>();
    let committer = {
        let x = x.clone();
        thread::spawn(move || {
            // The thread's first pin finds no ID; the caller catches the panic and tries again.
            for _ in 0..2 {
                let ended = catch_unwind(AssertUnwindSafe(|| {
                    STM.atomically(|tx| tx.store(&x, 1));
                }));
                println!("child: the transaction panicked: {}", ended.is_err());
            }
            let _ = tried_tx.send(());
            // The exit of this thread claims an ID, for the node it retired: not before one is
            // free.
            let _ = end_rx.recv();
        })
    };
    tried_rx.recv_timeout(DEADLINE).expect("nothing was tried");
    holder.release();
    drop(end_tx);
    committer.join().expect("the committing thread panicked");
    // The ID is free again, for this thread.
    let read = within(PATIENCE, &STM, |tx| tx.load(&x));
    println!(
        "child: a later transaction read the variable: {}",
        read.is_ok()
    );
}

#[test]
fn a_commit_that_finds_no_thread_id_leaves_no_lock_behind() {
    let _serial = serial();
    let child = Command::new(std::env::current_exe().expect("the test's own path"))
        .args([
            "--exact",
            "child_a_commit_finds_no_thread_id",
            "--ignored",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .expect("the child process did not start");
    let out = String::from_utf8_lossy(&child.stdout);
    out.lines()
        .filter(|l| l.starts_with("child: "))
        .for_each(|l| println!("{l}"));
    assert!(
        child.status.success(),
        "the child ended with {:?}",
        child.status
    );
    assert!(
        out.contains("child: a later transaction read the variable: true"),
        "the variable stays locked for good"
    );
}
