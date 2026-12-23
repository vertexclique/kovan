//! D-5: the exit of a thread that retired a value without ever pinning, while every thread
//! ID is handed out, aborts the process.
//!
//! The retire itself reports the exhaustion as a panic the caller can catch
//! (`kovan/src/slot.rs`, `alloc_tid`); the exit claims an ID again, inside a thread-local
//! destructor, where a panic is fatal.

mod common;

use common::{Node, hand_out_every_id};
use kovan::retire;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

const CHILD: &str = "KOVAN_AUTOSPEC_D5_CHILD";

/// The scenario, in a process of its own (the parent test starts it).
#[test]
#[ignore = "run by the test below, in a process of its own"]
fn child_a_thread_that_retired_without_an_id_exits() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let _holders = hand_out_every_id(1);
    std::thread::spawn(|| {
        let node = Node::boxed(&Arc::new(AtomicBool::new(false)));
        // SAFETY: the value was never shared, has a `RetiredNode` first, is retired once.
        let retired = catch_unwind(AssertUnwindSafe(|| unsafe { retire(node) }));
        eprintln!(
            "child: the retire panicked and was caught: {}",
            retired.is_err()
        );
        // The thread ends here: its exit runs.
    })
    .join()
    .expect("the thread panicked outside its exit");
    eprintln!("child: the thread exited and the process goes on");
}

#[test]
fn the_exit_of_a_thread_that_retired_without_an_id_does_not_end_the_process() {
    let out = Command::new(std::env::current_exe().expect("the test's own path"))
        .args([
            "--exact",
            "child_a_thread_that_retired_without_an_id_exits",
            "--ignored",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .expect("the child process did not start");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let tail: Vec<&str> = stderr.lines().rev().take(8).collect();
    assert!(
        out.status.success(),
        "the process ended with {:?}; the end of its stderr, last line first: {:#?}",
        out.status,
        tail
    );
}
