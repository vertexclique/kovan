//! D-5: the exit of a thread that retired a value without ever pinning, while every thread
//! ID is handed out, ended the process.
//!
//! In the code with the defect the retire reports the exhaustion as a panic the caller can
//! catch; the exit claims an ID again, inside a thread-local destructor, where a panic is
//! fatal. In the code without it neither needs an ID.

mod common;

use common::{Node, hand_out_every_id, in_a_process_of_its_own, is_child};
use kovan::retire;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// The scenario, in a process of its own (the parent test starts it).
#[test]
#[ignore = "run by the test below, in a process of its own"]
fn child_a_thread_that_retired_without_an_id_exits() {
    if !is_child() {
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
    in_a_process_of_its_own("child_a_thread_that_retired_without_an_id_exits");
}
