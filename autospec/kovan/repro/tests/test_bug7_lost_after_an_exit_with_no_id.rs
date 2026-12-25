//! D-7: a thread exits with every thread ID handed out, and a destructor that exit runs gets
//! an ID that came back meanwhile. What the thread retired after its exit was never freed.
//!
//! `CHANGELOG.md`, 0.2.1: "a value retired in a thread-local destructor that runs after the
//! thread's exit is freed". The defect was in the first form of the fix of D-5 alone, which
//! was never released: in the code before that fix the exit ends the process here (D-5).

mod common;

use common::{
    Holders, Node, after_exit, cell, hand_out_every_id, in_a_process_of_its_own, is_child,
    replace_retire_flush,
};
use kovan::{RetiredNode, retire};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// A value whose destructor gives thread IDs back and then retires `retires` values of its
/// own: as many as fill a batch, whose submission advances the epoch, for which a thread
/// with no ID claims one.
#[repr(C)]
struct GivesIdsBack {
    retired: RetiredNode,
    holders: Option<Holders>,
    retires: usize,
    ran: Arc<AtomicBool>,
}

impl Drop for GivesIdsBack {
    fn drop(&mut self) {
        if let Some(holders) = self.holders.take() {
            holders.release();
        }
        for _ in 0..self.retires {
            let value = Node::boxed(&Arc::new(AtomicBool::new(false)));
            // SAFETY: never shared, a `RetiredNode` first, retired once.
            unsafe { retire(value) };
        }
        self.ran.store(true, Ordering::SeqCst);
    }
}

/// Whether a value retired after such an exit is freed once other threads have retired and
/// flushed and nothing of its thread is left to run.
fn freed_in_the_end(retires: usize) -> bool {
    let holders = hand_out_every_id(2);
    let (ran, freed) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let ran_in_exit = after_exit(
        {
            let ran = ran.clone();
            move || {
                let value = Box::into_raw(Box::new(GivesIdsBack {
                    retired: RetiredNode::new(),
                    holders: Some(holders),
                    retires,
                    ran,
                }));
                // SAFETY: never shared, a `RetiredNode` first, retired once.
                unsafe { retire(value) };
                None
            }
        },
        {
            let freed = freed.clone();
            move |_| {
                let ran_in_exit = ran.load(Ordering::SeqCst);
                // SAFETY: never shared, a `RetiredNode` first, retired once.
                unsafe { retire(Node::boxed(&freed)) };
                ran_in_exit
            }
        },
    );
    assert!(
        ran_in_exit,
        "the exit did not run the destructor: the case was not reached"
    );
    for _ in 0..4 {
        replace_retire_flush(&cell().0);
    }
    freed.load(Ordering::SeqCst)
}

#[test]
#[ignore = "run by the test below, in a process of its own"]
fn child_a_destructor_of_the_exit_gets_an_id() {
    if !is_child() {
        return;
    }
    assert!(
        freed_in_the_end(64),
        "what the thread retired after its exit was never freed"
    );
}

#[test]
fn what_a_thread_retires_after_an_exit_with_no_id_is_freed() {
    in_a_process_of_its_own("child_a_destructor_of_the_exit_gets_an_id");
}

#[test]
#[ignore = "run by the test below, in a process of its own"]
fn child_a_destructor_of_the_exit_needs_no_id() {
    if !is_child() {
        return;
    }
    assert!(
        freed_in_the_end(0),
        "what the thread retired after its exit was never freed"
    );
}

/// The control: the same with a destructor that gives the IDs back and claims none.
#[test]
fn control_with_a_destructor_that_claims_no_id() {
    in_a_process_of_its_own("child_a_destructor_of_the_exit_needs_no_id");
}
