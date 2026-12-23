//! D-4: a `flush()` that panicked for want of a thread ID, and whose caller caught the
//! panic, leaves the thread's later flushes doing nothing.
//!
//! `kovan::flush`: "it returns holding no retired node".

mod common;

use common::{Node, hand_out_every_id, message};
use kovan::{flush, retire};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn a_flush_after_a_caught_id_panic_frees_what_the_thread_retired() {
    let holders = hand_out_every_id(1);
    let freed = Arc::new(AtomicBool::new(false));

    // This thread never pinned. Its first retire claims an ID to advance the epoch, and so
    // does its flush: both panic, the value stays in the thread's batch.
    let node = Node::boxed(&freed);
    // SAFETY: the value was never shared, has a `RetiredNode` first, is retired once.
    let retired = catch_unwind(AssertUnwindSafe(|| unsafe { retire(node) }));
    let flushed = catch_unwind(flush);
    let said: Vec<String> = [retired.err(), flushed.err()]
        .into_iter()
        .map(|p| p.map(message).unwrap_or_else(|| "returned".into()))
        .collect();
    assert!(
        said[1].contains("exceeded maximum thread count"),
        "the flush did not panic for want of an ID: retire {:?}, flush {:?}",
        said[0],
        said[1]
    );

    // An ID is free again.
    holders.release();

    flush();
    flush();
    assert!(
        freed.load(Ordering::SeqCst),
        "flush returned and the thread still holds the value it retired"
    );
}
