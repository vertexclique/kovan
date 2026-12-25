//! D-4: a `flush()` with every thread ID handed out panicked, and once its caller had caught
//! the panic the thread's later flushes did nothing.
//!
//! `kovan::flush`: "it returns holding no retired node".

mod common;

use common::{Node, hand_out_every_id};
use kovan::{flush, retire};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn a_flush_after_a_caught_id_panic_frees_what_the_thread_retired() {
    let holders = hand_out_every_id(1);
    let freed = Arc::new(AtomicBool::new(false));

    // This thread never pinned, and its first retire and its flush find no ID. In the code
    // with the defect both panic there and the value stays in the thread's batch; in the
    // code without it both return.
    let node = Node::boxed(&freed);
    // SAFETY: the value was never shared, has a `RetiredNode` first, is retired once.
    let retired = catch_unwind(AssertUnwindSafe(|| unsafe { retire(node) }));
    let flushed = catch_unwind(flush);
    eprintln!(
        "with no ID left the retire panicked: {}, the flush panicked: {}",
        retired.is_err(),
        flushed.is_err()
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
