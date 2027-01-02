//! Memory that is not a value: the blocks and bytes the threads of a case hold.
//!
//! Only the blocks the threads of a case take are counted: the one that holds
//! [`serial`](crate::serial), from its call until the turn drops, and every thread that one
//! starts through [`together`](crate::together), [`over_the_exit`](crate::late::over_the_exit)
//! or [`replaced_elsewhere`](crate::nodes::replaced_elsewhere), to its last instant. The other
//! tests of a binary generate their inputs meanwhile and are not counted.
//!
//! A counted block is marked with the turn of its case, and whoever gives it back during that
//! turn takes it off the count: a thread also gives back blocks of its starter before any code
//! of its own runs. A block of an earlier case, given back late, is not this case's.

use std::cell::Cell;
use std::sync::atomic::{AtomicIsize, AtomicU32, Ordering};

thread_local! {
    // Const and without a destructor: readable to the thread's last instant, inside the
    // allocator too.
    static COUNTED: Cell<bool> = const { Cell::new(false) };
    static CALLS: Cell<u64> = const { Cell::new(0) };
}

static BLOCKS: AtomicIsize = AtomicIsize::new(0);
static BYTES: AtomicIsize = AtomicIsize::new(0);
/// The turn of the case that is running: what a counted block is marked with.
static TURN: AtomicU32 = AtomicU32::new(0);

/// Whether this thread's blocks are counted.
pub(crate) fn counting() -> bool {
    COUNTED.get()
}

/// Sets whether this thread's blocks are counted.
pub(crate) fn count(counted: bool) {
    COUNTED.set(counted);
}

/// Starts counting the blocks of this thread, for a new case.
pub(crate) fn begin() {
    TURN.fetch_add(1, Ordering::SeqCst);
    COUNTED.set(true);
}

/// The allocator handed this thread a block of `size` bytes. Answers the mark of the block,
/// which [`given`] has to be told: 0 for a block that is not counted.
pub(crate) fn taken(size: usize) -> u32 {
    CALLS.set(CALLS.get() + 1);
    if !COUNTED.get() {
        return 0;
    }
    BLOCKS.fetch_add(1, Ordering::SeqCst);
    BYTES.fetch_add(size.cast_signed(), Ordering::SeqCst);
    TURN.load(Ordering::SeqCst)
}

/// This thread gave a block of `size` bytes back.
pub(crate) fn given(size: usize, mark: u32) {
    CALLS.set(CALLS.get() + 1);
    if mark != 0 && mark == TURN.load(Ordering::SeqCst) {
        BLOCKS.fetch_sub(1, Ordering::SeqCst);
        BYTES.fetch_sub(size.cast_signed(), Ordering::SeqCst);
    }
}

/// Blocks and bytes the threads of the case hold: allocated by them and not given back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heap {
    /// Blocks held.
    pub blocks: isize,
    /// Bytes held.
    pub bytes: isize,
}

/// What the threads of the case hold now.
pub fn heap() -> Heap {
    Heap {
        blocks: BLOCKS.load(Ordering::SeqCst),
        bytes: BYTES.load(Ordering::SeqCst),
    }
}

/// How many calls to the allocator this thread has made.
pub fn allocator_calls() -> u64 {
    CALLS.get()
}

/// Runs `round` `warm` times, then `rounds` times more, and fails when the memory the case
/// holds grew with them: by `rounds / 2` blocks or more, or, without `recycle`, by
/// `8 * rounds` bytes or more. Call it with [`serial`](crate::serial) held and `rounds` at
/// least 64. `round` is given the number of the round, from 0.
///
/// With `recycle` the memory of nodes comes in chunks of 8 KiB, so a leaked node hides in one:
/// the run without it is the one that sees it.
#[track_caller]
pub fn steady(what: &str, warm: usize, rounds: usize, mut round: impl FnMut(usize)) {
    assert!(counting(), "{what}: steady needs the case's turn (serial)");
    assert!(rounds >= 64, "{what}: steady needs 64 rounds, got {rounds}");
    (0..warm).for_each(&mut round);
    kovan::flush();
    let before = heap();
    (warm..warm + rounds).for_each(&mut round);
    kovan::flush();
    let after = heap();
    let blocks = after.blocks - before.blocks;
    let bytes = after.bytes - before.bytes;
    assert!(
        blocks < (rounds / 2).cast_signed(),
        "{what}: {blocks} more blocks are held after {rounds} rounds ({bytes} bytes)"
    );
    if !cfg!(feature = "recycle") {
        assert!(
            bytes < (8 * rounds).cast_signed(),
            "{what}: {bytes} more bytes are held after {rounds} rounds ({blocks} blocks)"
        );
    }
}
