//! The claim of a thread ID once every ID was handed out (`try_alloc_tid`,
//! steps `TidClaim` and `TidRescan`): only a released ID is left to take,
//! and the pass over the release words is repeated while other threads take
//! what it saw.
//!
//! A test plays the other threads from a hook that runs right after the
//! pass loaded a release word, so the interleaving is the test's own.

use super::super::{ASMRState, MAX_THREADS};
use core::sync::atomic::Ordering;
use std::boxed::Box;
use std::cell::RefCell;
use std::string::String;
use std::sync::Barrier;
use std::thread;
use std::vec::Vec;

type Hook = Box<dyn FnMut(&ASMRState, usize) -> bool>;

thread_local! {
    static AFTER_LOAD: RefCell<Option<Hook>> = const { RefCell::new(None) };
}

/// Runs `hook` on this thread each time its claim has loaded a release word
/// (the table and the word's index), until it returns `false`.
fn after_each_load(hook: impl FnMut(&ASMRState, usize) -> bool + 'static) {
    AFTER_LOAD.with(|h| *h.borrow_mut() = Some(Box::new(hook)));
}

/// Called by `claim_released` after each load of a release word. The hook
/// is taken out while it runs, so a claim it makes itself runs no hook. A
/// claim in a thread-local destructor that runs after this one's (a retire
/// after the thread's exit) has no hook to run.
pub(in super::super) fn word_loaded(table: &ASMRState, word: usize) {
    let Ok(Some(mut hook)) = AFTER_LOAD.try_with(|h| h.borrow_mut().take()) else {
        return;
    };
    if hook(table, word) {
        AFTER_LOAD.with(|h| *h.borrow_mut() = Some(hook));
    }
}

/// A table whose every ID was handed out: no ID is left that was never
/// handed out, and none is released.
fn exhausted() -> Box<ASMRState> {
    let table = ASMRState::boxed();
    table.next_tid.store(MAX_THREADS, Ordering::SeqCst);
    table
}

/// What another thread's successful claim of `tid` does to the table.
fn taken_by_another(table: &ASMRState, tid: usize) {
    let bit = 1 << (tid % 64);
    let before = table.released[tid / 64].fetch_and(!bit, Ordering::SeqCst);
    assert_ne!(
        before & bit,
        0,
        "ID {tid} was not free for the other thread"
    );
}

/// With every ID in use the claim is `None`, the panicking claim says why,
/// and both leave the table as it was.
#[test]
fn with_every_id_in_use_the_claim_finds_none() {
    let table = exhausted();
    assert_eq!(table.try_alloc_tid(), None);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| table.alloc_tid()))
        .expect_err("the claim found an ID in a table with none");
    let said = panic.downcast_ref::<String>().cloned().unwrap_or_default();
    assert_eq!(said, "kovan: exceeded maximum thread count (65536)");
    assert_eq!(table.max_threads(), MAX_THREADS);
    assert_eq!(table.try_alloc_tid(), None);
}

/// Every released ID is claimed, once, wherever its word is, and then the
/// claim finds none.
#[test]
fn released_ids_are_claimed_once_each() {
    let table = exhausted();
    let mut released = [0, 1, 63, 64, 4_097, MAX_THREADS - 65, MAX_THREADS - 1];
    for tid in released {
        table.release_tid(tid);
    }
    let mut claimed: Vec<usize> = (0..released.len())
        .map(|_| {
            table
                .try_alloc_tid()
                .expect("a released ID was not claimed")
        })
        .collect();
    claimed.sort_unstable();
    released.sort_unstable();
    assert_eq!(claimed, released);
    assert_eq!(table.try_alloc_tid(), None);
}

/// D-6: the pass loads a word with one released ID, another thread takes
/// that ID first and a third one releases its own, into the same word or
/// into one the pass is already past. The claim takes the ID released
/// meanwhile.
///
/// Before the fix the claim made one pass and then looked for an ID never
/// handed out: with none left it reported that every ID was in use while
/// one was free.
#[test]
fn an_id_released_while_the_pass_lost_the_one_it_saw_is_claimed() {
    let cases = [
        (3, 9),
        (5 * 64 + 3, 7),
        (7, 5 * 64 + 3),
        (MAX_THREADS - 1, MAX_THREADS - 100),
    ];
    for (seen, released_meanwhile) in cases {
        let table = exhausted();
        table.release_tid(seen);
        after_each_load(move |table, word| {
            if word != seen / 64 {
                return true;
            }
            taken_by_another(table, seen);
            table.release_tid(released_meanwhile);
            false
        });
        assert_eq!(
            table.try_alloc_tid(),
            Some(released_meanwhile),
            "the pass saw ID {seen}, lost it, and ID {released_meanwhile} was free"
        );
        assert_eq!(table.try_alloc_tid(), None);
    }
}

/// A claim that began while IDs never handed out were left, and so passed
/// over the release words of a part of the IDs only, finds the last of
/// those IDs taken by other threads meanwhile: its pass does not count as
/// one over every ID, and it goes on to an ID released beyond it.
#[test]
fn a_pass_over_a_part_of_the_ids_does_not_end_the_claim() {
    let table = ASMRState::boxed();
    table.next_tid.store(64, Ordering::SeqCst);
    after_each_load(|table, word| {
        assert_eq!(word, 0, "64 IDs were handed out: one release word");
        table.next_tid.store(MAX_THREADS, Ordering::SeqCst);
        table.release_tid(200);
        false
    });
    assert_eq!(table.try_alloc_tid(), Some(200));
    assert_eq!(table.try_alloc_tid(), None);
}

/// The pass is repeated for as long as other threads take every ID it saw:
/// here five times over, each time with another ID released meanwhile.
#[test]
fn the_pass_repeats_while_other_threads_take_what_it_saw() {
    const ROUNDS: usize = 5;
    let table = exhausted();
    table.release_tid(0);
    let mut round = 0;
    after_each_load(move |table, word| {
        // Each pass begins at word 0 and finds the ID of this round there.
        if word != 0 {
            return true;
        }
        taken_by_another(table, round);
        round += 1;
        table.release_tid(round);
        round < ROUNDS
    });
    assert_eq!(table.try_alloc_tid(), Some(ROUNDS));
    assert_eq!(table.try_alloc_tid(), None);
}

/// Threads that each take an ID and give it back, with as many IDs free as
/// there are threads, all in one release word: an ID is free at every
/// moment, and no claim finds none.
#[test]
fn a_claim_finds_an_id_whenever_one_is_free_in_its_word() {
    const THREADS: usize = if cfg!(miri) { 3 } else { 8 };
    const EACH: usize = if cfg!(miri) { 200 } else { 200_000 };
    let table = exhausted();
    for tid in 0..THREADS {
        table.release_tid(tid);
    }
    let start = Barrier::new(THREADS);
    let missed: usize = thread::scope(|scope| {
        let claimers: Vec<_> = (0..THREADS)
            .map(|_| {
                scope.spawn(|| {
                    start.wait();
                    let mut missed = 0;
                    for _ in 0..EACH {
                        match table.try_alloc_tid() {
                            Some(tid) => table.release_tid(tid),
                            None => missed += 1,
                        }
                    }
                    missed
                })
            })
            .collect();
        claimers
            .into_iter()
            .map(|t| t.join().expect("a claimer panicked"))
            .sum()
    });
    assert_eq!(
        missed, 0,
        "claims that found no ID while one was free in the word"
    );
    let mut left: Vec<usize> = (0..THREADS)
        .map(|_| table.try_alloc_tid().expect("an ID was lost"))
        .collect();
    left.sort_unstable();
    assert_eq!(left, (0..THREADS).collect::<Vec<_>>());
}
