//! Histories of concurrent calls, and whether one order of them explains every answer.
//!
//! The search of `kovan-map/tests/support/lin.rs` (Wing and Gong), made generic. An answer
//! that its documentation does not make linearizable (`Busy`, a false `is_empty`, `len`) is
//! left out of a history and bounded elsewhere.

use crate::DEADLINE;
use std::collections::HashSet;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

/// The sequential object a history is checked against.
pub trait Sequential: Clone + Eq + Hash {
    /// A call on it.
    type Call;
    /// What a call answers.
    type Answer: PartialEq;
    /// Makes the call.
    fn apply(&mut self, call: &Self::Call) -> Self::Answer;
}

/// One call of a history.
#[derive(Debug, Clone)]
pub struct Event<C, A> {
    /// The call made.
    pub call: C,
    /// What it answered.
    pub answer: A,
    /// The clock before the call.
    pub invoked: u64,
    /// The clock after it.
    pub answered: u64,
}

/// One counter for all threads, read before and after each call.
#[derive(Debug, Default)]
pub struct Clock(pub AtomicU64);

impl Clock {
    /// Makes `call` with `run` and writes down when and what.
    pub fn record<C, A>(&self, call: C, run: impl FnOnce(&C) -> A) -> Event<C, A> {
        let invoked = self.0.fetch_add(1, Ordering::SeqCst);
        let answer = run(&call);
        let answered = self.0.fetch_add(1, Ordering::SeqCst);
        Event {
            call,
            answer,
            invoked,
            answered,
        }
    }
}

/// The most calls a history may have: the placed ones are the bits of a word.
const MOST_CALLS: usize = 63;

/// Whether some order of the calls that keeps real time gives every answer. The history has 63
/// calls at most.
pub fn linearizable<S: Sequential>(initial: &S, history: &[Event<S::Call, S::Answer>]) -> bool {
    let calls = history.len();
    assert!(
        calls <= MOST_CALLS,
        "a history of {calls} calls is past the {MOST_CALLS} the search takes"
    );
    let all = (1u64 << calls) - 1;
    let mut seen = HashSet::new();
    let mut stack = vec![(0u64, initial.clone())];
    while let Some((placed, state)) = stack.pop() {
        if placed == all {
            return true;
        }
        let unplaced = || (0..calls).filter(move |at| placed & (1 << at) == 0);
        // A call may go next only if it was invoked before every unplaced one had answered.
        let first_answer = unplaced().map(|at| history[at].answered).min();
        for at in unplaced().filter(|&at| Some(history[at].invoked) <= first_answer) {
            let mut next = state.clone();
            if next.apply(&history[at].call) == history[at].answer {
                let reached = (placed | 1 << at, next);
                if !seen.contains(&reached) {
                    seen.insert(reached.clone());
                    stack.push(reached);
                }
            }
        }
    }
    false
}

/// The history, one call a line, sorted by `invoked`: for the message of a failed assertion.
pub fn printed<C: Debug, A: Debug>(history: &[Event<C, A>]) -> String {
    let mut sorted: Vec<_> = history.iter().collect();
    sorted.sort_by_key(|event| event.invoked);
    sorted
        .iter()
        .map(|event| {
            format!(
                "\n{:>4}..{:<4} {:?} -> {:?}",
                event.invoked, event.answered, event.call, event.answer
            )
        })
        .collect()
}

/// Whether two calls of the history overlapped.
pub fn overlapped<C, A>(history: &[Event<C, A>]) -> bool {
    history.iter().enumerate().any(|(at, one)| {
        history[at + 1..]
            .iter()
            .any(|other| one.invoked < other.answered && other.invoked < one.answered)
    })
}

/// The turns a thread spins at a [`Line`] before it also yields: a few milliseconds, so that
/// it is still running when the last thread arrives. A thread that yields on a machine with
/// more work than processors is away when the others go, and no call of theirs overlaps one
/// of its own. Measured with two threads and twice as much work as processors: a quarter of
/// the histories overlap with this many turns, between a fourteenth and a quarter with a
/// thousand. With processors to spare the number makes no difference (four in five overlap).
const SPINS: u32 = 100_000;

/// Where the threads of a short history wait for each other: each counts itself in and spins
/// until all are there. One line serves one start.
#[derive(Debug)]
pub struct Line {
    threads: usize,
    arrived: AtomicUsize,
}

impl Line {
    /// A line for `threads` threads.
    pub fn new(threads: usize) -> Line {
        Line {
            threads,
            arrived: AtomicUsize::new(0),
        }
    }

    /// Waits until every thread called it. Fails after [`DEADLINE`].
    pub fn start(&self) {
        self.arrived.fetch_add(1, Ordering::SeqCst);
        let mut spun = 0;
        let mut since = None;
        while self.arrived.load(Ordering::SeqCst) < self.threads {
            std::hint::spin_loop();
            if spun < SPINS {
                spun += 1;
                continue;
            }
            let since = since.get_or_insert_with(Instant::now);
            assert!(
                since.elapsed() < DEADLINE,
                "the {} threads of a history did not all start",
                self.threads
            );
            std::thread::yield_now();
        }
    }
}
