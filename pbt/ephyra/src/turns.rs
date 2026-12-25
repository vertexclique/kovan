//! Threads that take turns: one runs at a time, and a schedule, which is an input that shrinks,
//! says where the turn moves.
//!
//! The turn is kept under a lock and a condition variable. A thread that ends, by a panic too,
//! gives it away. A body must never block on a lock that a thread without the turn may hold:
//! [`alone`] is for that.

use crate::together;
use kovan_mvcc::{BackoffAction, BackoffStrategy};
use std::cell::RefCell;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

/// `(n, t)`: the thread whose turn it is passes `n` more points and gives the turn away at the
/// next one, to the `t`-th (modulo their number) of the others that can go on, or keeps it if
/// none can. The first thread begins. After the last entry the turn moves only when its holder
/// ends or waits, to the next that can go on.
pub type Schedule = [(u8, u8)];

#[derive(Clone, Copy, PartialEq)]
enum Status {
    Ready,
    /// Waiting since this many moves.
    Waiting(u64),
    Ended,
}

struct State {
    threads: Vec<Status>,
    turn: usize,
    /// How often something that a thread may wait for happened.
    moves: u64,
    schedule: Vec<(u8, u8)>,
    /// The next entry of the schedule.
    next: usize,
    /// The points the holder passes before the turn moves; `None` after the last entry.
    left: Option<u8>,
    /// Who is inside `alone`, and how deep.
    alone: Option<(usize, usize)>,
    /// Every thread waits and nothing moves: the turns are over.
    stuck: bool,
}

impl State {
    fn can_go_on(&self, thread: usize) -> bool {
        match self.threads[thread] {
            Status::Ready => true,
            Status::Waiting(since) => self.moves > since,
            Status::Ended => false,
        }
    }

    /// Takes the schedule's next entry.
    fn entry(&mut self) -> u8 {
        let (left, to) = match self.schedule.get(self.next) {
            Some(&(left, to)) => (Some(left), to),
            None => (None, 0),
        };
        self.next += 1;
        self.left = left;
        to
    }

    /// Gives the turn of a holder that ends or waits to the next that can go on.
    fn leave(&mut self) {
        let threads = self.threads.len();
        let next = (1..=threads)
            .map(|step| (self.turn + step) % threads)
            .find(|&thread| self.can_go_on(thread));
        match next {
            Some(next) => self.turn = next,
            None => self.stuck = self.threads.iter().any(|&status| status != Status::Ended),
        }
    }
}

struct Turns {
    state: Mutex<State>,
    changed: Condvar,
}

impl Turns {
    fn lock(&self) -> MutexGuard<'_, State> {
        crate::lock(&self.state)
    }

    /// Waits until the turn is `me`'s, or the turns are over.
    fn turn_of<'a>(&self, mut state: MutexGuard<'a, State>, me: usize) -> MutexGuard<'a, State> {
        self.changed.notify_all();
        while state.turn != me && !state.stuck {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        state
    }
}

thread_local! {
    /// The turns this thread takes part in, and its place in them.
    static MINE: RefCell<Option<(Arc<Turns>, usize)>> = const { RefCell::new(None) };
}

fn mine() -> Option<(Arc<Turns>, usize)> {
    MINE.with_borrow(Clone::clone)
}

/// Ends a thread's part when it drops.
struct Part(Arc<Turns>, usize);

impl Drop for Part {
    fn drop(&mut self) {
        let Part(turns, me) = self;
        MINE.set(None);
        let mut state = turns.lock();
        state.threads[*me] = Status::Ended;
        state.moves += 1;
        if state.turn == *me {
            state.leave();
        }
        turns.changed.notify_all();
    }
}

/// [`together`], with one thread running at a time.
#[track_caller]
pub fn in_turns<I: Send, R: Send>(
    schedule: &Schedule,
    inputs: Vec<I>,
    body: impl Fn(usize, I) -> R + Sync,
) -> Vec<R> {
    let mut state = State {
        threads: vec![Status::Ready; inputs.len()],
        turn: 0,
        moves: 0,
        schedule: schedule.to_vec(),
        next: 0,
        left: None,
        alone: None,
        stuck: false,
    };
    // Who the first turn moves to is read when it moves: take the first count here.
    state.entry();
    let turns = Arc::new(Turns {
        state: Mutex::new(state),
        changed: Condvar::new(),
    });
    together(inputs, |index, input| {
        let part = Part(Arc::clone(&turns), index);
        MINE.set(Some((Arc::clone(&turns), index)));
        drop(turns.turn_of(turns.lock(), index));
        let result = body(index, input);
        drop(part);
        result
    })
}

/// Where the turn may move. Does nothing on a thread that [`in_turns`] did not start.
pub fn point() {
    let Some((turns, me)) = mine() else { return };
    let mut state = turns.lock();
    if state.stuck {
        return;
    }
    match state.left {
        None => {}
        Some(0) => {
            let to = state.schedule[state.next - 1].1;
            let others: Vec<usize> = (0..state.threads.len())
                .filter(|&thread| thread != me && state.can_go_on(thread))
                .collect();
            state.entry();
            if !others.is_empty() {
                state.turn = others[usize::from(to) % others.len()];
                drop(turns.turn_of(state, me));
            }
        }
        Some(left) => state.left = Some(left - 1),
    }
}

/// Gives the turn away until another thread has called [`moved`] or has ended. When every
/// thread that has not ended waits, and nothing moved since the last of them began to, all of
/// them panic. On a thread that [`in_turns`] did not start it yields.
#[track_caller]
pub fn wait() {
    let Some((turns, me)) = mine() else {
        std::thread::yield_now();
        return;
    };
    let mut state = turns.lock();
    if !state.stuck {
        state.threads[me] = Status::Waiting(state.moves);
        state.leave();
        state = turns.turn_of(state, me);
        state.threads[me] = Status::Ready;
    }
    let stuck = state.stuck;
    drop(state);
    // A thread that unwinds already must not panic again.
    assert!(
        !stuck || std::thread::panicking(),
        "every thread waits and nothing moves"
    );
}

/// What a waiting thread waits for may have happened.
pub fn moved() {
    if let Some((turns, _)) = mine() {
        turns.lock().moves += 1;
    }
}

/// Runs `body` while no other thread is inside an `alone` of its own; one that comes meanwhile
/// waits.
pub fn alone<R>(body: impl FnOnce() -> R) -> R {
    struct Leave(Arc<Turns>);
    impl Drop for Leave {
        fn drop(&mut self) {
            let mut state = self.0.lock();
            state.alone = state
                .alone
                .and_then(|(holder, deep)| (deep > 1).then(|| (holder, deep - 1)));
            state.moves += 1;
        }
    }
    let Some((turns, me)) = mine() else {
        return body();
    };
    loop {
        let mut state = turns.lock();
        match state.alone {
            Some((holder, _)) if holder != me && !state.stuck => {
                drop(state);
                wait();
            }
            held => {
                let deep = held.map_or(0, |(_, deep)| deep);
                state.alone = Some((me, deep + 1));
                break;
            }
        }
    }
    let _leave = Leave(turns);
    body()
}

/// A `BackoffStrategy` that calls [`wait`] and answers `Retry`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Waits;

impl BackoffStrategy for Waits {
    fn backoff(&self, _attempt: u32) -> BackoffAction {
        wait();
        BackoffAction::Retry
    }
}
