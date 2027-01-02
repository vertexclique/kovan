//! The programs of `proofs/tla/mvcc/MC_Versions.tla` on a `Chain`, under shuttle: every
//! schedule shuttle picks of the store's atomic steps.
//!
//! Each thread runs a fixed list of calls and records each call's start, its end and its
//! answer. A run is right when some order of the calls that keeps every call that ended
//! before another began in front of it gives the same answers from two sorted maps, with a
//! collection as one step of that order. As in the model (`ReadsRight`):
//!
//! - what `read_committed` does is two questions, each with an answer of its own: the latest
//!   commit, then the data at that commit's `start_ts`;
//! - the data a collection takes is gone for good once that collection has returned: a read
//!   that began before then may still answer it.
//!
//! Three things the order does not say are checked beside it: no walk reads a version after
//! it was freed (each thread flushes after each call, and `versions.rs` leaves a mark in a
//! dropped version in a test build, which a `recycle` run keeps readable); once every call
//! has returned, no version that left a list is linked in it; and no version is alive once
//! the chain is dropped and the thread has flushed.
//!
//! The program `protocol` runs under the contract the crate keeps (the model's `Contract`):
//! a read begins when every commit at or below its timestamp is there, a collection when
//! every transaction that began before its watermark is done; a read below a watermark in
//! use and a collection above a read in progress are left out. There a read that finds a
//! Put finds its value, always.
//!
//! Four schedules are written out, for what no random one finds in a time a test has: a
//! read that passes over two Rollback records in two walks, each cut off by a collection; a
//! read that stands at a Rollback record while a commit goes in above it and a collection
//! cuts below that; a read that stands at a record while one born later goes in behind it
//! and a collection takes both; and a read that begins while a deleted version is still
//! linked (`Line`).
//!
//! `versions.rs` and `sync.rs` are taken by path, so the test reaches `Chain` with no public
//! item made for it.
//!
//! # Replaying a failure
//!
//! On failure shuttle prints the schedule; `shuttle::replay(|| run(&PROGRAM), "<schedule>")`
//! runs that one again.

#![cfg(feature = "shuttle")]

// The crate's atomics, of which `versions.rs` takes some.
#[allow(unused_imports)]
#[path = "../src/sync.rs"]
mod sync;

/// The names `versions.rs` takes from the crate's storage.
mod storage {
    pub use kovan_mvcc::{Value, WriteInfo, WriteKind};
}

// The storage's own calls of the chain are not all used here.
#[allow(dead_code)]
#[path = "../src/versions.rs"]
mod versions;

use shuttle::scheduler::{PctScheduler, RandomScheduler};
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use storage::{Value, WriteInfo, WriteKind};
use versions::{Chain, Version, probe};

/// One call of a thread's list.
#[derive(Clone, Copy, Debug)]
enum Call {
    /// `put_data` at a `start_ts`, of a value.
    PutD(u64, u64),
    /// `delete_data` at a `start_ts`.
    DelD(u64),
    /// `put_write` at a `commit_ts`, naming a `start_ts`.
    PutW(u64, u64, WriteKind),
    /// `latest_write` at or below a timestamp.
    Lw(u64),
    /// `latest_commit` at or below a timestamp.
    Lc(u64),
    /// What `read_committed` does at a timestamp: `Lc`, then the data of the commit it found.
    Rd(u64),
    /// `data_at` a `start_ts`.
    GetD(u64),
    /// `gc_writes` at a watermark.
    GcW(u64),
    /// `gc_data` at a watermark.
    GcD(u64),
}
use Call::{DelD, GcD, GcW, GetD, Lc, Lw, PutD, PutW, Rd};

/// A Put's record.
const fn put(commit_ts: u64, start_ts: u64) -> Call {
    PutW(commit_ts, start_ts, WriteKind::Put)
}

/// A Delete's record.
const fn del(commit_ts: u64, start_ts: u64) -> Call {
    PutW(commit_ts, start_ts, WriteKind::Delete)
}

/// A Rollback record.
const fn rb(commit_ts: u64, start_ts: u64) -> Call {
    PutW(commit_ts, start_ts, WriteKind::Rollback)
}

/// What a call answered. The count of a collection is not compared: two at once share what
/// they remove.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Answer {
    Done,
    /// `commit_ts`, `start_ts` and the kind of a record.
    Record(Option<(u64, u64, u8)>),
    Data(Option<u64>),
}

fn kind(kind: WriteKind) -> u8 {
    match kind {
        WriteKind::Put => 0,
        WriteKind::Delete => 1,
        WriteKind::Rollback => 2,
    }
}

fn value(of: u64) -> Value {
    Arc::new(of.to_le_bytes().to_vec())
}

fn number(value: &Value) -> u64 {
    u64::from_le_bytes(value.as_slice().try_into().expect("eight bytes"))
}

fn record(version: &Version) -> (u64, u64, u8) {
    let (commit_ts, info) = version.record();
    (commit_ts, info.start_ts, kind(info.kind))
}

/// A call a thread made: when it began and ended, by a count of the run, and its answer.
#[derive(Debug)]
struct Made {
    call: Call,
    start: usize,
    end: usize,
    answer: Answer,
}

/// The call on the chain, under a guard of its own, as `InMemoryStorage` makes it; what it
/// answered goes to `made`. The count is no step of the schedule: it orders what the
/// schedule did.
fn call(chain: &Chain, call: Call, clock: &AtomicUsize, made: &mut Vec<Made>) {
    let guard = kovan::pin();
    let start = clock.fetch_add(1, Ordering::SeqCst);
    let answer = match call {
        PutD(start_ts, of) => {
            chain.put_data(start_ts, value(of), &guard);
            Answer::Done
        }
        DelD(start_ts) => {
            chain.delete_data(start_ts, &guard);
            Answer::Done
        }
        PutW(commit_ts, start_ts, kind) => {
            chain.put_write(commit_ts, &WriteInfo { start_ts, kind }, &guard);
            Answer::Done
        }
        Lw(ts) => Answer::Record(chain.latest_write(ts, &guard).map(record)),
        Lc(ts) => Answer::Record(chain.latest_commit(ts, &guard).map(record)),
        Rd(ts) => {
            let found = chain.latest_commit(ts, &guard);
            let between = clock.fetch_add(1, Ordering::SeqCst);
            made.push(Made {
                call: Lc(ts),
                start,
                end: between,
                answer: Answer::Record(found.map(record)),
            });
            let Some(at) = found.filter(|at| at.kind() == WriteKind::Put) else {
                return;
            };
            let data = chain.value_of(at, &guard).map(number);
            made.push(Made {
                call: GetD(at.record().1.start_ts),
                start: between,
                end: clock.fetch_add(1, Ordering::SeqCst),
                answer: Answer::Data(data),
            });
            return;
        }
        GetD(start_ts) => Answer::Data(chain.data_at(start_ts, &guard).map(number)),
        GcW(watermark) => {
            chain.gc_writes(watermark, &guard);
            Answer::Done
        }
        GcD(watermark) => {
            chain.gc_data(watermark, &guard);
            Answer::Done
        }
    };
    made.push(Made {
        call,
        start,
        end: clock.fetch_add(1, Ordering::SeqCst),
        answer,
    });
}

/// The store as a caller sees it: the records by `commit_ts`, the data by `start_ts`.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
struct Reference {
    writes: BTreeMap<u64, (u64, u8)>,
    data: BTreeMap<u64, u64>,
    /// What each collection of the data took, and the count at which that call ended.
    taken: Vec<(usize, BTreeMap<u64, u64>)>,
}

impl Reference {
    fn commit(&self, ts: u64) -> Option<(u64, u64, u8)> {
        self.writes
            .range(..=ts)
            .rev()
            .find(|(_, (_, kind))| *kind != 2)
            .map(|(commit_ts, (start_ts, kind))| (*commit_ts, *start_ts, *kind))
    }

    /// Makes the call here, and says whether it answers what the chain did.
    fn explains(&mut self, made: &Made) -> bool {
        let answer = match made.call {
            PutD(start_ts, of) => {
                self.data.insert(start_ts, of);
                Answer::Done
            }
            DelD(start_ts) => {
                self.data.remove(&start_ts);
                Answer::Done
            }
            PutW(commit_ts, start_ts, of) => {
                self.writes.insert(commit_ts, (start_ts, kind(of)));
                Answer::Done
            }
            Lw(ts) => {
                let latest = self.writes.range(..=ts).next_back();
                Answer::Record(latest.map(|(c, (s, kind))| (*c, *s, *kind)))
            }
            Lc(ts) => Answer::Record(self.commit(ts)),
            GetD(start_ts) => {
                let now = self.data.get(&start_ts).copied();
                // A collection that had not returned when this read began took it.
                let lingers = |read: u64| {
                    self.taken
                        .iter()
                        .any(|(end, took)| *end > made.start && took.get(&start_ts) == Some(&read))
                };
                return match made.answer {
                    Answer::Data(read) => read == now || read.is_some_and(lingers),
                    _ => false,
                };
            }
            GcW(watermark) => {
                if let Some((keep, _, _)) = self.commit(watermark) {
                    self.writes = self.writes.split_off(&keep);
                }
                Answer::Done
            }
            GcD(watermark) => {
                if let Some((_, start_ts, _)) = self.commit(watermark) {
                    let kept = self.data.split_off(&start_ts);
                    let took = std::mem::replace(&mut self.data, kept);
                    if !took.is_empty() {
                        self.taken.push((made.end, took));
                    }
                }
                Answer::Done
            }
            Rd(_) => unreachable!("a read is recorded as its two questions"),
        };
        answer == made.answer
    }
}

/// A seed, what each thread calls, and whether the calls keep the crate's contract.
struct Program {
    seed: &'static [Call],
    threads: &'static [&'static [Call]],
    contract: bool,
}

/// What the contract needs to know of a run: how many of its calls each thread has done,
/// the greatest watermark a collection used, and the timestamp of each read in progress.
struct Contract {
    done: Vec<AtomicUsize>,
    watermark: AtomicU64,
    reading: Vec<AtomicU64>,
}

impl Contract {
    fn new(threads: usize) -> Self {
        Contract {
            done: (0..threads).map(|_| AtomicUsize::new(0)).collect(),
            watermark: AtomicU64::new(0),
            reading: (0..threads).map(|_| AtomicU64::new(u64::MAX)).collect(),
        }
    }

    /// `MayBegin`: a read when every commit at or below its timestamp is there, a collection
    /// when every call of a transaction that began before its watermark is done.
    fn may_begin(&self, program: &Program, call: Call) -> bool {
        let left = program.threads.iter().zip(&self.done);
        let mut left = left.flat_map(|(calls, done)| &calls[done.load(Ordering::SeqCst)..]);
        !left.any(|other| match (call, *other) {
            (Lw(ts) | Lc(ts) | Rd(ts), PutW(commit_ts, _, kind)) => {
                kind != WriteKind::Rollback && commit_ts <= ts
            }
            (GcW(mark) | GcD(mark), PutD(start_ts, _) | DelD(start_ts) | PutW(_, start_ts, _)) => {
                start_ts < mark
            }
            _ => false,
        })
    }

    /// `LeftOut`: a read below a watermark in use, a collection above a read in progress.
    fn left_out(&self, call: Call) -> bool {
        match call {
            Lw(ts) | Lc(ts) | Rd(ts) => ts < self.watermark.load(Ordering::SeqCst),
            GcW(mark) | GcD(mark) => {
                let mut reading = self.reading.iter();
                reading.any(|read| read.load(Ordering::SeqCst) < mark)
            }
            _ => false,
        }
    }

    /// The call begins: between this and `left_out` no other thread runs.
    fn begin(&self, thread: usize, call: Call) {
        match call {
            Lw(ts) | Lc(ts) | Rd(ts) => self.reading[thread].store(ts, Ordering::SeqCst),
            GcW(mark) | GcD(mark) => {
                self.watermark.fetch_max(mark, Ordering::SeqCst);
            }
            _ => {}
        }
    }

    fn end(&self, thread: usize) {
        self.reading[thread].store(u64::MAX, Ordering::SeqCst);
        self.done[thread].fetch_add(1, Ordering::SeqCst);
    }
}

/// Whether some order of the calls that respects real time gives their answers.
fn explained(
    made: &[Vec<Made>],
    at: &mut [usize],
    store: &Reference,
    dead: &mut HashSet<(Vec<usize>, Reference)>,
) -> bool {
    if made
        .iter()
        .zip(at.iter())
        .all(|(calls, at)| *at == calls.len())
    {
        return true;
    }
    if dead.contains(&(at.to_vec(), store.clone())) {
        return false;
    }
    for thread in 0..made.len() {
        let Some(next) = made[thread].get(at[thread]) else {
            continue;
        };
        // A call that ended before this one began comes before it.
        let waits = (0..made.len()).any(|other| {
            other != thread
                && made[other]
                    .get(at[other])
                    .is_some_and(|ahead| ahead.end < next.start)
        });
        if waits {
            continue;
        }
        let mut after = store.clone();
        if !after.explains(next) {
            continue;
        }
        at[thread] += 1;
        if explained(made, at, &after, dead) {
            return true;
        }
        at[thread] -= 1;
    }
    dead.insert((at.to_vec(), store.clone()));
    false
}

/// The chain, shared by the threads of a run.
struct Shared(Chain);

// SAFETY: a chain is made to be called by many threads; its versions hold what `Value` holds.
unsafe impl Send for Shared {}
// SAFETY: as above.
unsafe impl Sync for Shared {}

/// One line of a written schedule, for a thread and a place: `call` before each of its
/// calls, `done` after its last, and the steps `probe::STEP` names.
#[derive(Clone, Copy, PartialEq)]
enum Line {
    /// The thread has come to the place. It stays there if a later line lets it go on.
    Arrive(usize, &'static str),
    /// The thread goes on from the place.
    Go(usize, &'static str),
}
use Line::{Arrive, Go};

/// The lines of the schedule that are left, in a run that has one.
static SCRIPT: Mutex<Option<Vec<Line>>> = Mutex::new(None);

shuttle::thread_local! {
    /// Which thread of the program this is.
    static THREAD: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

/// A thread at a place: it tells the schedule, and waits while a line that lets it go on
/// from there is still behind others.
fn at(place: &'static str) {
    let thread = THREAD.with(|thread| thread.get());
    let mut arrived = false;
    loop {
        {
            let mut script = SCRIPT.lock().expect("no thread panics with it");
            let Some(lines) = script.as_mut() else {
                return;
            };
            if !arrived && lines.first() == Some(&Arrive(thread, place)) {
                lines.remove(0);
            }
            arrived = true;
            if lines.first() == Some(&Go(thread, place)) {
                lines.remove(0);
                return;
            }
            if !lines.contains(&Go(thread, place)) {
                return;
            }
        }
        shuttle::thread::yield_now();
    }
}

/// One run of a program: the seed, the threads, the checks.
fn run(program: &'static Program) {
    let alive = probe::ALIVE.load(Ordering::SeqCst);
    let shared = Arc::new(Shared(Chain::new()));
    let clock = Arc::new(AtomicUsize::new(0));
    let mut seeded = Vec::new();
    for seed in program.seed {
        call(&shared.0, *seed, &clock, &mut seeded);
    }
    let mut store = Reference::default();
    assert!(
        seeded.iter().all(|made| store.explains(made)),
        "the seed: {seeded:?}"
    );
    let contract = Arc::new(Contract::new(program.threads.len()));
    let threads: Vec<_> = (0..program.threads.len())
        .map(|thread| {
            let (shared, clock, contract) = (shared.clone(), clock.clone(), contract.clone());
            shuttle::thread::spawn(move || {
                THREAD.with(|own| own.set(thread));
                let mut made = Vec::new();
                for next in program.threads[thread] {
                    at("call");
                    if program.contract {
                        while !contract.may_begin(program, *next) {
                            shuttle::thread::yield_now();
                        }
                        if contract.left_out(*next) {
                            contract.end(thread);
                            continue;
                        }
                        contract.begin(thread, *next);
                    }
                    call(&shared.0, *next, &clock, &mut made);
                    contract.end(thread);
                    // What the call retired is freed as soon as no guard covers it, so a
                    // walk that reaches it afterwards reads the mark.
                    kovan::flush();
                }
                at("done");
                made
            })
        })
        .collect();
    let made: Vec<Vec<Made>> = threads
        .into_iter()
        .map(|thread| thread.join().expect("a thread of the program"))
        .collect();
    if program.contract {
        // DataKept: a read at or above every watermark in use that finds a Put finds its value.
        let reads = made.iter().flatten();
        let gone: Vec<_> = reads
            .filter(|made| matches!((made.call, &made.answer), (GetD(_), Answer::Data(None))))
            .collect();
        assert!(gone.is_empty(), "a commit's data was gone: {gone:?}");
    }
    let mut at = vec![0; made.len()];
    assert!(
        explained(&made, &mut at, &store, &mut HashSet::new()),
        "no order of the calls gives these answers: {made:?}"
    );
    let shared = Arc::into_inner(shared).expect("every thread is joined");
    probe::settled(&shared.0, &kovan::pin());
    drop(shared);
    kovan::flush();
    assert_eq!(
        probe::ALIVE.load(Ordering::SeqCst),
        alive,
        "versions alive after the chain was dropped"
    );
}

/// The tests of this file count the versions alive in the process: one at a time.
fn serial() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A call that does not end is a failure: far more steps than any run of these programs.
const STEPS: usize = 200_000;

/// The program under random schedules, and under schedules with few changes of thread at
/// chosen steps, which reach the long stops a random one almost never makes.
fn explore(program: &'static Program, runs: usize) {
    let _serial = serial();
    let mut config = shuttle::Config::new();
    config.max_steps = shuttle::MaxSteps::FailAfter(STEPS);
    shuttle::Runner::new(RandomScheduler::new(runs), config.clone()).run(move || run(program));
    shuttle::Runner::new(PctScheduler::new(3, runs), config).run(move || run(program));
}

/// The program under one written schedule: the other steps as a random scheduler orders
/// them, a few times over.
fn directed(program: &'static Program, lines: &'static [Line]) {
    let _serial = serial();
    probe::STEP.get_or_init(|| at);
    let mut config = shuttle::Config::new();
    config.max_steps = shuttle::MaxSteps::FailAfter(STEPS);
    shuttle::Runner::new(RandomScheduler::new(200), config).run(move || {
        *SCRIPT.lock().expect("no thread panics with it") = Some(lines.to_vec());
        run(program);
        let left = SCRIPT.lock().expect("no thread panics with it").take();
        assert_eq!(
            left.map(|lines| lines.len()),
            Some(0),
            "lines of the schedule left"
        );
    });
}

/// The number of runs of each scheduler: `SHUTTLE_VERSIONS_RUNS`, or 20,000.
fn runs() -> usize {
    std::env::var("SHUTTLE_VERSIONS_RUNS")
        .ok()
        .and_then(|runs| runs.parse().ok())
        .unwrap_or(20_000)
}

macro_rules! contract {
    () => {
        false
    };
    (contract) => {
        true
    };
}

macro_rules! programs {
    ($($(#[$doc:meta])* $name:ident $([$contract:ident])?: $seed:expr; $($thread:expr),+;)+) => {
        $(
            $(#[$doc])*
            #[test]
            fn $name() {
                static PROGRAM: Program = Program {
                    seed: $seed,
                    threads: &[$($thread),+],
                    contract: contract!($($contract)?),
                };
                explore(&PROGRAM, runs());
            }
        )+
    };
}

/// A committed Put: its data, then its record.
const fn seeded(commit_ts: u64, start_ts: u64) -> [Call; 2] {
    [PutD(start_ts, start_ts), put(commit_ts, start_ts)]
}

const V2: [Call; 2] = seeded(2, 1);
const V4: [Call; 2] = seeded(4, 3);
const V6: [Call; 2] = seeded(6, 5);
const V8: [Call; 2] = seeded(8, 7);

/// A committed Put.
const S_ONE: &[Call] = &[V2[0], V2[1]];
/// Two.
const S_TWO: &[Call] = &[V2[0], V2[1], V6[0], V6[1]];
/// Three.
const S_THREE: &[Call] = &[V2[0], V2[1], V4[0], V4[1], V6[0], V6[1]];
/// Four.
const S_FOUR: &[Call] = &[V2[0], V2[1], V4[0], V4[1], V6[0], V6[1], V8[0], V8[1]];
/// Two, and a prewrite's data without its record.
const S_DATA: &[Call] = &[V2[0], V2[1], V6[0], V6[1], PutD(8, 8)];
const S_PEND: &[Call] = &[V2[0], V2[1], PutD(8, 8)];
const S_PREWRITTEN: &[Call] = &[V2[0], V2[1], PutD(3, 3)];
/// Deletes, each with its jump.
const S_DELETES: &[Call] = &[del(2, 1), del(4, 3), del(6, 5)];
const S_SEVEN: &[Call] = &[
    del(2, 1),
    del(4, 3),
    del(6, 5),
    del(8, 7),
    del(10, 9),
    del(12, 11),
    del(14, 13),
];
/// A commit under a Rollback record.
const S_RB: &[Call] = &[V2[0], V2[1], rb(6, 6)];
const S_LOW: &[Call] = &[V2[0], V2[1], rb(3, 3)];

programs! {
    /// The store as the crate uses it: the transactions that hold the key's lock one after
    /// the other (a commit, a rollback, a Delete, a commit), a collector, and readers.
    protocol[contract]: S_ONE;
        &[PutD(3, 3), put(5, 3), PutD(6, 6), DelD(6), del(8, 7), PutD(9, 9), put(11, 9)],
        &[GcW(5), GcD(5), GcW(9), GcD(9)],
        &[Rd(4), Rd(9)],
        &[Rd(6), Rd(12)];
    /// A commit and both collections beside reads below the watermark.
    below: S_ONE; &[PutD(3, 3), put(5, 3)], &[GcW(6), GcD(6)], &[Rd(4)], &[Rd(5)];
    /// The same with reads of the data by `start_ts`.
    below_data: S_ONE; &[PutD(3, 3), put(5, 3)], &[GcD(6), GcW(6)], &[GetD(1)], &[GetD(3)];
    /// Records put in any order by threads that hold no lock, a collection and a read.
    order: S_TWO; &[del(4, 3), del(8, 7)], &[del(5, 4)], &[GcW(6)], &[Lc(5)];
    /// Data put and deleted in any order, a collection of it and a read by `start_ts`.
    data: S_DATA; &[PutD(4, 4), DelD(8)], &[DelD(5)], &[GcD(6)], &[GetD(4)];
    /// A version put between two that are deleted at the same time.
    data_two: S_DATA; &[PutD(7, 7)], &[DelD(8)], &[DelD(5)], &[GetD(5)];
    /// A Put's data and record put while another thread deletes the data and puts a second
    /// record that names it, beside a collection of both lists.
    claim: S_ONE; &[PutD(3, 3), put(5, 3)], &[DelD(3), put(6, 3)], &[GcW(6), GcD(6)], &[Rd(5)];
    /// A version whose record a collection took and whose data is still there, a second
    /// record that names it, and reads that stand on it meanwhile.
    claim_again: S_PREWRITTEN; &[put(5, 3), del(8, 7), GcW(9)], &[put(6, 3)], &[Lw(7), Lw(9)];
    /// The data of a committed version put again by two threads and deleted by one, with
    /// reads by `start_ts` and by the record.
    replace: S_TWO; &[PutD(5, 51), DelD(5)], &[PutD(5, 52)], &[GetD(5), Rd(6)];
    /// The same beside a collection that cuts at that version.
    replace_cut: S_TWO; &[PutD(5, 51)], &[PutD(5, 52)], &[GcD(7), GcW(7)], &[Rd(6)];
    /// Two collections of one key at once, a read below and one above both watermarks.
    collections: S_FOUR; &[GcW(5), GcD(5)], &[GcW(8), GcD(8)], &[Rd(3), Rd(9)];
    /// A record put under the watermarks of two collections that run, and a read down there.
    put_under: S_FOUR; &[GcW(5)], &[GcW(8)], &[del(3, 2)], &[Lw(3)];
    /// The same of the data.
    put_data_under: S_FOUR; &[GcD(5)], &[GcD(8)], &[PutD(2, 2)], &[GetD(1)];
    /// Seven records with their jumps, puts at the head that add longer ones, two
    /// collections, and reads below and above them.
    jumps: S_SEVEN; &[del(16, 15), del(18, 17), del(20, 19)], &[GcW(9), GcW(15)], &[Lw(3), Lw(13)];
    /// A put and then a read below everything, beside puts at the head and two collections.
    far: S_DELETES; &[del(8, 7), del(10, 9)], &[GcW(5), GcW(11)], &[del(1, 1), Lw(1)];
    /// A record put over another of the same `commit_ts`: a Rollback over a commit, a commit
    /// over that.
    equal: S_TWO; &[rb(6, 6), del(6, 4)], &[GcW(7), GcW(7)], &[Lc(7)], &[Lw(6)];
    /// Commits put above and below a Rollback record, out of order, beside reads that pass
    /// over it.
    rollback: S_RB; &[del(7, 5), del(5, 4)], &[Lc(8), Rd(7)], &[GcW(8)];
    /// A read that passes over one Rollback record after the other while two collections cut
    /// below commits put above them.
    twice: S_LOW; &[del(5, 4), rb(6, 6), del(7, 7)], &[GcW(5), GcW(7)], &[Lc(9)];
    /// Puts, a replacement, deletions and a collection beside a read: every call ends,
    /// whichever thread the schedule leaves standing in the middle of its own.
    alone: S_TWO; &[GetD(1), PutD(4, 4), DelD(1)], &[DelD(5)], &[PutD(5, 51), GcD(6)];

    // The programs of the model's mutations, no longer than they need.

    /// A version deleted while another is put behind it.
    unlink: S_TWO; &[DelD(5)], &[PutD(3, 3)], &[GetD(3)];
    /// A rollback's version deleted beside a read of the one under it.
    retire: S_PEND; &[DelD(8)], &[GetD(1)];
    /// A read at the watermark beside a collection of both lists.
    cut: S_TWO; &[GcW(5), GcD(5)], &[Rd(5)];
    /// The same beside a collection of the data alone.
    cut_data: S_TWO; &[GcD(5)], &[Rd(5)];
    /// A put below everything, whose place a collection freezes after two puts at the head.
    far_put: S_DELETES; &[del(8, 7), del(10, 9), GcW(11)], &[del(1, 1)];
    /// A read below a collection of all but the three newest of seven.
    jump: S_SEVEN; &[GcW(11)], &[Lw(3)];
    /// A put at the head beside a collection of all but its predecessor.
    push: S_DELETES; &[GcW(7)], &[del(8, 7)];
    /// A record put under a watermark beside the collection.
    behind_cut: S_THREE; &[GcW(7)], &[del(3, 2)];
    /// The same, and a walk behind it.
    through: S_DELETES; &[GcW(7)], &[del(3, 2)], &[Lw(1)];
    /// The records collected, and the data asked for.
    one_list: S_TWO; &[GcW(7)], &[GetD(1)];
    /// Two records that name one version.
    two_records: S_PREWRITTEN; &[put(5, 3)], &[put(6, 3)];
    /// A committed version's data put again; two reads after one another.
    replaced: S_TWO; &[PutD(5, 51)], &[GetD(5), Rd(6)];
    /// A committed version's data deleted; two reads after one another.
    deleted: S_TWO; &[DelD(5)], &[GetD(5), Rd(6)];
    /// A Rollback put over a commit, and a read of the latest commit.
    rolled: S_TWO; &[rb(6, 6)], &[Lc(7)];
    /// Two neighbours deleted, and a version put between them.
    neighbours: S_THREE; &[DelD(5)], &[DelD(3)], &[PutD(4, 4)];
}

/// A read of the latest commit whose first walk passes over the Rollback record at 3 and
/// ends where a collection cut, and whose second passes over the one at 6 and ends where the
/// next collection cut: both end at nothing, behind two different records, so the walk is
/// made a third time (`rollback_end_alone`).
#[test]
fn two_walks_that_end_at_nothing_behind_two_rollback_records_are_not_alike() {
    static PROGRAM: Program = Program {
        seed: S_LOW,
        threads: &[
            &[del(5, 4), rb(6, 6), del(7, 7)],
            &[GcW(5), GcW(7)],
            &[Lc(9)],
        ],
        contract: false,
    };
    directed(
        &PROGRAM,
        &[
            // The read's first walk has the Rollback record at 3 as its head.
            Go(2, "call"),
            Arrive(2, "RH"),
            // The commit at 5 and the Rollback record at 6, then a collection below 5.
            Go(0, "call"),
            Go(0, "call"),
            Arrive(0, "call"),
            Go(1, "call"),
            Arrive(1, "call"),
            // The first walk ends behind the record at 3; the second has the one at 6.
            Go(2, "RH"),
            Arrive(2, "RH"),
            // The commit at 7, and a collection below it.
            Go(0, "call"),
            Arrive(0, "done"),
            Go(1, "call"),
            Arrive(1, "done"),
            // The second walk ends behind the record at 6.
            Go(2, "RH"),
        ],
    );
}

/// A read of the latest commit that stands at the Rollback record put over the commit of its
/// own `commit_ts`, while a commit goes in above both and a collection cuts below that one:
/// the walk passed over a Rollback record, so it is made again (`rollback_jumped_over`: by
/// the record's jump it would stand at the commit behind it, and know of no record passed).
#[test]
fn a_walk_leaves_a_rollback_record_by_its_link_and_knows_it_passed_one() {
    static PROGRAM: Program = Program {
        seed: S_TWO,
        threads: &[&[rb(6, 6), del(6, 4)], &[GcW(7)], &[Lc(7)]],
        contract: false,
    };
    directed(
        &PROGRAM,
        &[
            // The Rollback record at 6, over the commit at 6.
            Go(0, "call"),
            Arrive(0, "call"),
            // The read is about to leave a record by its link.
            Go(2, "call"),
            Arrive(2, "RN"),
            // The Delete at 6 above both, and a collection that keeps it alone.
            Go(0, "call"),
            Arrive(0, "done"),
            Go(1, "call"),
            Arrive(1, "done"),
            Go(2, "RN"),
        ],
    );
}

/// A read that stands at the record at 4 while the record at 3 is put behind it, in a later
/// epoch than the read's, and a collection takes both: the link the read then loads is null,
/// so it does not go on to the record at 3, which its guard does not cover
/// (`freeze_keeps_link`).
#[test]
fn a_walk_at_a_record_a_collection_took_does_not_go_on_to_one_born_later() {
    static PROGRAM: Program = Program {
        seed: S_DELETES,
        threads: &[&[GcW(7)], &[del(3, 2)], &[Lw(3)], &[PutD(9, 9), DelD(9)]],
        contract: false,
    };
    directed(
        &PROGRAM,
        &[
            // The read stands at the record at 4, about to load its link.
            Go(2, "call"),
            Arrive(2, "RN"),
            // A version is retired: the epoch moves on.
            Go(3, "call"),
            Go(3, "call"),
            Arrive(3, "done"),
            // The record at 3, then the collection that keeps the one at 6 alone.
            Go(1, "call"),
            Arrive(1, "done"),
            Go(0, "call"),
            Arrive(0, "done"),
            Go(2, "RN"),
        ],
    );
}

/// A read that begins while a deleted version is still the head of the data: the version is
/// retired after the exchange that takes it off, so the read's guard covers it
/// (`retire_before_unlink`).
#[test]
fn a_version_is_retired_once_it_is_off_the_data() {
    static PROGRAM: Program = Program {
        seed: S_PEND,
        threads: &[&[DelD(8)], &[GetD(1)]],
        contract: false,
    };
    directed(
        &PROGRAM,
        &[
            // The version at 8 has left the data and is still linked.
            Go(0, "call"),
            Arrive(0, "DU"),
            // The read has it as the head.
            Go(1, "call"),
            Arrive(1, "DH"),
            // It is taken off, and the deleter's guard is gone.
            Go(0, "DU"),
            Arrive(0, "done"),
            Go(1, "DH"),
        ],
    );
}
