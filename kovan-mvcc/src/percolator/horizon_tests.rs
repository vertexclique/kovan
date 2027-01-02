//! `gc_watermark` beside `Txn::safe_read_ts`, where the order of two steps decides: each test
//! runs another thread's part at one place of this thread's call, and then reads at the answer
//! the transaction was given (`proofs/tla/mvcc`: the rules that break `PinnedRead`).

use super::*;
use alloc::boxed::Box;
use alloc::rc::Rc;
use core::cell::{Cell, RefCell};

/// A place of this thread's calls.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    /// `gc_watermark` was called.
    Called,
    /// Its first walk of the active registry ended.
    Walked,
    /// Its walk of the writers in flight ended.
    Scanned,
    /// `Txn::safe_read_ts` has its answer and has not stored it.
    Asked,
}

/// What a test does at a place.
type Part = (Step, Box<dyn FnOnce()>);

std::thread_local! {
    /// The parts of this thread's next calls, each run once by the first call that comes to
    /// its place.
    static PARTS: RefCell<Vec<Part>> = const { RefCell::new(Vec::new()) };
}

pub(super) fn at(step: Step) {
    let part = PARTS.with_borrow_mut(|parts| {
        let next = parts.iter().position(|(place, _)| *place == step)?;
        Some(parts.remove(next).1)
    });
    if let Some(part) = part {
        part();
    }
}

fn beside(step: Step, part: impl FnOnce() + 'static) {
    PARTS.with_borrow_mut(|parts| parts.push((step, Box::new(part))));
}

fn every_part_ran() {
    assert!(
        PARTS.with_borrow(Vec::is_empty),
        "a call did not come to the place of a part"
    );
}

const KEY: &[u8] = b"k";

fn external() -> Rc<KovanMVCC> {
    let mut db = KovanMVCC::new();
    db.set_external_apply(true);
    Rc::new(db)
}

/// Commits `value` under [`KEY`], registered in flight as the embedder registers a writer,
/// and answers its id and `start_ts`. The writer stays in flight.
fn commit(db: &KovanMVCC, value: &[u8]) -> (u128, u64) {
    let mut txn = db.begin();
    let (id, start_ts) = (txn.txn_id(), txn.start_ts());
    db.inflight_writes.register(id, start_ts);
    txn.write(KEY, value.to_vec()).expect("buffered");
    txn.commit().expect("no rival");
    (id, start_ts)
}

/// A collection of [`KEY`] at the database's watermark, which it answers.
fn collect(db: &KovanMVCC) -> u64 {
    let watermark = db.gc_watermark();
    db.storage.gc_writes(KEY, watermark);
    db.storage.gc_data(KEY, watermark);
    watermark
}

fn at_ts(db: &KovanMVCC, ts: u64) -> Option<Vec<u8>> {
    db.storage
        .read_committed(KEY, ts)
        .expect("the version of the snapshot is there")
}

fn reader(db: &KovanMVCC) -> Txn {
    db.begin_with_isolation(IsolationLevel::RepeatableRead)
}

#[test]
fn a_registry_is_used_from_its_first_writer_on() {
    let writers = InflightWriteRegistry::new();
    assert!(!writers.used());
    writers.register(1, 5);
    assert!(writers.used());
    writers.unregister(1);
    assert!(
        writers.used(),
        "a writer was registered, and a reader may have met it"
    );
}

/// The first walk meets the reader at its `start_ts`, and the writer above its later answer
/// is applied before the walk of the writers: only the second walk meets the answer.
#[test]
fn a_writer_applied_between_the_walks_leaves_the_answer_held() {
    let db = external();
    db.mark_txn_applied(commit(&db, b"v1").0);
    let (second, start_ts) = commit(&db, b"v2");
    let asks = Rc::new(RefCell::new(reader(&db)));
    let answer = Rc::new(Cell::new(0));
    beside(Step::Walked, {
        let (db, asks, answer) = (Rc::clone(&db), Rc::clone(&asks), Rc::clone(&answer));
        move || {
            answer.set(asks.borrow_mut().safe_read_ts());
            db.mark_txn_applied(second);
        }
    });
    let watermark = collect(&db);
    every_part_ran();
    assert_eq!(answer.get(), start_ts - 1);
    assert_eq!(watermark, answer.get(), "the second walk met the answer");
    assert_eq!(at_ts(&db, answer.get()), Some(b"v1".to_vec()));
}

/// The writer is applied and a whole watermark is taken between the transaction's walk of
/// the writers and the store of its answer: the walks meet the transaction asking.
#[test]
fn a_watermark_taken_while_a_transaction_asks_collects_nothing() {
    let db = external();
    db.mark_txn_applied(commit(&db, b"v1").0);
    let (second, start_ts) = commit(&db, b"v2");
    let mut asks = reader(&db);
    let watermark = Rc::new(Cell::new(u64::MAX));
    beside(Step::Asked, {
        let (db, watermark) = (Rc::clone(&db), Rc::clone(&watermark));
        move || {
            db.mark_txn_applied(second);
            watermark.set(collect(&db));
        }
    });
    let horizon = asks.safe_read_ts();
    every_part_ran();
    assert_eq!(horizon, start_ts - 1);
    assert_eq!(
        watermark.get(),
        ASKING,
        "the walks met the transaction asking"
    );
    assert_eq!(at_ts(&db, horizon), Some(b"v1".to_vec()));
    assert_eq!(collect(&db), horizon, "the answer is held from here on");
    assert_eq!(at_ts(&db, horizon), Some(b"v1".to_vec()));
}

/// A writer registers in flight after the walk of the writers and leaves the active registry
/// before the second walk: the first walk met it.
#[test]
fn a_writer_that_registers_after_the_walk_of_the_writers_was_met_before() {
    let db = external();
    db.mark_txn_applied(commit(&db, b"v1").0);
    let mut long = db.begin();
    let start_ts = long.start_ts();
    // A commit above the long writer's `start_ts`, which a reader below it does not see.
    db.mark_txn_applied(commit(&db, b"v2").0);
    beside(Step::Scanned, {
        let db = Rc::clone(&db);
        move || {
            db.inflight_writes.register(long.txn_id(), start_ts);
            long.write("other", b"x".to_vec()).expect("buffered");
            long.commit().expect("no rival");
        }
    });
    let watermark = collect(&db);
    every_part_ran();
    assert!(watermark <= start_ts, "the first walk met the writer");
    let mut asks = reader(&db);
    let horizon = asks.safe_read_ts();
    assert_eq!(horizon, start_ts - 1);
    assert_eq!(at_ts(&db, horizon), Some(b"v1".to_vec()));
}

/// The first writer ever registered registers, commits and leaves the active registry after
/// `gc_watermark` was called: the registry of writers is asked after the walk, not before.
#[test]
fn a_first_writer_registered_after_the_call_began_is_waited_for() {
    let db = external();
    let mut first = db.begin();
    first.write(KEY, b"v1".to_vec()).expect("buffered");
    first.commit().expect("no rival");
    assert!(!db.inflight_writes.used());
    let mut long = db.begin();
    let start_ts = long.start_ts();
    beside(Step::Called, {
        let db = Rc::clone(&db);
        move || {
            db.inflight_writes.register(long.txn_id(), start_ts);
            long.write(KEY, b"v2".to_vec()).expect("buffered");
            long.commit().expect("no rival");
        }
    });
    let watermark = collect(&db);
    every_part_ran();
    assert!(watermark <= start_ts, "the writer in flight is waited for");
    let mut asks = reader(&db);
    let horizon = asks.safe_read_ts();
    assert_eq!(horizon, start_ts - 1);
    assert_eq!(at_ts(&db, horizon), Some(b"v1".to_vec()));
}
