//! kovan's reclamation through its raw interface: `Atomic`, `pin`, `retire`, `flush`.
//!
//! What is checked, and where kovan says so:
//!
//! - A value loaded under a guard is not freed while that guard lives, whatever is retired
//!   and flushed meanwhile and in whatever order the thread's other guards drop
//!   (`Atomic::load`; `Guard`: a thread's reservation is active while it holds a guard).
//! - A thread with no live guard holds nothing back: after a `flush` with no guard held,
//!   every value the thread retired is dropped (crate docs, "Quiescence"; `flush`: "it
//!   returns holding no retired node").
//! - Every retired value is dropped exactly once.
//! - `Atomic::compare_exchange` exchanges exactly when the expected pointer is the present
//!   one, and answers the pointer it found.
//! - The same holds with readers on any number of threads at once, more than the slot groups
//!   of one page of the thread table, each on a stack of any size (CHANGELOG 0.2.7: the
//!   first use of kovan runs on a small stack).

use ephyra::prelude::*;
use kovan::{Atomic, Guard, RetiredNode, Shared, flush, pin, retire};
use kovan_pbt_ephyra::{DEADLINE, Gate, Ledger, Tracked, said, serial, together};
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;

const CELLS: usize = 4;

/// A node as `retire` wants it: boxed, its `RetiredNode` first.
#[repr(C)]
struct Node {
    _retired: RetiredNode,
    value: Tracked,
}

fn node(value: Tracked) -> *mut Node {
    Box::into_raw(Box::new(Node {
        _retired: RetiredNode::new(),
        value,
    }))
}

fn shared<'g>(node: *mut Node) -> Shared<'g, Node> {
    // SAFETY: null, or a node of this test that no one has retired yet.
    unsafe { Shared::from_raw(node) }
}

fn retire_node(node: *mut Node) {
    if !node.is_null() {
        // SAFETY: a boxed `Node`, whose first field is its `RetiredNode`, unlinked from the
        // one cell that named it by the caller, which retires it here and nowhere else.
        unsafe { retire(node) };
    }
}

/// Where the node an exchange replaced is retired.
#[derive(Debug, Clone, Copy, Arbitrary)]
enum Retire {
    AfterTheGuard,
    UnderTheGuard,
}

/// Puts `new` in `cell` and retires the node it replaced.
fn exchange(cell: &Atomic<Node>, new: *mut Node, place: Retire) {
    let guard = pin();
    let old = cell.swap(shared(new), Ordering::AcqRel, &guard).as_raw();
    match place {
        Retire::AfterTheGuard => {
            drop(guard);
            retire_node(old);
        }
        Retire::UnderTheGuard => {
            retire_node(old);
            drop(guard);
        }
    }
}

/// A value read under a guard: what it was then, and where.
struct Seen {
    id: u64,
    tag: u64,
    node: *const Node,
}

/// Loads `cell` under `guard` and reads the value it names, if any.
fn look(cell: &Atomic<Node>, guard: &Guard) -> Option<Seen> {
    let loaded = cell.load(Ordering::Acquire, guard);
    // SAFETY: loaded under `guard`, which outlives the reference.
    let node = unsafe { loaded.as_ref() }?;
    Some(Seen {
        id: node.value.id(),
        tag: node.value.tag(),
        node,
    })
}

/// [`look`], failing when the value it found was freed already.
fn read(cell: &Atomic<Node>, guard: &Guard, ledger: &Ledger) -> Option<Seen> {
    let seen = look(cell, guard)?;
    assert!(
        ledger.is_alive(seen.id),
        "a cell named a value already freed"
    );
    Some(seen)
}

/// Whether the value `seen` was read from is still the one it was.
///
/// # Safety
///
/// The guard `seen` was read under is alive.
unsafe fn kept(seen: &Seen, ledger: &Ledger) -> bool {
    // SAFETY: the caller's contract: the node is protected by a live guard.
    ledger.is_alive(seen.id) && unsafe { (*seen.node).value.tag() } == seen.tag
}

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Cell(#[ephyra(gen = gens::int(0usize..=CELLS - 1))] usize);

#[derive(Debug, Clone, Arbitrary)]
enum Step {
    Pin,
    Load(Cell),
    Replace(Cell, Retire),
    Empty(Cell, Retire),
    /// Against the present pointer when the flag is set, against another one otherwise.
    CompareExchange(Cell, bool),
    Unpin(#[ephyra(gen = gens::int(0usize..=7))] usize),
    Flush,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn a_guard_keeps_what_it_loaded_and_a_flush_with_no_guard_frees_the_rest(
    #[ephyra(gen = gens::vec(any::<Step>()).len(0..=64))] steps: Vec<Step>,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let cells: [Atomic<Node>; CELLS] = std::array::from_fn(|_| Atomic::null());
    // The node each cell names: null for an empty cell.
    let mut model = [ptr::null_mut::<Node>(); CELLS];
    let mut held: Vec<(Guard, Vec<Seen>)> = Vec::new();
    let mut tags = 0u64;
    let mut fresh = || {
        tags += 1;
        node(ledger.make(tags))
    };

    for (at, step) in steps.iter().enumerate() {
        match *step {
            Step::Pin => held.push((pin(), Vec::new())),
            Step::Load(Cell(cell)) => {
                if let Some((guard, seen)) = held.last_mut() {
                    let loaded = cells[cell].load(Ordering::Acquire, guard).as_raw();
                    assert_eq!(loaded, model[cell], "step {at}: a load found another node");
                    seen.extend(read(&cells[cell], guard, &ledger));
                }
            }
            Step::Replace(Cell(cell), place) => {
                let new = fresh();
                exchange(&cells[cell], new, place);
                model[cell] = new;
            }
            Step::Empty(Cell(cell), place) => {
                exchange(&cells[cell], ptr::null_mut(), place);
                model[cell] = ptr::null_mut();
            }
            Step::CompareExchange(Cell(cell), with_present) => {
                let new = fresh();
                let present = model[cell];
                // A pointer the cell does not hold: the new node itself, which nothing names
                // yet, or null for a full cell.
                let other = if present.is_null() {
                    new
                } else {
                    ptr::null_mut()
                };
                let expected = if with_present { present } else { other };
                let guard = pin();
                let outcome = cells[cell]
                    .compare_exchange(
                        shared(expected),
                        shared(new),
                        Ordering::AcqRel,
                        Ordering::Acquire,
                        &guard,
                    )
                    .map(|found| found.as_raw())
                    .map_err(|found| found.as_raw());
                drop(guard);
                if with_present {
                    assert_eq!(
                        outcome,
                        Ok(present),
                        "step {at}: an exchange against the present pointer lost"
                    );
                    retire_node(present);
                    model[cell] = new;
                } else {
                    assert_eq!(
                        outcome,
                        Err(present),
                        "step {at}: an exchange against another pointer won"
                    );
                    // SAFETY: boxed by `node` and never published.
                    drop(unsafe { Box::from_raw(new) });
                }
            }
            Step::Unpin(which) => {
                if !held.is_empty() {
                    drop(held.remove(which % held.len()));
                }
            }
            Step::Flush => {
                flush();
                if held.is_empty() {
                    let named = model.iter().filter(|node| !node.is_null()).count();
                    assert_eq!(
                        ledger.live(),
                        named,
                        "step {at}: a flush with no guard held left retired values alive"
                    );
                }
            }
        }
        for (_, seen) in &held {
            for value in seen {
                // SAFETY: `value` was read under the guard beside it, which is alive.
                assert!(
                    unsafe { kept(value, &ledger) },
                    "step {at}: {step:?} freed or changed a value a live guard had loaded"
                );
            }
        }
    }

    drop(held);
    for cell in &cells {
        exchange(cell, ptr::null_mut(), Retire::AfterTheGuard);
    }
    ledger.settle(0, "after the last guard dropped");
}

#[derive(Debug, Clone, Arbitrary)]
enum Act {
    Read(Cell),
    /// Reads, keeps the guard over the thread's next act, then reads the value again.
    ReadAndHold(Cell),
    Write(Cell, Retire),
    Flush,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn readers_keep_what_they_loaded_while_other_threads_retire(
    #[ephyra(gen = gens::vec(gens::vec(any::<Act>()).len(0..=48)).len(1..=4))] threads: Vec<
        Vec<Act>,
    >,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let cells: [Atomic<Node>; CELLS] =
        std::array::from_fn(|cell| Atomic::new(node(ledger.make(cell as u64))));

    together(threads, |thread, acts| {
        let mut held: Option<(Guard, Seen)> = None;
        for (at, act) in acts.into_iter().enumerate() {
            let before = held.take();
            match act {
                Act::Read(Cell(cell)) => {
                    let guard = pin();
                    read(&cells[cell], &guard, &ledger);
                }
                Act::ReadAndHold(Cell(cell)) => {
                    let guard = pin();
                    held = read(&cells[cell], &guard, &ledger).map(|seen| (guard, seen));
                }
                Act::Write(Cell(cell), place) => {
                    let tag = ((thread as u64 + 1) << 32) | at as u64;
                    exchange(&cells[cell], node(ledger.make(tag)), place);
                }
                Act::Flush => flush(),
            }
            if let Some((guard, seen)) = before {
                // SAFETY: `seen` was read under `guard`, dropped only below.
                assert!(
                    unsafe { kept(&seen, &ledger) },
                    "thread {thread} act {at}: a value was freed or changed under its reader"
                );
                drop(guard);
            }
        }
    });

    for cell in &cells {
        exchange(cell, ptr::null_mut(), Retire::AfterTheGuard);
    }
    ledger.settle(0, "after every thread ended");
}

/// How many readers hold a guard at once. A page of the thread table holds the slot groups of
/// 128 threads: the sizes around it and around two pages come up often.
fn crowd_sizes() -> impl Gen<Value = usize> {
    gens::frequency(vec![
        (3, gens::int(1usize..=300).boxed()),
        (
            2,
            gens::pick_from(vec![1usize, 2, 127, 128, 129, 255, 256, 257]).boxed(),
        ),
    ])
}

#[derive(Debug, Clone, Arbitrary)]
struct Crowd {
    #[ephyra(gen = crowd_sizes())]
    readers: usize,
    #[ephyra(gen = gens::pick_from(vec![32usize, 64, 256, 2048]))]
    stack_kib: usize,
    #[ephyra(gen = gens::int(1usize..=200))]
    retired: usize,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 48)]
fn readers_on_any_number_of_threads_and_any_stack_keep_what_they_loaded(crowd: Crowd) {
    let _serial = serial();
    let ledger = Ledger::new();
    let first = ledger.make(0);
    let first_id = first.id();
    let cell = Arc::new(Atomic::new(node(first)));
    // Where every reader waits, its guard held, while the values are retired under it.
    let loaded = Arc::new(Gate::default());

    let mut refused = None;
    let mut readers = Vec::with_capacity(crowd.readers);
    for _ in 0..crowd.readers {
        let (cell, ledger) = (Arc::clone(&cell), Arc::clone(&ledger));
        let loaded = Arc::clone(&loaded);
        let reader = thread::Builder::new()
            .stack_size(crowd.stack_kib * 1024)
            .spawn(move || {
                // The thread's first pin: it claims an ID and, for the first thread of a
                // page, builds the page.
                let guard = pin();
                let seen = look(&cell, &guard);
                // Carried out, not asserted here: a reader that failed on its way to the
                // gate is one the others would wait for.
                let alive_when_loaded = seen.as_ref().map(|seen| ledger.is_alive(seen.id));
                loaded.wait();
                // SAFETY: read under `guard`, dropped only below.
                let kept = seen.map(|seen| (seen.id, unsafe { kept(&seen, &ledger) }));
                drop(guard);
                (alive_when_loaded, kept)
            });
        match reader {
            Ok(reader) => readers.push(reader),
            Err(error) => {
                refused = Some(error);
                break;
            }
        }
    }

    let all_loaded = refused.is_none() && loaded.filled(crowd.readers);
    let mut alive_under_the_readers = false;
    if all_loaded {
        for tag in 1..=crowd.retired as u64 {
            exchange(&cell, node(ledger.make(tag)), Retire::AfterTheGuard);
        }
        flush();
        alive_under_the_readers = ledger.is_alive(first_id);
    }
    // Opened before anything is asserted: a failure leaves no reader waiting.
    loaded.open(true);
    let found: Vec<_> = readers.into_iter().map(|reader| reader.join()).collect();

    if let Some(error) = refused {
        panic!(
            "reader {} of {} did not start: {error}",
            found.len(),
            crowd.readers
        );
    }
    let mut ended = Vec::with_capacity(found.len());
    for (reader, found) in found.into_iter().enumerate() {
        match found {
            Ok(found) => ended.push(found),
            Err(panic) => panic!("reader {reader}: {}", said(panic.as_ref())),
        }
    }
    assert!(
        all_loaded,
        "the {} readers did not all load in {DEADLINE:?}",
        crowd.readers
    );
    assert!(
        alive_under_the_readers,
        "the value {} readers had loaded was freed under them",
        crowd.readers
    );
    for (reader, found) in ended.into_iter().enumerate() {
        assert_eq!(
            found,
            (Some(true), Some((first_id, true))),
            "reader {reader} of {} found the value freed (first), or lost it under its guard",
            crowd.readers
        );
    }
    exchange(&cell, ptr::null_mut(), Retire::AfterTheGuard);
    ledger.settle(0, "after the readers left");
}
