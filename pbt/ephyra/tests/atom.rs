//! `Atom` and `AtomOption` against a plain value.
//!
//! What is checked, and where kovan says so:
//!
//! - Every read (`load`, `load_clone`, `peek`, a projection of `map`) answers the value last
//!   written, and every write answers what its documentation says: `swap` the value it
//!   replaced, in its node and not a copy; `compare_and_swap` `Ok` exactly when the guard it
//!   is given holds the present value, and otherwise the rejected value itself; `rcu` one
//!   call of its closure when no other thread writes.
//! - "The returned `AtomGuard` keeps the value alive; it will not be reclaimed until the
//!   guard is dropped" (`Atom::load`), and a `Removed` keeps its value until it drops
//!   (`Removed`), whatever is written and flushed meanwhile.
//! - Every value that enters an atom leaves it exactly once (kovan's `tests/ownership.rs`
//!   states the same for a fixed sequence).
//! - `rcu` "atomically applies a transformation": no increment made through it is lost,
//!   whatever the threads.

use ephyra::prelude::*;
use kovan::{Atom, AtomGuard, AtomOption, Removed, flush};
use kovan_pbt_ephyra::{Ledger, Tracked, serial, together};

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Tag(#[ephyra(gen = gens::int(0u64..=99))] u64);

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Pick(#[ephyra(gen = gens::int(0usize..=7))] usize);

/// A value by its id and tag: the same value, not an equal one.
type Value = (u64, u64);

fn value(tracked: &Tracked) -> Value {
    (tracked.id(), tracked.tag())
}

/// Fails unless every value in `held` is alive and reads as it did when it was taken.
fn assert_kept<H: std::ops::Deref<Target = Tracked>>(
    ledger: &Ledger,
    held: &[(H, Value)],
    what: &str,
    at: usize,
) {
    for (holder, taken) in held {
        assert!(
            ledger.is_alive(taken.0),
            "step {at}: the value of a live {what} was freed"
        );
        assert_eq!(
            value(holder),
            *taken,
            "step {at}: a live {what} reads another value"
        );
    }
}

#[derive(Debug, Clone, Arbitrary)]
enum AtomStep {
    Load,
    LoadClone,
    Peek,
    Project,
    Store(Tag),
    Swap(Tag),
    /// Against a guard loaded for it.
    CompareAndSwap(Tag),
    /// Against a guard held since an earlier step.
    CompareAndSwapHeld(Pick, Tag),
    /// Adds to the present value.
    Rcu(Tag),
    DropGuard(Pick),
    DropRemoved(Pick),
    Flush,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn an_atom_follows_a_plain_value_and_keeps_what_its_guards_hold(
    #[ephyra(gen = gens::vec(any::<AtomStep>()).len(0..=64))] steps: Vec<AtomStep>,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let first = ledger.make(0);
    let mut present = value(&first);
    let atom = Atom::new(first);
    let mut guards: Vec<(AtomGuard<'_, Tracked>, Value)> = Vec::new();
    let mut removed: Vec<(Removed<Tracked>, Value)> = Vec::new();

    for (at, step) in steps.iter().enumerate() {
        match *step {
            AtomStep::Load => {
                let guard = atom.load();
                assert_eq!(value(&guard), present, "step {at}: load");
                guards.push((guard, present));
            }
            AtomStep::LoadClone => {
                let clone = atom.load_clone();
                assert_eq!(clone.tag(), present.1, "step {at}: load_clone");
                assert_ne!(clone.id(), present.0, "step {at}: load_clone made no clone");
            }
            AtomStep::Peek => {
                assert_eq!(atom.peek(value), present, "step {at}: peek");
            }
            AtomStep::Project => {
                let tag = atom.map(|tracked| &tracked.tag);
                assert_eq!(*tag.load(), present.1, "step {at}: a projection");
            }
            AtomStep::Store(Tag(tag)) => {
                let new = ledger.make(tag);
                present = value(&new);
                atom.store(new);
            }
            AtomStep::Swap(Tag(tag)) => {
                let new = ledger.make(tag);
                let replaced = present;
                present = value(&new);
                let old = atom.swap(new);
                assert_eq!(value(&old), replaced, "step {at}: swap");
                removed.push((old, replaced));
            }
            AtomStep::CompareAndSwap(Tag(tag)) => {
                let new = ledger.make(tag);
                let new_value = value(&new);
                let current = atom.load();
                let won = atom.compare_and_swap(&current, new);
                let guard = won.unwrap_or_else(|_| {
                    panic!("step {at}: a compare-and-swap with the present value lost")
                });
                assert_eq!(value(&guard), new_value, "step {at}: the winner's guard");
                present = new_value;
                guards.push((guard, new_value));
            }
            AtomStep::CompareAndSwapHeld(Pick(pick), Tag(tag)) => {
                if !guards.is_empty() {
                    let new = ledger.make(tag);
                    let new_value = value(&new);
                    let (current, loaded) = &guards[pick % guards.len()];
                    let is_present = *loaded == present;
                    match atom.compare_and_swap(current, new) {
                        Ok(guard) => {
                            assert!(
                                is_present,
                                "step {at}: a compare-and-swap with a replaced value won"
                            );
                            assert_eq!(value(&guard), new_value, "step {at}: the winner's guard");
                            present = new_value;
                        }
                        Err(back) => {
                            assert!(
                                !is_present,
                                "step {at}: a compare-and-swap with the present value lost"
                            );
                            assert_eq!(
                                value(&back),
                                new_value,
                                "step {at}: the loser was handed another value back"
                            );
                        }
                    }
                }
            }
            AtomStep::Rcu(Tag(add)) => {
                let mut calls = 0;
                atom.rcu(|now| {
                    calls += 1;
                    ledger.make(now.tag() + add)
                });
                assert_eq!(calls, 1, "step {at}: rcu ran its closure again unopposed");
                assert_ne!(
                    atom.peek(Tracked::id),
                    present.0,
                    "step {at}: rcu wrote nothing"
                );
                present = (atom.peek(Tracked::id), present.1 + add);
                assert_eq!(atom.peek(value), present, "step {at}: rcu");
            }
            AtomStep::DropGuard(Pick(pick)) => {
                if !guards.is_empty() {
                    drop(guards.remove(pick % guards.len()));
                }
            }
            AtomStep::DropRemoved(Pick(pick)) => {
                if !removed.is_empty() {
                    drop(removed.remove(pick % removed.len()));
                }
            }
            AtomStep::Flush => {
                flush();
                if guards.is_empty() && removed.is_empty() {
                    assert_eq!(
                        ledger.live(),
                        1,
                        "step {at}: a flush with nothing held left replaced values alive"
                    );
                }
            }
        }
        assert!(
            ledger.is_alive(present.0),
            "step {at}: the present value was freed"
        );
        assert_kept(&ledger, &guards, "guard", at);
        assert_kept(&ledger, &removed, "removed value", at);
    }

    drop(guards);
    drop(removed);
    let last = atom.into_inner();
    assert_eq!(value(&last), present, "into_inner");
    drop(last);
    ledger.settle(0, "after the atom was consumed");
}

#[derive(Debug, Clone, Arbitrary)]
enum OptionStep {
    Load,
    IsSome,
    StoreSome(Tag),
    StoreNone,
    Take,
    DropGuard(Pick),
    DropRemoved(Pick),
    Flush,
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn an_atom_option_follows_a_plain_option_and_keeps_what_its_guards_hold(
    start_full: bool,
    #[ephyra(gen = gens::vec(any::<OptionStep>()).len(0..=64))] steps: Vec<OptionStep>,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let mut present: Option<Value> = None;
    let atom = if start_full {
        let first = ledger.make(0);
        present = Some(value(&first));
        AtomOption::some(first)
    } else {
        AtomOption::none()
    };
    let mut guards: Vec<(AtomGuard<'_, Tracked>, Value)> = Vec::new();
    let mut removed: Vec<(Removed<Tracked>, Value)> = Vec::new();

    for (at, step) in steps.iter().enumerate() {
        match *step {
            OptionStep::Load => {
                let guard = atom.load();
                assert_eq!(
                    guard.as_ref().map(|guard| value(guard)),
                    present,
                    "step {at}: load"
                );
                guards.extend(guard.zip(present));
            }
            OptionStep::IsSome => {
                assert_eq!(atom.is_some(), present.is_some(), "step {at}: is_some");
                assert_eq!(atom.is_none(), present.is_none(), "step {at}: is_none");
            }
            OptionStep::StoreSome(Tag(tag)) => {
                let new = ledger.make(tag);
                present = Some(value(&new));
                atom.store_some(new);
            }
            OptionStep::StoreNone => {
                atom.store_none();
                present = None;
            }
            OptionStep::Take => {
                let taken = atom.take();
                assert_eq!(
                    taken.as_ref().map(|taken| value(taken)),
                    present,
                    "step {at}: take"
                );
                removed.extend(taken.zip(present.take()));
            }
            OptionStep::DropGuard(Pick(pick)) => {
                if !guards.is_empty() {
                    drop(guards.remove(pick % guards.len()));
                }
            }
            OptionStep::DropRemoved(Pick(pick)) => {
                if !removed.is_empty() {
                    drop(removed.remove(pick % removed.len()));
                }
            }
            OptionStep::Flush => {
                flush();
                if guards.is_empty() && removed.is_empty() {
                    assert_eq!(
                        ledger.live(),
                        usize::from(present.is_some()),
                        "step {at}: a flush with nothing held left replaced values alive"
                    );
                }
            }
        }
        if let Some((id, _)) = present {
            assert!(
                ledger.is_alive(id),
                "step {at}: the present value was freed"
            );
        }
        assert_kept(&ledger, &guards, "guard", at);
        assert_kept(&ledger, &removed, "removed value", at);
    }

    drop(guards);
    drop(removed);
    drop(atom);
    ledger.settle(0, "after the atom dropped");
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn no_increment_made_through_rcu_is_lost(
    #[ephyra(gen = gens::vec(gens::vec(gens::int(0u64..=9)).len(0..=40)).len(1..=4))] adds: Vec<
        Vec<u64>,
    >,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let atom = Atom::new(ledger.make(0));
    let total: u64 = adds.iter().flatten().sum();

    together(adds, |thread, adds| {
        let mut last = 0;
        for add in adds {
            atom.rcu(|now| ledger.make(now.tag() + add));
            // Nothing is ever subtracted: a later load never reads a smaller sum.
            let sum = atom.load().tag();
            assert!(
                sum >= last,
                "thread {thread}: a load read {sum} after {last}"
            );
            last = sum;
        }
    });

    assert_eq!(atom.load().tag(), total, "increments were lost");
    drop(atom);
    ledger.settle(0, "after every thread ended");
}
