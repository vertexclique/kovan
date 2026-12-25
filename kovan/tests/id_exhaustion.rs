//! Every thread ID in use (65,536 of them): a `pin()` on a thread that has
//! none panics and leaves the thread as it was, and a retire, a flush and a
//! thread's exit do their work without one. Each case runs in a process of
//! its own, since the IDs it hands out for good stay handed out.

#![cfg(not(miri))] // 65,536 threads a case, and a process of its own

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/local.rs"]
mod local;

#[path = "support/no_id.rs"]
mod no_id;

use kovan::{Atom, AtomOption, Atomic, RetiredNode, Shared, flush, pin, retire};
use no_id::thread_exit::{self, Val, after_exit, after_exit_keeping};
use no_id::{
    Holder, NO_ID, Tell, assert_no_id_left, assert_said_no_id, hand_out_every_id,
    in_a_process_of_its_own, is_child, message, with_no_id,
};
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

/// A value kovan reclaims, whose drop is counted outside its memory.
#[repr(C)]
struct Node {
    retired: RetiredNode,
    drops: Arc<AtomicUsize>,
}

impl Node {
    fn boxed(drops: &Arc<AtomicUsize>) -> *mut Self {
        Box::into_raw(Box::new(Self {
            retired: RetiredNode::new(),
            drops: drops.clone(),
        }))
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

fn counter() -> Arc<AtomicUsize> {
    Arc::new(AtomicUsize::new(0))
}

fn count(drops: &Arc<AtomicUsize>) -> usize {
    drops.load(Ordering::SeqCst)
}

/// Retires `n` values made here, each counted by `drops` when it is freed.
fn retire_new(n: usize, drops: &Arc<AtomicUsize>) {
    for _ in 0..n {
        // SAFETY: never shared, a `RetiredNode` first, retired once.
        unsafe { retire(Node::boxed(drops)) };
    }
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_pin_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(2);
    let drops = counter();
    let atomic = Arc::new(Atomic::new(Node::boxed(&drops)));

    // This thread has no ID and none is left: each pin panics.
    for _ in 0..3 {
        let said = message(catch_unwind(|| drop(pin())).expect_err("an ID was left"));
        assert!(said.contains(NO_ID), "another panic: {said}");
    }

    // Two IDs come back: one for this thread, one for the thread that retires.
    holders.into_iter().for_each(Holder::end);

    let outer = pin();
    let inner = pin();
    let _shared = atomic.load(Ordering::SeqCst, &outer);
    replace_retire_flush(&atomic, Node::boxed(&counter()));
    assert_eq!(
        count(&drops),
        0,
        "the value was freed while the guard that loaded it was live"
    );
    drop(inner);
    assert_eq!(count(&drops), 0, "a nested guard's drop ended the section");
    drop(outer);
    assert_eq!(
        count(&drops),
        1,
        "the value outlived the section that held it"
    );
    replace_retire_flush(&atomic, std::ptr::null_mut());
}

/// D-1: a `pin()` that panicked for want of a thread ID, the panic caught,
/// left the thread's pin count raised, and every later guard of the thread
/// reserved nothing.
#[test]
fn a_pin_that_found_no_id_leaves_the_thread_as_it_was() {
    in_a_process_of_its_own("case_a_pin_with_no_id_left");
}

/// On a thread of its own: puts `new` where `atomic` points, retires what it
/// replaced and flushes. When this returns the replaced value is freed
/// unless a reservation holds it.
fn replace_retire_flush(atomic: &Arc<Atomic<Node>>, new: *mut Node) {
    let atomic = atomic.clone();
    let new = new as usize;
    thread::spawn(move || {
        let guard = pin();
        // SAFETY: null, or a live box of a `Node`.
        let new = unsafe { Shared::from_raw(new as *mut Node) };
        let old = atomic.swap(new, Ordering::SeqCst, &guard);
        // SAFETY: unlinked by the swap, a `RetiredNode` first, retired once.
        unsafe { retire(old.as_raw()) };
        drop(guard);
        flush();
    })
    .join()
    .expect("the thread that retires panicked");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_retire_and_a_flush_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    let drops = counter();

    // This thread never pinned: it has no ID, and none is left.
    retire_new(1, &drops);
    flush();
    assert_eq!(
        count(&drops),
        1,
        "flush returned and the thread still holds the value it retired"
    );

    // Past the sizes at which a retire submits its batch and moves the epoch.
    retire_new(1000, &drops);
    flush();
    assert_eq!(
        count(&drops),
        1001,
        "values retired with no ID were not freed"
    );
    flush();
    assert_no_id_left();

    // An ID is back: the thread takes it when it next looks for one.
    holders.into_iter().for_each(Holder::end);
    retire_new(1, &drops);
    flush();
    assert_eq!(count(&drops), 1002);
    drop(pin());
}

/// D-4: a retire and a flush on a thread with no ID panicked when none was
/// left, and the flush left the thread's later flushes doing nothing.
#[test]
fn a_retire_and_a_flush_need_no_thread_id() {
    in_a_process_of_its_own("case_a_retire_and_a_flush_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_thread_exits_with_no_id_left() {
    if !is_child() {
        return;
    }
    let _holders = hand_out_every_id(1);
    assert_no_id_left();
    let drops = counter();
    let retired = drops.clone();
    // Fewer values than a batch holds: the thread's exit is what submits them.
    thread::spawn(move || retire_new(3, &retired))
        .join()
        .expect("the thread panicked");
    assert_eq!(
        count(&drops),
        3,
        "the exit left what the thread had retired"
    );
}

/// D-5: the exit of a thread that had retired without an ID claimed one in a
/// thread-local destructor, and with none left ended the process.
#[test]
fn a_thread_that_retired_exits_with_no_id_left() {
    in_a_process_of_its_own("case_a_thread_exits_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_retire_after_the_exit_with_no_id_left() {
    if !is_child() {
        return;
    }
    // One ID is left once the holder ends: the thread below pins with it,
    // its exit gives it back, and a holder started after that exit takes it.
    hand_out_every_id(1).into_iter().for_each(Holder::end);
    // The holder outlives the thread, so no ID is left to the end. With
    // `std` the retire is submitted alone; without it the thread's `Local`
    // started over, and the exit that follows the retire submits it.
    let (drops, holder) = after_exit(|| {
        let holder = Holder::start();
        assert_no_id_left();
        let drops = counter();
        retire_new(1, &drops);
        (drops, holder)
    });
    assert_eq!(
        count(&drops),
        1,
        "a retire after the thread's exit left its value held"
    );
    holder.end();
}

/// D-5, after the exit: a retire from a thread-local destructor that runs
/// after kovan's own claimed an ID for the exit of its own it runs, and with
/// none left ended the process.
#[test]
fn a_retire_after_the_exit_needs_no_thread_id() {
    in_a_process_of_its_own("case_a_retire_after_the_exit_with_no_id_left");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_births_follow_the_epoch_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(2);
    assert_no_id_left();
    let (reader, mover) = (&holders[0], &holders[1]);

    // A retire that submits its batch: 64 values a batch, never a flush.
    thread::scope(|s| {
        s.spawn(|| {
            let (old, new) = (counter(), counter());
            let born_before: Vec<*mut Node> = (0..64).map(|_| Node::boxed(&old)).collect();
            reader.tell(Tell::Pin);
            mover.tell(Tell::Advance);
            for node in born_before {
                // SAFETY: never shared, a `RetiredNode` first, retired once.
                unsafe { retire(node) };
            }
            assert_eq!(
                count(&old),
                0,
                "freed under a section that began after they were born"
            );
            retire_new(64, &new);
            assert_eq!(
                (count(&new), count(&old)),
                (64, 0),
                "values born after a section's epoch were held by it (freed: new, old)"
            );
            reader.tell(Tell::Unpin);
            assert_eq!(count(&old), 64, "the section's end left what it held");
        });
    });

    // A flush, with the retires before it at counts that move no epoch.
    thread::scope(|s| {
        s.spawn(|| {
            let (old, new) = (counter(), counter());
            retire_new(1, &counter());
            flush();
            let born_before = Node::boxed(&old);
            reader.tell(Tell::Pin);
            mover.tell(Tell::Advance);
            // SAFETY: never shared, a `RetiredNode` first, retired once.
            unsafe { retire(born_before) };
            flush();
            assert_eq!(
                count(&old),
                0,
                "freed under a section that began after it was born"
            );
            retire_new(1, &new);
            flush();
            assert_eq!(
                (count(&new), count(&old)),
                (1, 0),
                "a value born after a section's epoch was held by it (freed: new, old)"
            );
            reader.tell(Tell::Unpin);
            assert_eq!(count(&old), 1, "the section's end left what it held");
        });
    });
    assert_no_id_left();
}

/// A thread with no ID does not advance the epoch (an advance helps first,
/// in slots of its own), yet what it allocates is stamped with the epoch the
/// other threads have reached: a section does not hold the values such a
/// thread makes after the section's epoch has passed.
#[test]
fn a_thread_with_no_id_stamps_births_with_the_epoch_others_reached() {
    in_a_process_of_its_own("case_births_follow_the_epoch_with_no_id_left");
}

/// A value whose destructor ends a holder, whose exit gives its ID back,
/// then retires `retires` values, and pins when told to: with a guard it
/// drops, or one it never drops.
#[repr(C)]
struct GivesAnIdBack {
    retired: RetiredNode,
    holder: Option<Holder>,
    retires: usize,
    pins: bool,
    forgets: bool,
    drops: Arc<AtomicUsize>,
}

impl Drop for GivesAnIdBack {
    fn drop(&mut self) {
        if let Some(holder) = self.holder.take() {
            holder.end();
        }
        retire_new(self.retires, &self.drops);
        if self.pins {
            drop(pin());
        }
        if self.forgets {
            std::mem::forget(pin());
        }
    }
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_an_id_comes_back_during_the_exit_of_a_thread_with_none() {
    if !is_child() {
        return;
    }
    let mut holders = hand_out_every_id(2);
    // 64 values fill a batch, whose placement advances the epoch, which
    // claims the ID that came back; 200 claim it and go on retiring; with 0
    // and 63 nothing claims it, unless the destructor pins.
    let cases = [
        (64, false),
        (200, false),
        (0, false),
        (63, false),
        (0, true),
        (64, true),
    ];
    for (retires, pins) in cases {
        assert_no_id_left();
        let holder = holders.pop().expect("a holder is left");
        let (inside, after) = (counter(), counter());
        let (i, a) = (inside.clone(), after.clone());
        after_exit_keeping(
            move || {
                // No pin: the thread has no ID, and its exit is what frees
                // this value, running its destructor there.
                let value = Box::into_raw(Box::new(GivesAnIdBack {
                    retired: RetiredNode::new(),
                    holder: Some(holder),
                    retires,
                    pins,
                    forgets: false,
                    drops: i,
                }));
                // SAFETY: never shared, a `RetiredNode` first, retired once.
                unsafe { retire(value) };
                None
            },
            move |_| retire_new(1, &a),
        );
        assert_eq!(
            count(&inside),
            retires,
            "the exit left what its destructor retired ({retires} retires, pins: {pins})"
        );
        // With `std` it is submitted alone; without it by the exit that
        // follows it, the thread's `Local` having started over.
        assert_eq!(
            count(&after),
            1,
            "a retire after the exit was left in a batch nothing submits ({retires} retires, \
             pins: {pins})"
        );
        // The ID that came back is free again: the exit gave it back.
        holders.push(Holder::start());
    }
}

/// With every ID in use a thread with no ID exits, and a destructor its
/// exit runs gets an ID that came back meanwhile (for the advance of its
/// 64th retire, or for a pin). The exit gives that ID back and is over:
/// what the thread retires in a later thread-local destructor is freed.
///
/// Before the fix the claim inside the exit marked the thread as owing an
/// exit that nothing ran, and its later retires stayed in a batch for good.
#[test]
fn an_id_claimed_inside_the_exit_is_given_back_by_it() {
    in_a_process_of_its_own("case_an_id_comes_back_during_the_exit_of_a_thread_with_none");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_guard_forgotten_inside_the_exit_of_a_thread_with_no_id() {
    if !is_child() {
        return;
    }
    let mut holders = hand_out_every_id(3);
    assert_no_id_left();
    let gives_back = holders.pop().expect("three holders");
    let worker = holders.pop().expect("three holders");
    let drops = counter();
    let atomic = Arc::new(Atomic::new(Node::boxed(&drops)));
    let (a, d) = (atomic.clone(), drops.clone());
    let under_guard = after_exit_keeping(
        move || {
            let value = Box::into_raw(Box::new(GivesAnIdBack {
                retired: RetiredNode::new(),
                holder: Some(gives_back),
                retires: 0,
                pins: false,
                forgets: true,
                drops: counter(),
            }));
            // SAFETY: never shared, a `RetiredNode` first, retired once. The
            // exit of this thread, which has no ID, frees it.
            unsafe { retire(value) };
            None
        },
        move |_| {
            // Nested under the guard the exit's destructor never dropped.
            let guard = pin();
            let _shared = a.load(Ordering::SeqCst, &guard);
            let replaced = a.clone();
            worker.tell(Tell::Run(Box::new(move || {
                let guard = pin();
                // SAFETY: the null pointer, which no one dereferences. Not a
                // new value: nothing would free one left here.
                let null = unsafe { Shared::from_raw(std::ptr::null_mut()) };
                let old = replaced.swap(null, Ordering::SeqCst, &guard);
                // SAFETY: unlinked by the swap, a `RetiredNode` first,
                // retired once.
                unsafe { retire(old.as_raw()) };
                drop(guard);
                flush();
            })));
            let under_guard = count(&d);
            drop(guard);
            under_guard
        },
    );
    assert_eq!(
        under_guard, 0,
        "the value was freed while the guard that loaded it was live"
    );
}

/// With every ID in use a thread with no ID exits, and a destructor its
/// exit runs pins with an ID that came back meanwhile and never drops the
/// guard. The exit keeps that section and its ID: a pin in a later
/// thread-local destructor, nested under the guard, protects what it loads.
///
/// Before the fix the exit left the slot under the guard and gave the ID
/// back with the count of guards at 1.
#[test]
fn a_guard_forgotten_inside_the_exit_of_a_thread_with_no_id_keeps_its_section() {
    in_a_process_of_its_own("case_a_guard_forgotten_inside_the_exit_of_a_thread_with_no_id");
}

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_an_atom_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    let base = thread_exit::live();

    // Making, consuming and dropping an atom enter no section: no ID needed.
    let taken = with_no_id(|| {
        let taken = Atom::new(Val::new()).into_inner().id;
        drop(Atom::new(Val::new()));
        drop(AtomOption::some(Val::new()));
        drop(AtomOption::<Val>::none());
        taken
    })
    .expect("an atom made, consumed or dropped on a thread with no ID panicked");
    assert!(!thread_exit::alive(taken), "into_inner leaked its value");
    assert_eq!(thread_exit::live(), base, "an atom's drop leaked its value");

    // What stores pins: it panics, and the value it was given is dropped.
    let (value, value_option) = (Val::new(), Val::new());
    let (first, first_option) = (value.id, value_option.id);
    let atom = Arc::new(Atom::new(value));
    let option = Arc::new(AtomOption::some(value_option));
    let held = thread_exit::live();
    for store in [
        {
            let atom = atom.clone();
            Box::new(move || atom.store(Val::new())) as Box<dyn FnOnce() + Send>
        },
        {
            let atom = atom.clone();
            Box::new(move || drop(atom.swap(Val::new())))
        },
        {
            let option = option.clone();
            Box::new(move || option.store_some(Val::new()))
        },
    ] {
        assert_said_no_id(with_no_id(store), "a store");
        assert_eq!(
            thread_exit::live(),
            held,
            "a store that found no thread ID leaked the value it was given"
        );
    }

    // The atoms hold what they held, read under a holder's ID.
    let (seen, seen_option) = {
        let (atom, option) = (atom.clone(), option.clone());
        holders[0].run(move || (atom.load().id, option.load().map(|v| v.id)))
    };
    assert_eq!(seen, first, "a store that panicked replaced the value");
    assert_eq!(seen_option, Some(first_option));

    with_no_id(move || drop((atom, option))).expect("the last drop of an atom panicked");
    assert_eq!(
        thread_exit::live(),
        base,
        "the atoms' values were not dropped"
    );
    assert_eq!(thread_exit::take_double_drops(), 0);
    holders.into_iter().for_each(Holder::end);
}

/// No thread ID left: an atom is made, consumed and dropped without one, and
/// a store, which needs one, drops the value it was given and changes nothing.
#[test]
fn an_atom_needs_a_thread_id_only_to_enter_a_section() {
    in_a_process_of_its_own("case_an_atom_with_no_id_left");
}
