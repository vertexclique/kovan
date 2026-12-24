//! D-1: `HashMap::get_or_insert` clones the value out of the node it just linked, and its guard
//! does not always protect that node.
//!
//! The guard protects a node born no later than the epoch the thread last published. The walk of
//! the call unlinks a deleted node on its way and retires it; a thread's first retire advances the
//! epoch, the node the call allocates next is born in the new epoch, and when the unlinked node
//! was the last of its chain nothing is loaded in between that would publish the new epoch.
//!
//! The comment at the clone states the contract: "this call allocated and linked it under
//! `guard`, which keeps it from being freed" (`kovan-map/src/hashmap.rs`).

mod common;

use common::{Constant, Key, Stop, on_eq, serial};
use kovan_map::HashMap;
use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

const FRONT: u64 = 1;
const LAST: u64 = 2;
const NEW: u64 = 3;

/// The value of a key, which tells when the one the map holds is dropped.
struct Value {
    dropped: Option<Arc<AtomicBool>>,
    in_clone: Arc<Stop>,
}

thread_local! {
    static STOP_IN_CLONE: Cell<bool> = const { Cell::new(false) };
}

impl Clone for Value {
    fn clone(&self) -> Self {
        let copy = Self {
            dropped: None,
            in_clone: self.in_clone.clone(),
        };
        // Nothing is read from `self` past this point: it may be freed while the thread waits.
        if STOP_IN_CLONE.get() {
            copy.in_clone.wait_here();
        }
        copy
    }
}

impl Drop for Value {
    fn drop(&mut self) {
        if let Some(dropped) = &self.dropped {
            dropped.store(true, Ordering::SeqCst);
        }
    }
}

/// Runs the interleaving and says whether the value of `NEW` was dropped while the
/// `get_or_insert` that linked it was cloning it. `retired_before`: whether the thread of that
/// call has retired a node before, so that the retire in its walk advances no epoch.
fn dropped_while_it_is_cloned(retired_before: bool) -> bool {
    let dropped = Arc::new(AtomicBool::new(false));
    let in_clone = Arc::new(Stop::new());
    let value = {
        let in_clone = in_clone.clone();
        move |dropped| Value {
            dropped,
            in_clone: in_clone.clone(),
        }
    };
    let map = Arc::new(HashMap::with_capacity_and_hasher(64, Constant));
    // One chain: FRONT, then LAST.
    map.insert(Key(FRONT), value(None));
    map.insert(Key(LAST), value(None));

    // A conditional remove of FRONT holds the link from FRONT to LAST while its predicate waits.
    let in_predicate = Arc::new(Stop::new());
    let holder = {
        let (map, stop) = (map.clone(), in_predicate.clone());
        thread::spawn(move || {
            map.remove_if(&Key(FRONT), |_| {
                stop.wait_here();
                false
            })
        })
    };
    in_predicate.reached();

    // LAST is marked deleted; the held link keeps its remover from unlinking it, so the remover
    // walks the chain again, and waits at that walk's comparison with FRONT.
    let in_second_walk = Arc::new(Stop::new());
    let remover = {
        let (map, stop) = (map.clone(), in_second_walk.clone());
        thread::spawn(move || {
            let mut walks = 0;
            on_eq(move |stored, _| {
                if stored == FRONT {
                    walks += 1;
                    if walks == 2 {
                        stop.wait_here();
                    }
                }
            });
            map.remove(&Key(LAST))
        })
    };
    in_second_walk.reached();

    // The call under test, on a new thread: its walk meets LAST deleted and goes around until
    // the link is free, then unlinks and retires LAST and links NEW in its place.
    let going_around = Arc::new(Stop::new());
    let caller = {
        let (map, stop) = (map.clone(), going_around.clone());
        let new = value(Some(dropped.clone()));
        let other = value(None);
        thread::spawn(move || {
            if retired_before {
                let another = HashMap::with_capacity_and_hasher(64, Constant);
                another.insert(Key(0), other);
                another.remove(&Key(0));
            }
            let mut walks = 0;
            on_eq(move |stored, _| {
                if stored == FRONT {
                    walks += 1;
                    if walks == 2 {
                        stop.arrive();
                    }
                }
            });
            STOP_IN_CLONE.set(true);
            map.get_or_insert(Key(NEW), new)
        })
    };
    going_around.reached();
    in_predicate.open();
    assert!(holder.join().unwrap().is_none());
    // NEW is linked and its value is being cloned, under the guard of the call.
    in_clone.reached();
    in_second_walk.open();
    assert!(remover.join().unwrap().is_some());

    // Another thread removes NEW and gives what it retired to reclamation.
    let removed = {
        let map = map.clone();
        thread::spawn(move || {
            let removed = map.remove(&Key(NEW)).is_some();
            kovan::flush();
            removed
        })
    };
    assert!(removed.join().unwrap());
    let dropped_while_it_is_cloned = dropped.load(Ordering::SeqCst);
    in_clone.open();
    caller.join().unwrap();
    dropped_while_it_is_cloned
}

#[test]
fn the_value_lives_while_get_or_insert_clones_it() {
    let _serial = serial();
    assert!(
        !dropped_while_it_is_cloned(false),
        "the value was freed while the get_or_insert that linked it was cloning it"
    );
}

#[test]
fn control_a_thread_that_retired_before_protects_the_value() {
    let _serial = serial();
    assert!(!dropped_while_it_is_cloned(true));
}
