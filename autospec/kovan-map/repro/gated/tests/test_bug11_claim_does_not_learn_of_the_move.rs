//! D-11: a hopscotch lookup that misses is final when its home's move stamp has not changed since
//! it began. It relies on this: a lookup that finds the old slot of a moved entry empty or
//! reused has acquired the store that emptied it, so it sees the advanced stamp.
//!
//! A `compute` of an absent key breaks that chain. It claims the free slot with a compare-exchange
//! that releases and does not acquire, and fills it with a plain store. When the entry came to the
//! slot and moved out of it again between the compute's look at the slot and its claim, the
//! compute does not know of the move, and a lookup that reads the compute's entry does not learn
//! of it either: by the rules of the language the stamp that lookup reads next may be the old
//! one, and it answers `None` for a key that was in the map all along.
//!
//! x86-64, ARMv8, RISC-V and POWER order the reads enough to forbid it, so this runs under Miri,
//! whose atomic loads return any value the language allows (`run.sh`). The threads tell each other
//! where they are with relaxed flags, which order nothing.

use kovan_map::HopscotchMap;
use kovan_map::autospec_gate::BETWEEN;
use std::cell::Cell;
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

/// Two keys this far apart have one hash.
const SAME_HASH: u64 = 1 << 32;

/// Home 5, slot 5.
const FIRST: u64 = 5;
/// Home 5, slot 6: the key looked for, moved to slot 34 meanwhile.
const KEY: u64 = 5 + SAME_HASH;
/// Home 6: takes slot 6 once `KEY` has left it.
const REUSES: u64 = 6;

#[derive(Clone, Default)]
struct LowBits;

struct Number(u64);

impl BuildHasher for LowBits {
    type Hasher = Number;

    fn build_hasher(&self) -> Number {
        Number(0)
    }
}

impl Hasher for Number {
    fn write(&mut self, _: &[u8]) {
        unreachable!("the test hashes numbers");
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = n % SAME_HASH;
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

/// A flag one thread sets and others wait for.
struct Flag(AtomicBool);

impl Flag {
    const fn new() -> Self {
        Self(AtomicBool::new(false))
    }

    fn set(&self, order: Ordering) {
        self.0.store(true, order);
    }

    fn wait(&self, order: Ordering) {
        while !self.0.load(order) {
            thread::yield_now();
        }
    }
}

/// The claim has found slot 6 free.
static STOPPED: Flag = Flag::new();
/// `KEY` is in slot 6, and the table around it is full.
static FILLED: Flag = Flag::new();
/// The lookup has read its home's word and stands at the first entry.
static LOOKING: Flag = Flag::new();
/// `KEY` has moved to slot 34, and slot 6 is free again.
static MOVED: Flag = Flag::new();
/// Slot 6 holds `REUSES`.
static REUSED: Flag = Flag::new();
/// The lookup has answered: until then no thread ends.
static ANSWERED: Flag = Flag::new();

/// The orders of a flag's store and of its load.
type Orders = (Ordering, Ordering);

const RELAXED: Orders = (Ordering::Relaxed, Ordering::Relaxed);
const ORDERED: Orders = (Ordering::Release, Ordering::Acquire);

thread_local! {
    static ORDERS: Cell<Orders> = const { Cell::new(RELAXED) };
    /// Whether this thread is the one that looks `KEY` up, and has not met `FIRST` yet.
    static LOOKS: Cell<bool> = const { Cell::new(false) };
}

#[derive(Clone)]
struct Key(u64);

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        if self.0 == FIRST && other.0 == KEY && LOOKS.take() {
            let (set, wait) = ORDERS.get();
            LOOKING.set(set);
            REUSED.wait(wait);
        }
        self.0 == other.0
    }
}

impl Eq for Key {}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.0);
    }
}

/// The write that takes slot 6.
#[derive(Clone, Copy)]
enum Claim {
    Compute,
    Insert,
}

/// Looks `KEY` up while it leaves its slot and `claim` takes that slot: whether it was found.
fn found(claim: Claim, orders: Orders) -> bool {
    let (set, wait) = orders;
    let map: &HopscotchMap<Key, u64, LowBits> = Box::leak(Box::new(
        HopscotchMap::with_capacity_and_hasher(64, LowBits),
    ));

    let claimer = thread::spawn(move || {
        ORDERS.set(orders);
        BETWEEN.set(Some(|| {
            let (set, wait) = ORDERS.get();
            STOPPED.set(set);
            MOVED.wait(wait);
        }));
        match claim {
            Claim::Compute => drop(map.compute(Key(REUSES), |_| Some(REUSES))),
            Claim::Insert => drop(map.insert(Key(REUSES), REUSES)),
        }
        REUSED.set(set);
        ANSWERED.wait(Ordering::Relaxed);
    });
    let mover = thread::spawn(move || {
        // A thread's first retire advances kovan's epoch, which the others read: it is done
        // before there is anything they must not learn of.
        map.insert(Key(0), 0);
        map.remove(&Key(0));
        STOPPED.wait(wait);
        // Slots 0 to 4 are home 0's, 5 and 6 home 5's, and 7 to 32 hold one entry each of the
        // home of that number.
        for key in [0, 64, 128, 192, 256, FIRST, KEY].into_iter().chain(7..=32) {
            map.insert(Key(key), key);
        }
        FILLED.set(Ordering::Release);
        LOOKING.wait(wait);
        // Two inserts into home 0, whose neighborhood is full: the first moves FIRST from slot 5
        // to 33, the second KEY from slot 6 to 34. The entry the second put in slot 6 goes.
        map.insert(Key(320), 320);
        map.insert(Key(384), 384);
        map.remove(&Key(384));
        MOVED.set(set);
        ANSWERED.wait(Ordering::Relaxed);
    });
    let reader = thread::spawn(move || {
        // KEY is in the map before this lookup by the language's own order, and stays in it.
        FILLED.wait(Ordering::Acquire);
        ORDERS.set(orders);
        LOOKS.set(true);
        let found = map.get(&Key(KEY)).is_some();
        ANSWERED.set(Ordering::Relaxed);
        found
    });
    let found = reader.join().unwrap();
    mover.join().unwrap();
    claimer.join().unwrap();
    assert_eq!(map.capacity(), 64, "the table was replaced");
    found
}

#[test]
fn a_lookup_finds_a_key_whose_old_slot_a_compute_took() {
    assert!(
        found(Claim::Compute, RELAXED),
        "get answered None for a key that was in the map from before the call to after it"
    );
}

#[test]
fn control_an_insert_that_takes_the_slot_hides_nothing() {
    assert!(found(Claim::Insert, RELAXED), "the control failed");
}

#[test]
fn control_flags_that_order_the_threads_hide_nothing() {
    assert!(found(Claim::Compute, ORDERED), "the control failed");
}
