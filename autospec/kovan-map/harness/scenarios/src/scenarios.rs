//! What the threads of each scenario do. Every map starts empty; the thread `m` fills it, starts
//! the others at once, and when they are done reads every key named and walks the map.
//!
//! With 64 buckets (or homes) the keys k, k + 64, k + 128 share one; a table grows when it
//! holds more than 48 entries, and one of 128 shrinks when a remove leaves fewer than 32.

use crate::maps::{Map, arm};
use kovan_map::autospec as trace;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

/// A small generator of numbers (xorshift), so that a seed names the calls of a run.
struct Rng(u64);

impl Rng {
    fn new(seed: u64, thread: u64) -> Self {
        Self((seed * 64 + thread).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 20) % n
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len() as u64) as usize]
    }
}

#[derive(Clone, Copy)]
enum Op {
    Get,
    Contains,
    Insert,
    Claim,
    GetOrInsert,
    Remove,
    RemoveIf,
    ReplaceIf,
    Compute,
    Next,
    Fold,
    Clear,
}
use Op::*;

const WRITES: &[Op] = &[
    Insert,
    Claim,
    GetOrInsert,
    Remove,
    RemoveIf,
    ReplaceIf,
    Compute,
];

/// One traced thread: its number, the calls it made, what it picks next.
struct Caller<'m, M> {
    map: &'m M,
    id: u64,
    calls: u64,
    rng: Rng,
    /// How long a closure of its calls may spin.
    slow: u64,
}

impl<M: Map> Caller<'_, M> {
    /// A closure's answer (yes twice out of three times), after a wait.
    fn closure(&mut self) -> impl FnOnce() -> bool + use<M> {
        let (spins, yes) = (self.rng.below(3) * self.slow, self.rng.below(3) > 0);
        move || {
            (0..spins).for_each(|_| std::hint::spin_loop());
            yes
        }
    }

    fn call(&mut self, op: Op, k: u64) {
        self.calls += 1;
        let v = self.id * 1000 + self.calls;
        match op {
            Get => drop(self.map.get(k)),
            Contains => self.map.contains_key(k),
            Insert => self.map.insert(k, v),
            Claim => self.map.insert_if_absent(k, v),
            GetOrInsert => self.map.get_or_insert(k, v),
            Remove => self.map.remove(k),
            RemoveIf => self.map.remove_if(k, self.closure()),
            ReplaceIf => self.map.replace_if(k, v, self.closure()),
            Compute => self.map.compute(k, v, self.closure()),
            Next => self.map.iter_next(0, || ()),
            Fold => self.map.iter_fold(),
            Clear => self.map.clear(),
        }
    }

    fn each(&mut self, op: Op, keys: impl IntoIterator<Item = u64>) {
        for k in keys {
            self.call(op, k);
        }
    }

    /// `n` calls out of `ops` on keys out of `keys`.
    fn any(&mut self, n: usize, ops: &[Op], keys: &[u64]) {
        for _ in 0..n {
            let (op, k) = (self.rng.pick(ops), self.rng.pick(keys));
            self.call(op, k);
        }
    }
}

/// What the threads of a scenario with an order tell each other. A process runs one scenario.
static FIRST: AtomicU64 = AtomicU64::new(0);
static SECOND: AtomicU64 = AtomicU64::new(0);
static THIRD: AtomicU64 = AtomicU64::new(0);
static FOURTH: AtomicU64 = AtomicU64::new(0);

fn raise(flag: &AtomicU64) {
    flag.fetch_add(1, Ordering::AcqRel);
}

/// Waits until `flag` was raised.
fn wait(flag: &AtomicU64) {
    wait_for(flag, 1);
}

/// Waits until `flag` was raised `n` times.
fn wait_for(flag: &AtomicU64, n: u64) {
    while flag.load(Ordering::Acquire) < n {
        thread::yield_now();
    }
}

/// The thread's next `n`th event `event` raises `there` and holds the thread until `on` is raised.
fn stop_after(event: &'static str, n: u32, there: &'static AtomicU64, on: &'static AtomicU64) {
    trace::after(event, n, move || {
        raise(there);
        wait(on);
    });
}

/// Fills a map of `cap`, runs `threads` threads, each doing `work` with its number, and reads
/// the map.
fn race<M: Map>(
    cap: usize,
    seed: u64,
    fill: impl FnOnce(&mut Caller<'_, M>),
    threads: u64,
    work: impl Fn(u64, &mut Caller<'_, M>) + Sync,
    keys: &[u64],
) -> usize {
    let map = M::with_capacity(cap);
    assert_eq!(map.capacity(), cap, "a scenario names the capacity it gets");
    let caller = |id| Caller {
        map: &map,
        id,
        calls: 0,
        rng: Rng::new(seed, id),
        slow: 300,
    };
    trace::thread("m");
    let mut main = caller(9);
    fill(&mut main);
    // Spun on, not slept on: the threads have to be in the map at the same time.
    let ready = AtomicU64::new(0);
    thread::scope(|scope| {
        for id in 1..=threads {
            let (ready, work, caller) = (&ready, &work, &caller);
            scope.spawn(move || {
                trace::thread(&format!("t{id}"));
                let mut caller = caller(id);
                ready.fetch_add(1, Ordering::AcqRel);
                while ready.load(Ordering::Acquire) < threads {
                    std::hint::spin_loop();
                }
                work(id, &mut caller);
            });
        }
    });
    main.each(Get, keys.iter().copied());
    main.call(Next, 0);
    cap
}

/// Runs a scenario: the capacity its map started with.
pub fn run<M: Map>(scenario: &str, seed: u64) -> usize {
    match scenario {
        // Every write there is, on two keys of one bucket. The threads start with a race of
        // get_or_insert for the absent one.
        "conditional" => race::<M>(
            64,
            seed,
            |m| m.call(Insert, 1),
            3,
            |_, t| {
                t.call(GetOrInsert, 65);
                t.any(4, WRITES, &[1, 65]);
            },
            &[1, 65],
        ),
        // Writes and reads of a few keys of one bucket and of the next one.
        "churn" => {
            let keys = &[1, 65, 129, 193, 2];
            race::<M>(
                64,
                seed,
                |m| m.each(Insert, [1, 65, 129]),
                4,
                |id, t| match id {
                    1 | 2 => t.any(6, &[Insert, Remove, Claim], keys),
                    3 => t.any(5, WRITES, keys),
                    _ => t.any(8, &[Get, Contains], keys),
                },
                keys,
            )
        }
        // The table grows under inserts, while other keys are replaced, removed and read. It holds
        // all it can before it grows, and gets six keys more; at most four go.
        "grow" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 101..149),
            4,
            |id, t| match id {
                1 => t.each(Insert, 201..205),
                2 => t.each(Claim, 203..207),
                3 => t.any(8, WRITES, &[101, 102, 103, 201]),
                _ => t.any(8, &[Get, Contains], &[101, 102, 103, 201, 202]),
            },
            &[101, 102, 103, 148, 201, 202, 203, 204, 206],
        ),
        // The table (grown to 128 by the filling) shrinks under removes.
        "shrink" => race::<M>(
            64,
            seed,
            |m| {
                m.each(Insert, 101..150);
                m.each(Remove, 101..117);
            },
            4,
            |id, t| match id {
                1 => t.each(Remove, 117..120),
                2 => t.each(Remove, 119..122),
                3 => t.any(7, WRITES, &[118, 122, 123, 250]),
                _ => t.any(8, &[Get, Contains], &[118, 122, 123, 250]),
            },
            &[117, 118, 121, 122, 123, 149, 250],
        ),
        // A clear against everything.
        "clear" => {
            let keys = &[1, 65, 129, 2, 3, 40];
            race::<M>(
                64,
                seed,
                |m| m.each(Insert, *keys),
                4,
                |id, t| match id {
                    1 => t.call(Clear, 0),
                    2 => t.any(6, &[Insert, Claim, Compute, Remove], keys),
                    3 => t.any(8, &[Get, Contains], keys),
                    _ => t.call(Fold, 0),
                },
                keys,
            )
        }
        // Walks, by `next` and by `fold`, while the keys they meet are written.
        "iterate" => {
            let keys = &[1, 65, 129, 2, 3, 30, 60];
            race::<M>(
                64,
                seed,
                |m| m.each(Insert, *keys),
                3,
                |id, t| match id {
                    1 => t.call(Next, 0),
                    2 => t.call(Fold, 0),
                    _ => t.any(14, WRITES, keys),
                },
                keys,
            )
        }
        // A walk keeps the table it started on while the map moves to another: with an odd seed it
        // stands on its fifth entry until the inserts that make the table grow are done. Five keys
        // come to a table that holds all it can, and at most three go.
        "iterate_grow" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 101..149),
            3,
            |id, t| match id {
                1 if seed % 2 == 1 => t.map.iter_next(5, || {
                    raise(&FIRST);
                    wait(&SECOND);
                }),
                1 => t.call(Next, 0),
                2 => {
                    if seed % 2 == 1 {
                        wait(&FIRST);
                    }
                    t.each(Insert, 201..206);
                    raise(&SECOND);
                }
                _ => t.any(6, WRITES, &[101, 102, 103]),
            },
            &[101, 102, 103, 201, 202, 205],
        ),
        // Chained: a node stays linked after its deletion, because a conditional write holds the
        // link before it. Lookups and walks pass it, and the remove that marked it walks the chain
        // again to unlink it.
        "held" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, [1, 65, 129]),
            3,
            |id, t| match id {
                1 => t.map.remove_if(1, || {
                    raise(&FIRST);
                    wait(&SECOND);
                    false
                }),
                2 => {
                    wait(&FIRST);
                    t.call(Remove, 65);
                }
                _ => {
                    wait(&FIRST);
                    while t.map.get(65) != 0 {
                        thread::yield_now();
                    }
                    t.call(Get, 129);
                    t.call(Next, 0);
                    raise(&SECOND);
                }
            },
            &[1, 65, 129],
        ),
        // A clone panics in the copy: the resize is undone, and the next one goes through.
        "clone_panic" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 101..149),
            3,
            |id, t| match id {
                1 => {
                    arm(20);
                    t.each(Insert, 201..203);
                }
                2 => t.any(8, &[Remove, Insert, ReplaceIf], &[101, 102]),
                _ => t.any(8, &[Get, Contains], &[101, 102, 201]),
            },
            &[101, 102, 103, 201, 202],
        ),
        // Hopscotch: home 1's neighborhood is full, so its inserts move the entries of homes 2
        // and up, which others write and read.
        "displace" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 1..33),
            4,
            |id, t| match id {
                1 => t.each(Insert, [65, 129]),
                2 => t.any(5, &[Remove, Insert, ReplaceIf, Compute], &[2, 3]),
                3 => t.any(8, &[Get, Contains], &[2, 3, 65]),
                _ => t.call(Next, 0),
            },
            &[1, 2, 3, 4, 65, 129],
        ),
        // Hopscotch: the insert of key 65 moves key 2 from slot 2 to slot 33 while a walk stands
        // between them: the walk meets key 2 twice.
        "iterate_moved" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 1..33),
            3,
            |id, t| match id {
                1 => t.map.iter_next(2, || {
                    raise(&FIRST);
                    wait(&SECOND);
                }),
                2 => {
                    wait(&FIRST);
                    t.call(Insert, 65);
                    raise(&SECOND);
                }
                _ => t.any(8, &[Get, Contains], &[2, 3, 65]),
            },
            &[1, 2, 3, 65],
        ),
        // Two homes with full neighborhoods: their inserts move each other's entries.
        "displace_two" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 1..34),
            3,
            |id, t| match id {
                1 => t.each(Insert, [65, 129]),
                2 => t.each(Claim, [66, 130]),
                _ => t.any(6, &[Get, Remove, Insert], &[2, 3, 4]),
            },
            &[1, 2, 3, 4, 65, 66, 129, 130],
        ),
        // A compute's closure runs with slot 2 reserved while an insert of key 128 (home 0) looks
        // for room. The insert comes back to that slot for as long as the closure runs (D-10): the
        // closure waits for three such turns, or for the insert's return.
        "reserved" => race::<M>(
            64,
            seed,
            |m| {
                m.call(Insert, 64);
                m.call(Insert, 1);
                m.each(Insert, 3..33);
            },
            2,
            |id, t| match id {
                1 => {
                    t.calls += 1;
                    t.map.compute(65, 1001, || {
                        raise(&FIRST);
                        wait(&SECOND);
                        true
                    });
                    t.slow = 2000;
                    t.any(2, &[Compute], &[65]);
                }
                _ => {
                    wait(&FIRST);
                    trace::after("PlaceBack", 3, || raise(&SECOND));
                    t.call(Insert, 128);
                    raise(&SECOND);
                    t.call(Insert, 192);
                }
            },
            &[64, 1, 3, 65, 128, 192],
        ),
        // Hopscotch: two homes of 256 are one home of 128, whose neighborhood cannot take both:
        // the shrink that a remove asks for does not fit.
        "shrink_fails" => race::<M>(
            256,
            seed,
            |m| m.each(Insert, (0..20).flat_map(|i| [5 + 256 * i, 133 + 256 * i])),
            3,
            |id, t| match id {
                1 => t.each(Remove, [5, 133]),
                2 => t.any(4, &[Insert, Claim, Remove], &[5, 6, 261]),
                _ => t.any(6, &[Get], &[5, 6, 133, 261]),
            },
            &[5, 6, 133, 261],
        ),
        // The scenarios from here on hold threads between two steps of the code (`stop_after`), so
        // that an order comes up in every run that is rare otherwise.
        //
        // Calls that have begun in a table and go on after a resize has replaced it. Chained: each
        // write finds a frozen link (at an append, a mark, the unlink after a mark, a hold, in its
        // walk), and the resizer in turn loses the freeze of a link it has loaded. Hopscotch: each
        // write finds its home held for good, two reads go on in the old table, and a compute's
        // closure runs when the resizer comes to its home.
        "late_write" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 101..149),
            8,
            |id, t| match id {
                1 => {
                    let walked = if M::CHAINED { "FindNext" } else { "HomeTable" };
                    stop_after(walked, 1, &FIRST, &SECOND);
                    t.call(Insert, 165);
                }
                2 => {
                    let walked = if M::CHAINED { "FindNext" } else { "HomeLatch" };
                    stop_after(walked, 1, &FIRST, &SECOND);
                    t.call(Remove, 102);
                }
                3 => {
                    let marked = if M::CHAINED { "MarkRemove" } else { "LookCtl" };
                    stop_after(marked, 1, &FIRST, &SECOND);
                    t.call(if M::CHAINED { Remove } else { Get }, 103);
                }
                4 => {
                    let walked = if M::CHAINED { "FindNext" } else { "HomeTable" };
                    stop_after(walked, 1, &FIRST, &SECOND);
                    t.call(Compute, 104);
                }
                // Key 128 is alone in bucket 0, whose head is the first link the resizer loads.
                5 if M::CHAINED => {
                    stop_after("FindNext", 1, &FIRST, &THIRD);
                    t.call(Insert, 128);
                    raise(&FOURTH);
                }
                5 => {
                    t.calls += 1;
                    t.map.compute(105, 5001, || {
                        raise(&FIRST);
                        wait(&THIRD);
                        true
                    });
                }
                6 => {
                    let begun = if M::CHAINED { "FindHead" } else { "LookTable" };
                    stop_after(begun, 1, &FIRST, &SECOND);
                    t.call(if M::CHAINED { Insert } else { Get }, 106);
                }
                7 => {
                    wait_for(&FIRST, 6);
                    if M::CHAINED {
                        stop_after("FreezeLoad", 1, &THIRD, &FOURTH);
                    } else {
                        trace::after("ResizeTable", 1, || raise(&THIRD));
                    }
                    t.call(Insert, 201);
                    raise(&SECOND);
                }
                _ => t.any(8, &[Get, Contains], &[101, 102, 103, 104, 105, 165, 201]),
            },
            &[101, 102, 103, 104, 105, 106, 128, 165, 201],
        ),
        // Reads that stand in a bucket (or a neighborhood) while the entries they have reached are
        // removed, retired or moved: a lookup and a walk of the chained map start over; in the
        // hopscotch map a lookup reads the entry it loaded, one whose key moved starts over, and
        // one meets the slot a compute has reserved.
        "late_read" if M::CHAINED => race::<M>(
            64,
            seed,
            |m| m.each(Insert, [1, 65, 129]),
            3,
            |id, t| match id {
                1 => {
                    stop_after("LookNext", 2, &FIRST, &SECOND);
                    t.call(Get, 129);
                }
                2 => {
                    stop_after("IterNext", 2, &FIRST, &SECOND);
                    t.call(Next, 0);
                }
                _ => {
                    wait_for(&FIRST, 2);
                    t.each(Remove, [65, 129]);
                    t.call(Insert, 193);
                    raise(&SECOND);
                }
            },
            &[1, 65, 129, 193],
        ),
        "late_read" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 1..33),
            3,
            |id, t| match id {
                1 => {
                    stop_after("LookCtl", 1, &FIRST, &SECOND);
                    t.call(Get, 2);
                    wait(&THIRD);
                    t.call(Get, 129);
                    raise(&FOURTH);
                }
                2 => {
                    stop_after("LookSlot", 1, &FIRST, &SECOND);
                    t.call(Get, 3);
                }
                _ => {
                    wait_for(&FIRST, 2);
                    t.call(Insert, 65); // moves key 2
                    t.call(Remove, 3);
                    raise(&SECOND);
                    t.calls += 1;
                    t.map.compute(129, 3003, || {
                        raise(&THIRD);
                        wait(&FOURTH);
                        true
                    });
                }
            },
            &[1, 2, 3, 65, 129],
        ),
        // Hopscotch: the insert of key 65 has chosen key 2 to move to slot 33. Key 2 is written
        // before the move holds its home, and in the next attempt key 33 takes slot 33.
        "late_move" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 1..33),
            3,
            |id, t| match id {
                1 => {
                    trace::after("MoveLoad", 1, || {
                        raise(&FIRST);
                        wait(&SECOND);
                        stop_after("MoveSame", 2, &THIRD, &FOURTH);
                    });
                    t.call(Insert, 65);
                }
                2 => {
                    wait(&FIRST);
                    t.call(Insert, 2);
                    raise(&SECOND);
                    wait(&THIRD);
                    t.call(Insert, 33);
                    raise(&FOURTH);
                }
                _ => t.any(8, &[Get, Contains], &[2, 3, 33, 65]),
            },
            &[1, 2, 3, 33, 65],
        ),
        // An insert fills the table past its load factor and is held up before it asks for the next
        // size, until others have doubled the table twice (D-9).
        "late_grow" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, 101..149),
            2,
            |id, t| match id {
                1 => {
                    // Its last step before it asks.
                    let counted = if M::CHAINED { "CountIn" } else { "Release" };
                    stop_after(counted, 1, &FIRST, &SECOND);
                    t.call(Insert, 149);
                }
                _ => {
                    wait(&FIRST);
                    t.each(Insert, 150..198);
                    raise(&SECOND);
                }
            },
            &[101, 149, 150, 197],
        ),
        // Hopscotch: a clear has emptied the slots 0 and 1 and taken the hop bits of home 1, whose
        // entries of slot 2 and 3 are still there for a walk (D-13).
        "late_clear" => race::<M>(
            64,
            seed,
            |m| m.each(Insert, [1, 65, 129, 2, 3, 40]),
            2,
            |id, t| match id {
                1 => {
                    stop_after("ClearBits", 2, &FIRST, &SECOND);
                    t.call(Clear, 0);
                }
                _ => {
                    wait(&FIRST);
                    t.each(Get, [65, 2]);
                    t.call(Next, 0);
                    raise(&SECOND);
                }
            },
            &[1, 65, 129, 2, 3, 40],
        ),
        other => panic!("no scenario {other}"),
    }
}
