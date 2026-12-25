//! The bytes a structure of kovan holds while one thread produces and another consumes: the
//! highest count of allocated bytes during a run, less the count before the structure was
//! made. The producer is never more than `WINDOW` values ahead, so what is counted beyond
//! the structure and those values is what the reclamation has retired and not yet freed.
//! Only API that kovan 0.2.6 already has, so the same source builds against every tree.
//!
//! `retained [workload ...]` prints `workload,peak_bytes,ops_per_second` for the workloads
//! named, or for all: the highest peak and the highest rate of `ROUNDS` runs of each. Every
//! workload runs in a process of its own, so that nothing an earlier one retired is freed
//! under a later one's count. The peak depends on how the two threads fall against each
//! other, so it moves between runs; the rate is that of a machine with other work on it
//! unless the machine is quiet.

use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::process::Command;
use std::sync::atomic::{AtomicIsize, AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

use kovan::Atom;
use kovan_map::{HashMap, HopscotchMap};
use kovan_mvcc::KovanMVCC;
use kovan_queue::seg_queue::SegQueue;
use kovan_stm::Stm;

/// Values a workload produces and consumes.
const OPS: u64 = 1_000_000;
/// Transactions of `mvcc`.
const MVCC_TXNS: u64 = 20_000;
/// Values the producer may be ahead of the consumer.
const WINDOW: u64 = 64;
/// The same for `map-hopscotch-level`: few enough that the map's first table is never grown
/// (it grows past 48 values), so no table is retired and the rate is that of the inserts and
/// removes alone. With `WINDOW` the table grows and shrinks as the two threads fall.
const LEVEL: u64 = 32;
/// Runs of each workload.
const ROUNDS: usize = 5;
/// The argument that makes a process run the one workload named after it.
const ONE: &str = "--one";

type Value = [u64; 8];

/// Every workload: its name, the operations of one run, and the run.
const WORKLOADS: &[(&str, u64, fn())] = &[
    ("seg-queue", OPS, seg_queue),
    ("channel-unbounded", OPS, channel_unbounded),
    ("channel-bounded", OPS, channel_bounded),
    ("map-chained", OPS, map_chained),
    ("map-hopscotch", OPS, map_hopscotch),
    ("map-hopscotch-level", OPS, map_hopscotch_level),
    ("atom", OPS, atom),
    ("stm", OPS, stm),
    ("mvcc", MVCC_TXNS, mvcc),
];

static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);

struct Counting;

fn grew(by: usize) {
    let now = LIVE.fetch_add(by as isize, Ordering::Relaxed) + by as isize;
    PEAK.fetch_max(now, Ordering::Relaxed);
}

// SAFETY: every call goes to `System` with the arguments it was given.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        grew(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// One thread calls `produce` with every number below `ops` and another `consume`, the
/// producer at most `window` ahead and the consumer never ahead.
fn pair(ops: u64, window: u64, produce: impl Fn(u64) + Sync, consume: impl Fn(u64) + Sync) {
    let (made, taken) = (AtomicU64::new(0), AtomicU64::new(0));
    thread::scope(|s| {
        s.spawn(|| {
            for i in 0..ops {
                while i - taken.load(Ordering::Acquire) >= window {
                    thread::yield_now();
                }
                produce(i);
                made.store(i + 1, Ordering::Release);
            }
        });
        s.spawn(|| {
            for i in 0..ops {
                while made.load(Ordering::Acquire) <= i {
                    thread::yield_now();
                }
                consume(i);
                taken.store(i + 1, Ordering::Release);
            }
        });
    });
}

/// Runs `workload` `ROUNDS` times and prints its row.
fn measure(name: &str, ops: u64, workload: fn()) {
    let (mut peak, mut rate) = (0, 0.0_f64);
    for _ in 0..ROUNDS {
        // What an earlier round left retired on this thread is not this round's.
        kovan::flush();
        let before = LIVE.load(Ordering::Relaxed);
        PEAK.store(before, Ordering::Relaxed);
        let start = Instant::now();
        workload();
        rate = rate.max(ops as f64 / start.elapsed().as_secs_f64());
        peak = peak.max(PEAK.load(Ordering::Relaxed) - before);
    }
    println!("{name},{peak},{rate:.0}");
}

fn seg_queue() {
    let queue = SegQueue::<Value>::new();
    pair(
        OPS,
        WINDOW,
        |i| {
            queue.push([i; 8]);
        },
        |_| assert!(queue.pop().is_some()),
    );
}

/// A send and its receive: the two flavors have the same methods and no trait.
macro_rules! channel_workload {
    ($channel:expr) => {{
        let (sender, receiver) = $channel;
        pair(
            OPS,
            WINDOW,
            |i| {
                sender.send([i; 8]);
            },
            |_| assert!(receiver.try_recv().is_some()),
        );
    }};
}

fn channel_unbounded() {
    channel_workload!(kovan_channel::unbounded::<Value>())
}

fn channel_bounded() {
    channel_workload!(kovan_channel::bounded::<Value>(WINDOW as usize))
}

/// An insert and its remove, on one map type: the two have the same methods and no trait.
macro_rules! map_workload {
    ($map:expr, $window:expr) => {{
        let map = $map;
        pair(
            OPS,
            $window,
            |i| {
                black_box(map.insert(i, [i; 8]));
            },
            |i| assert!(map.remove(&i).is_some()),
        );
    }};
}

fn map_chained() {
    map_workload!(HashMap::<u64, Value>::new(), WINDOW)
}

fn map_hopscotch() {
    map_workload!(HopscotchMap::<u64, Value>::new(), WINDOW)
}

fn map_hopscotch_level() {
    map_workload!(HopscotchMap::<u64, Value>::new(), LEVEL)
}

/// Every store retires the value before it; the other thread reads.
fn atom() {
    let atom = Atom::new([0_u64; 8]);
    pair(
        OPS,
        WINDOW,
        |i| atom.store([i; 8]),
        |_| {
            black_box(atom.load()[0]);
        },
    );
}

fn stm() {
    let stm = Stm::new();
    let var = stm.tvar([0_u64; 8]);
    pair(
        OPS,
        WINDOW,
        |i| stm.atomically(|tx| tx.store(&var, [i; 8])),
        |_| {
            black_box(stm.atomically(|tx| tx.load(&var)));
        },
    );
}

fn mvcc() {
    let db = KovanMVCC::new();
    pair(
        MVCC_TXNS,
        WINDOW,
        |i| {
            let mut txn = db.begin();
            txn.write("key", i.to_le_bytes().to_vec())
                .expect("the write was buffered");
            txn.commit().expect("no transaction is in the way");
        },
        // A read that meets the next commit's lock answers an error: counted as a read.
        |_| {
            let _ = black_box(db.begin().read("key"));
        },
    );
}

fn main() {
    let mut asked: Vec<String> = std::env::args().skip(1).collect();
    if asked.first().is_some_and(|first| first == ONE) {
        let name = asked.get(1).expect("a workload after --one");
        let (_, ops, workload) = WORKLOADS
            .iter()
            .find(|(known, ..)| known == name)
            .unwrap_or_else(|| panic!("no workload named {name}"));
        measure(name, *ops, *workload);
        return;
    }
    if asked.is_empty() {
        asked = WORKLOADS
            .iter()
            .map(|(name, ..)| name.to_string())
            .collect();
    }
    println!("workload,peak_bytes,ops_per_second");
    let this = std::env::current_exe().expect("the path of this program");
    for name in asked {
        let status = Command::new(&this)
            .args([ONE, &name])
            .status()
            .expect("this program started again");
        assert!(status.success(), "workload {name} did not run to its end");
    }
}
