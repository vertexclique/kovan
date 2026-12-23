//! Support for the property tests of the kovan crates in `tests/`, written with ephyra.
//!
//! The properties count values: every value a structure is handed leaves it exactly once
//! (dropped once, never leaked, never dropped twice), and none is read after its drop. A
//! [`Tracked`] value records whether it is alive in its [`Ledger`], outside its own memory, so
//! a property reads liveness without following a pointer that may dangle. Each test case has
//! a ledger of its own.
//!
//! kovan's reclamation is one per process, and a retired value waits for every thread that
//! holds a guard. A property that says "everything is dropped by now" therefore runs while
//! no thread of another property is in a critical section: [`serial`] is the lock they take.
//!
//! Every test binary allocates through [`Dirty`]: a block arrives filled with a pattern and
//! is filled again when it is given back, so bytes a structure publishes without writing
//! them, and bytes it reads after it freed them, are never the zeroes or the old values that
//! would let the read pass.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeSet;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, MutexGuard, Once};
use std::thread;

use ephyra::Config;
use ephyra::sink::{self, RunInfo, RunSink, Sink};

/// What a block holds when it is handed out. As a word it is a pointer no address space
/// maps, an odd count and an era that reserves everything: nothing a structure may take for
/// an empty one.
const FRESH: u8 = 0x55;

/// What a block holds once it was given back: a pointer no address space maps, and the id
/// of no [`Tracked`] value.
const FREED: u8 = 0x5A;

/// The system's allocator with no byte left to chance: [`FRESH`] in every block handed out,
/// [`FREED`] in every block given back. Memory new from the system reads as zero, which is
/// what a null pointer, an empty table and a slot at rest look like, and freed memory keeps
/// its last values for a while: a structure that reads either one works by luck. Here it
/// follows a pointer that faults, or reads a value no test wrote.
pub struct Dirty;

// SAFETY: every block is the system allocator's, asked for and given back with the layout
// the caller passed. The fills stay inside the block: `size` bytes from its start, written
// after the system handed it out and before the system takes it back. `realloc` is the
// trait's own (a new block, a copy, the old block freed), so a grown block's new bytes are
// filled too.
unsafe impl GlobalAlloc for Dirty {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let block = unsafe { System.alloc(layout) };
        if !block.is_null() {
            unsafe { block.write_bytes(FRESH, layout.size()) };
        }
        block
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        unsafe {
            block.write_bytes(FREED, layout.size());
            System.dealloc(block, layout);
        }
    }
}

#[global_allocator]
static ALLOCATOR: Dirty = Dirty;

/// Records each run's seed in `.ephyra/seeds/<property>` before the run's first case. A case
/// that ends the process (a fault, a stack overflow) or never returns leaves no report; the
/// seed is what generates its input again (`EPHYRA_SEED`).
struct Seeds;

impl Sink for Seeds {
    fn open(&self, run: &RunInfo<'_>) -> Option<Box<dyn RunSink>> {
        let dir = std::path::Path::new(".ephyra/seeds");
        let written = std::fs::create_dir_all(dir)
            .and_then(|()| std::fs::write(dir.join(run.property), format!("{}\n", run.seed)));
        if let Err(error) = written {
            eprintln!(
                "the seed of {} ({}) was not recorded: {error}",
                run.property, run.seed
            );
        }
        None
    }
}

/// The configuration every property starts from: ephyra's own, with each run's seed
/// recorded before its first case (see `.ephyra/seeds/` in the README).
pub fn config() -> Config {
    static RECORDED: Once = Once::new();
    RECORDED.call_once(|| sink::install(Seeds));
    Config::default()
}

static SERIAL: Mutex<()> = Mutex::new(());

/// The lock every test case holds while it runs, so that no thread of another property holds
/// a kovan guard meanwhile. A case that failed (panicked) leaves the lock usable.
pub fn serial() -> MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// How many times [`Ledger::settle`] flushes before it says that values were never dropped.
/// With no guard held anywhere one flush frees what its thread retired; the rest is for what
/// other threads' exits handed over.
const FLUSHES: usize = 4096;

/// The ids of the values alive, of every case of the process. An id is given once: a block
/// of [`FRESH`] or [`FREED`] bytes read as a value has the id of none.
static ALIVE: Mutex<BTreeSet<u64>> = Mutex::new(BTreeSet::new());
static MADE: AtomicU64 = AtomicU64::new(1);
static DOUBLE_DROPS: AtomicUsize = AtomicUsize::new(0);
static DEAD_READS: AtomicUsize = AtomicUsize::new(0);

fn alive() -> MutexGuard<'static, BTreeSet<u64>> {
    ALIVE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Which values of one test case are alive. The books are the process's, kept outside the
/// values, and a case's values are the ones made since its ledger: cases run one at a time
/// ([`serial`]), so what an earlier, failed case left behind is not counted here.
pub struct Ledger {
    first: u64,
    double_drops: usize,
    dead_reads: usize,
}

impl Ledger {
    /// A ledger with no value. Made with [`serial`] held.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            first: MADE.load(Ordering::SeqCst),
            double_drops: DOUBLE_DROPS.load(Ordering::SeqCst),
            dead_reads: DEAD_READS.load(Ordering::SeqCst),
        })
    }

    /// A new live value carrying `tag`.
    pub fn make(&self, tag: u64) -> Tracked {
        Tracked::new(tag)
    }

    /// Whether the value of `id` is alive.
    pub fn is_alive(&self, id: u64) -> bool {
        alive().contains(&id)
    }

    /// How many of the case's values are alive.
    pub fn live(&self) -> usize {
        alive().range(self.first..).count()
    }

    /// How many values were dropped a second time since the case began.
    pub fn double_drops(&self) -> usize {
        DOUBLE_DROPS.load(Ordering::SeqCst) - self.double_drops
    }

    /// How many values were read or cloned after their drop since the case began.
    pub fn dead_reads(&self) -> usize {
        DEAD_READS.load(Ordering::SeqCst) - self.dead_reads
    }

    /// Fails unless exactly `expected` values are alive once this thread has flushed what it
    /// retired, none was dropped twice and none was read after its drop. Call it with every
    /// guard of the case dropped and every thread it started joined.
    pub fn settle(&self, expected: usize, what: &str) {
        for _ in 0..FLUSHES {
            kovan::flush();
            if self.live() <= expected {
                break;
            }
            thread::yield_now();
        }
        let live = self.live();
        assert!(
            live <= expected,
            "{what}: {} values were never dropped",
            live - expected
        );
        assert!(
            live == expected,
            "{what}: {} values still in use were dropped",
            expected - live
        );
        assert!(
            self.double_drops() == 0,
            "{what}: a value was dropped twice"
        );
        assert!(
            self.dead_reads() == 0,
            "{what}: a value was read after its drop"
        );
    }
}

/// A value that records whether it is alive, by an id of its own, in the process's books.
/// It holds no pointer: read from freed or unwritten memory it is a value that was never
/// made, which the books count, not a fault. Two values are equal when their tags are; a
/// clone is a new value with the same tag.
pub struct Tracked {
    id: u64,
    /// What the value carries. Public so that a projection (`Atom::map`) can borrow it;
    /// [`tag`](Self::tag) reads it and checks that the value is alive.
    pub tag: u64,
}

impl Tracked {
    fn new(tag: u64) -> Self {
        let id = MADE.fetch_add(1, Ordering::SeqCst);
        alive().insert(id);
        Self { id, tag }
    }

    /// The value's id.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The value's tag. A read of a value that is not alive is counted.
    pub fn tag(&self) -> u64 {
        if !alive().contains(&self.id) {
            DEAD_READS.fetch_add(1, Ordering::SeqCst);
        }
        self.tag
    }
}

impl Clone for Tracked {
    fn clone(&self) -> Self {
        Self::new(self.tag())
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        if !alive().remove(&self.id) {
            DOUBLE_DROPS.fetch_add(1, Ordering::SeqCst);
        }
    }
}

impl PartialEq for Tracked {
    fn eq(&self, other: &Self) -> bool {
        self.tag() == other.tag()
    }
}

impl Eq for Tracked {}

impl Hash for Tracked {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.tag().hash(state);
    }
}

impl fmt::Debug for Tracked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Tracked({} #{})", self.tag, self.id)
    }
}

/// Runs `body` once per input, each on a thread of its own, all released together, and
/// answers what each returned, in the inputs' order. Every thread is joined, its exit over,
/// before this returns; a panic on one of them is raised again here, after the others ended.
pub fn together<I: Send, R: Send>(inputs: Vec<I>, body: impl Fn(usize, I) -> R + Sync) -> Vec<R> {
    let start = Barrier::new(inputs.len());
    let results: Vec<thread::Result<R>> = thread::scope(|scope| {
        let handles: Vec<_> = inputs
            .into_iter()
            .enumerate()
            .map(|(index, input)| {
                let (start, body) = (&start, &body);
                scope.spawn(move || {
                    start.wait();
                    body(index, input)
                })
            })
            .collect();
        // Joined by handle: the scope's own wait ends before a thread's exit does.
        handles.into_iter().map(|handle| handle.join()).collect()
    });
    results
        .into_iter()
        .map(|result| result.unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
        .collect()
}
