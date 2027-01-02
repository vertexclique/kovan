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
//!
//! No case waits for good. The threads of a case meet at a [`Gate`], which opens whoever is
//! missing, the waits a property makes itself end at [`DEADLINE`], and a case that still
//! does not end (a wake-up that never comes inside a structure) ends the process with the
//! property's name after [`CASE_LIMIT`].

pub mod attempts;
pub mod channels;
pub mod hashers;
pub mod heap;
pub mod interposed;
pub mod kinds;
pub mod late;
pub mod lin;
pub mod maps;
pub mod nodes;
pub mod panics;
pub mod turns;
pub mod versions;
pub mod wakers;

use std::alloc::{GlobalAlloc, Layout, System};
use std::any::Any;
use std::collections::BTreeSet;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::io::Write;
use std::ptr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Once};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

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
/// follows a pointer that faults, or reads a value no test wrote. (A block kovan keeps for
/// its next allocation, with the feature `recycle`, is not given back, so it keeps what it
/// held: the ledger is what tells a read of its old value.)
pub struct Dirty;

// SAFETY: every block is the system allocator's, asked for and given back with the layout
// the caller passed. The fills stay inside the block: `size` bytes from its start, written
// after the system handed it out and before the system takes it back. `realloc` is the
// trait's own (a new block, a copy, the old block freed), so a grown block's new bytes are
// filled too. `alloc_zeroed` is the system's: zero is what the caller asked for.
// Each block is preceded by a header of `head_of` bytes, whose first four hold the mark of a
// counted block (see `heap`).
unsafe impl GlobalAlloc for Dirty {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let Some(whole) = headed(layout) else {
            return ptr::null_mut();
        };
        let head = unsafe { System.alloc(whole) };
        if head.is_null() {
            return head;
        }
        unsafe {
            let block = head.add(head_of(layout));
            block.write_bytes(FRESH, layout.size());
            head.cast::<u32>()
                .write_unaligned(heap::taken(layout.size()));
            block
        }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let Some(whole) = headed(layout) else {
            return ptr::null_mut();
        };
        let head = unsafe { System.alloc_zeroed(whole) };
        if head.is_null() {
            return head;
        }
        unsafe {
            head.cast::<u32>()
                .write_unaligned(heap::taken(layout.size()));
            head.add(head_of(layout))
        }
    }

    unsafe fn dealloc(&self, block: *mut u8, layout: Layout) {
        unsafe {
            let head = block.sub(head_of(layout));
            heap::given(layout.size(), head.cast::<u32>().read_unaligned());
            // Volatile writes: a plain fill of a block about to be freed is a write that
            // nothing reads, one a compiler may drop.
            for at in 0..layout.size() {
                block.add(at).write_volatile(FREED);
            }
            let whole =
                Layout::from_size_align_unchecked(layout.size() + head_of(layout), layout.align());
            System.dealloc(head, whole);
        }
    }
}

/// The bytes before a block: a multiple of its alignment, room for a mark.
fn head_of(layout: Layout) -> usize {
    layout.align().max(size_of::<u32>())
}

/// The layout of a block and its header, when there is one.
fn headed(layout: Layout) -> Option<Layout> {
    let size = layout.size().checked_add(head_of(layout))?;
    Layout::from_size_align(size, layout.align()).ok()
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
    panics::install_hook();
    Config::default()
}

/// Locks `mutex`, whatever a thread that panicked with it left: the books and the turns stay
/// usable after a failed case.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// How long a wait that correct code ends at once may last before the case fails: the
/// threads of a case reaching their start, a value offered to a full queue being taken, a
/// transaction committing.
pub const DEADLINE: Duration = Duration::from_secs(60);

/// How long one case may run before the process is ended, with the name of the thread it
/// runs on (the property's). A case that waits for good inside a structure (a wake-up that
/// never comes, a lock never given back) fails no assertion: without this it leaves a job
/// that ran out of time and no word of which property. Longer than [`DEADLINE`], so a wait
/// that a property bounds itself is reported by the property. `KOVAN_PBT_CASE_LIMIT_MS`
/// gives another limit, in milliseconds, for a machine many times slower.
pub const CASE_LIMIT: Duration = Duration::from_secs(300);

/// [`CASE_LIMIT`], or the limit `KOVAN_PBT_CASE_LIMIT_MS` gives.
fn case_limit() -> Duration {
    let Ok(given) = std::env::var("KOVAN_PBT_CASE_LIMIT_MS") else {
        return CASE_LIMIT;
    };
    match given.parse() {
        Ok(milliseconds) => Duration::from_millis(milliseconds),
        Err(error) => {
            eprintln!(
                "KOVAN_PBT_CASE_LIMIT_MS={given} is not a number of milliseconds ({error}): \
                 a case may run {CASE_LIMIT:?}"
            );
            CASE_LIMIT
        }
    }
}

static SERIAL: Mutex<()> = Mutex::new(());

/// The case that runs: when it began, and on which thread.
static CASE: Mutex<Option<(Instant, Thread)>> = Mutex::new(None);

/// A case's turn, from [`serial`]: given back when it drops.
pub struct Serial {
    _turn: MutexGuard<'static, ()>,
}

impl Drop for Serial {
    fn drop(&mut self) {
        heap::count(false);
        *lock(&CASE) = None;
    }
}

/// The turn every test case holds while it runs, so that no thread of another property holds
/// a kovan guard meanwhile. A case that failed (panicked) leaves the turn usable. A case
/// that holds its turn longer than [`CASE_LIMIT`] ends the process.
pub fn serial() -> Serial {
    static WATCHED: Once = Once::new();
    WATCHED.call_once(|| {
        let limit = case_limit();
        let watchdog = thread::Builder::new()
            .name("case-watchdog".into())
            .spawn(move || watch(limit));
        if let Err(error) = watchdog {
            eprintln!(
                "no thread to watch the cases, one that waits for good is not reported: {error}"
            );
        }
    });
    let turn = lock(&SERIAL);
    *lock(&CASE) = Some((Instant::now(), thread::current()));
    heap::begin();
    Serial { _turn: turn }
}

/// Ends the process when a case outlives `limit`. It sleeps until the case that runs would
/// reach the limit (a case that begins during a sleep is younger than the limit at its
/// end), so it costs a case nothing.
fn watch(limit: Duration) -> ! {
    loop {
        let age = lock(&CASE)
            .as_ref()
            .map(|(began, on)| (began.elapsed(), on.clone()));
        let left = match age {
            None => limit,
            Some((age, on)) => match limit.checked_sub(age) {
                Some(left) => left,
                None => {
                    // Written to the process's own stderr: what this thread prints the
                    // usual way goes where the test that started it has its output kept,
                    // and that is never shown once the process is ended.
                    let _ = writeln!(
                        std::io::stderr(),
                        "a case of the property on thread `{}` did not end in {limit:?}: \
                         the process ends here. The run's seed is in .ephyra/seeds/.",
                        on.name().unwrap_or("?")
                    );
                    std::process::abort();
                }
            },
        };
        thread::sleep(left.max(Duration::from_millis(1)));
    }
}

/// A place where the threads of a case wait until they are let go, all at once. Unlike a
/// barrier it opens whoever is missing: a thread that did not start, or that failed on its
/// way, leaves no other waiting for it.
#[derive(Default)]
pub struct Gate {
    /// How many threads reached the gate, and what they are told once it is open.
    state: Mutex<(usize, Option<bool>)>,
    changed: Condvar,
}

impl Gate {
    /// Says that this thread is at the gate, and waits there until it opens. False when
    /// the threads were called off: the thread ends without doing its part.
    pub fn wait(&self) -> bool {
        let mut state = lock(&self.state);
        state.0 += 1;
        self.changed.notify_all();
        loop {
            if let Some(go) = state.1 {
                return go;
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    /// Waits until `threads` threads reached the gate. False when [`DEADLINE`] passed first.
    pub fn filled(&self, threads: usize) -> bool {
        let deadline = Instant::now() + DEADLINE;
        let mut state = lock(&self.state);
        while state.0 < threads {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            state = self
                .changed
                .wait_timeout(state, left)
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .0;
        }
        true
    }

    /// Opens the gate for the threads at it and for every one that comes later: they go on
    /// (`go`), or are called off.
    pub fn open(&self, go: bool) {
        lock(&self.state).1 = Some(go);
        self.changed.notify_all();
    }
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
    lock(&ALIVE)
}

/// Which values of one test case are alive. The books are the process's, kept outside the
/// values, and a case's values are the ones made since its ledger: cases run one at a time
/// ([`serial`]), so what an earlier, failed case left behind is not counted here.
pub struct Ledger {
    first: u64,
    double_drops: usize,
    dead_reads: usize,
    nothings: isize,
}

impl Ledger {
    /// A ledger with no value. Made with [`serial`] held.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            first: MADE.load(Ordering::SeqCst),
            double_drops: DOUBLE_DROPS.load(Ordering::SeqCst),
            dead_reads: DEAD_READS.load(Ordering::SeqCst),
            nothings: kinds::nothings(),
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

    /// How many of the case's values are alive, the zero-sized ones included.
    pub fn live(&self) -> usize {
        let tracked = alive().range(self.first..).count();
        tracked.saturating_add_signed(self.nothings())
    }

    /// How many more [`kinds::Nothing`]s are alive than when the case began.
    fn nothings(&self) -> isize {
        kinds::nothings() - self.nothings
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
        assert!(
            self.nothings() >= 0,
            "{what}: a zero-sized value was dropped twice"
        );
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
/// before this returns. A panic on one of them is raised again here, after the others
/// ended, as a panic of the call to `together`: the failures of one call shrink as one.
/// (The thread's own panic, with its place, is printed when it happens.) A thread that
/// does not start, or does not reach its start by [`DEADLINE`], fails the case with every
/// thread that did start called off and joined.
#[track_caller]
pub fn together<I: Send, R: Send>(inputs: Vec<I>, body: impl Fn(usize, I) -> R + Sync) -> Vec<R> {
    let threads = inputs.len();
    let start = Gate::default();
    let counted = heap::counting();
    let mut refused = None;
    let results: Vec<thread::Result<Option<R>>> = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(threads);
        for (index, input) in inputs.into_iter().enumerate() {
            let (start, body) = (&start, &body);
            let spawned = thread::Builder::new().spawn_scoped(scope, move || {
                heap::count(counted);
                start.wait().then(|| body(index, input))
            });
            match spawned {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    refused = Some(error);
                    break;
                }
            }
        }
        start.open(refused.is_none() && start.filled(threads));
        // Joined by handle: the scope's own wait ends before a thread's exit does.
        handles.into_iter().map(|handle| handle.join()).collect()
    });
    if let Some(error) = refused {
        panic!("a thread of the case did not start: {error}");
    }
    let mut answers = Vec::with_capacity(threads);
    for (index, result) in results.into_iter().enumerate() {
        match result {
            Ok(Some(answer)) => answers.push(answer),
            Ok(None) => panic!("the {threads} threads of the case did not reach their start"),
            Err(panic) => panic!("thread {index}: {}", said(panic.as_ref())),
        }
    }
    answers
}

/// What a panic said.
pub fn said(panic: &(dyn Any + Send)) -> &str {
    if let Some(said) = panic.downcast_ref::<&str>() {
        said
    } else if let Some(said) = panic.downcast_ref::<String>() {
        said
    } else {
        "a panic that said nothing"
    }
}
