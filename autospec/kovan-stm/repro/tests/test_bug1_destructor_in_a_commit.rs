//! STM-1: a commit hands each node it replaces to kovan while the variables it has not
//! published yet are still locked. kovan may free values there, and runs their destructors
//! ("The destructors of retired values run inside these operations", `kovan/src/lib.rs`). A
//! destructor that starts a transaction on one of those variables waits for a commit that
//! waits for the destructor: `atomically` retries for good, on this thread and on every other
//! one that touches the variables.
//!
//! What a caller can expect: `atomically` "handles transaction retries automatically", and
//! nothing says that a destructor must not call it. The crate's rule for the code it runs
//! itself is that "this closure will run after all locks are released"
//! (`Transaction::on_commit`).

mod common;

use common::{COMMITTED, DEADLINE, PATIENCE, SLOTS, replace_all, serial, within};
use kovan_stm::{Stm, TVar};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

/// A table of variables whose values look at the table when they are dropped.
static STM: Stm = Stm::new();
static TABLE: LazyLock<Vec<TVar<Option<Arc<Entry>>>>> =
    LazyLock::new(|| (0..SLOTS).map(|_| STM.tvar(None)).collect());

/// What the first destructor that runs tells the test: that it started, and then whether its
/// transaction committed.
struct Entry(mpsc::Sender<Option<bool>>);

static LOOKED: AtomicBool = AtomicBool::new(false);

impl Drop for Entry {
    fn drop(&mut self) {
        if LOOKED.swap(true, Ordering::SeqCst) {
            return;
        }
        println!(
            "a destructor runs; the commit it runs in is over: {}",
            COMMITTED.load(Ordering::SeqCst)
        );
        let _ = self.0.send(None);
        let seen = within(PATIENCE, &STM, |tx| {
            let mut used = 0;
            for slot in TABLE.iter() {
                used += u32::from(tx.load(slot)?.is_some());
            }
            Ok(used)
        });
        if let Err(stuck) = &seen {
            println!(
                "the destructor's transaction gave up after {} attempts",
                stuck.0
            );
        }
        let _ = self.0.send(Some(seen.is_ok()));
    }
}

#[test]
fn a_transaction_that_a_destructor_runs_commits() {
    let _serial = serial();
    let (tx, rx) = mpsc::channel();
    let committer = replace_all(
        &STM,
        &TABLE,
        // Shared by nobody else: the variable's node holds the only reference.
        {
            let tx: &'static mpsc::Sender<_> = Box::leak(Box::new(tx));
            move |_| Some(Arc::new(Entry(tx.clone())))
        },
        |_| None,
    );
    assert_eq!(rx.recv_timeout(DEADLINE), Ok(None), "no destructor ran");
    // The destructor's transaction is under way, and so is the commit it runs in, if it does.
    thread::sleep(Duration::from_millis(100));
    let others = within(PATIENCE / 4, &STM, |tx| {
        TABLE.iter().try_for_each(|slot| tx.load(slot).map(drop))
    });
    if let Err(stuck) = &others {
        println!(
            "another thread's transaction gave up after {} attempts",
            stuck.0
        );
    }
    let committed = rx
        .recv_timeout(DEADLINE)
        .expect("the destructor never ended");
    committer.join().expect("the committing thread panicked");
    assert_eq!(
        (committed, others.is_ok()),
        (Some(true), true),
        "(the destructor's transaction committed, another thread's did meanwhile)"
    );
}

/// The same in a program that does nothing unusual: a counter of the entries that are alive,
/// raised by the transaction that puts an entry into the table and lowered by the entry's
/// destructor.
mod alive {
    use super::*;

    static STM: Stm = Stm::new();
    static ALIVE: LazyLock<TVar<i64>> = LazyLock::new(|| STM.tvar(0));
    static SLOTS: LazyLock<Vec<TVar<Option<Arc<Entry>>>>> =
        LazyLock::new(|| (0..64).map(|_| STM.tvar(None)).collect());
    /// Puts done, by all threads, when the first destructor got stuck.
    static STUCK_AFTER: AtomicU64 = AtomicU64::new(0);
    static PUTS: AtomicU64 = AtomicU64::new(0);

    struct Entry;

    impl Drop for Entry {
        fn drop(&mut self) {
            if STUCK_AFTER.load(Ordering::Relaxed) != 0 {
                return;
            }
            let before = PUTS.load(Ordering::Relaxed);
            let lowered = within(PATIENCE, &STM, |tx| {
                let alive = tx.load(&ALIVE)?;
                tx.store(&ALIVE, alive - 1)
            });
            if let Err(stuck) = lowered {
                let puts = PUTS.load(Ordering::Relaxed);
                println!(
                    "a destructor's transaction gave up after {} attempts; entries all threads put in meanwhile: {}",
                    stuck.0,
                    puts - before
                );
                let _ = STUCK_AFTER.compare_exchange(0, puts, Ordering::Relaxed, Ordering::Relaxed);
            }
        }
    }

    #[test]
    fn a_counter_that_destructors_lower_is_always_lowered() {
        let _serial = serial();
        const THREADS: u64 = 4;
        /// How long the threads go on when no destructor gets stuck.
        const LIMIT: Duration = Duration::from_secs(60);
        let start = Instant::now();
        let threads: Vec<_> = (0..THREADS)
            .map(|t| {
                thread::spawn(move || {
                    let mut at = t.wrapping_mul(0x9e37_79b9_7f4a_7c15);
                    while STUCK_AFTER.load(Ordering::Relaxed) == 0 && start.elapsed() < LIMIT {
                        at = at.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                        let slot = &SLOTS[(at >> 58) as usize];
                        let entry = Arc::new(Entry);
                        // The other threads wait for a stuck commit too: they give up later
                        // than the destructor does.
                        let _ = within(PATIENCE * 4, &STM, |tx| {
                            let alive = tx.load(&ALIVE)?;
                            tx.store(&ALIVE, alive + 1)?;
                            tx.store(slot, Some(entry.clone()))
                        });
                        PUTS.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().expect("a thread panicked");
        }
        let stuck_after = STUCK_AFTER.load(Ordering::Relaxed);
        println!(
            "{} entries put in {:.1} s; a destructor stuck after {stuck_after} (0: none)",
            PUTS.load(Ordering::Relaxed),
            start.elapsed().as_secs_f64()
        );
        assert_eq!(
            stuck_after, 0,
            "a destructor's transaction was retried for good inside a commit; entries put before it"
        );
    }
}
