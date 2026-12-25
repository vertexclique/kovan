//! A commit publishes and unlocks every variable before it retires what it replaced:
//! kovan may run the destructors of retired values inside a retire, and a destructor may
//! run a transaction on a variable of the same commit.
//!
//! [`replace_all`] makes a commit whose retires run destructors: kovan frees a batch every
//! 64 retires, and the values replaced were born after the committer's guard.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_stm::{Stm, StmError, TVar};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, mpsc};
use std::thread;
use std::time::Duration;

/// How long a test waits for another thread before it fails.
const DEADLINE: Duration = Duration::from_secs(60);

/// How many variables a commit stores: the 64th retire frees the first 64 values.
const SLOTS: usize = 128;

/// One test at a time: a guard held by another test's thread would keep the values alive.
fn serial() -> MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// The first of the values to be dropped runs `look`, which is told whether the commit it
/// runs in was over.
struct Entry(Arc<Shared>);

struct Shared {
    looked: AtomicBool,
    /// The commit of [`replace_all`] is over: its commit hook has run.
    committed: AtomicBool,
    look: Box<dyn Fn() -> Result<(), String> + Send + Sync>,
    said: mpsc::Sender<(bool, Result<(), String>)>,
}

impl Drop for Entry {
    fn drop(&mut self) {
        let shared = &self.0;
        if shared.looked.swap(true, Ordering::SeqCst) {
            return;
        }
        let committed = shared.committed.load(Ordering::SeqCst);
        let seen = (shared.look)();
        let _ = shared.said.send((committed, seen));
    }
}

type Slots = LazyLock<Vec<TVar<Option<Arc<Entry>>>>>;

/// On a fresh thread, one transaction that stores `None` to every variable of `slots`.
/// After it began and before it stores, another thread stores an [`Entry`] to each. Returns
/// what the first destructor saw, once the commit's thread ended.
fn replace_all(
    slots: &'static Slots,
    stm: &'static Stm,
    look: impl Fn() -> Result<(), String> + Send + Sync + 'static,
) -> (bool, Result<(), String>) {
    let (said_tx, said_rx) = mpsc::channel();
    let (ended_tx, ended_rx) = mpsc::channel();
    let shared = Arc::new(Shared {
        looked: AtomicBool::new(false),
        committed: AtomicBool::new(false),
        look: Box::new(look),
        said: said_tx,
    });
    let committer = thread::spawn(move || {
        let mut first = true;
        stm.atomically(|tx| {
            let over = shared.clone();
            tx.on_commit(move || over.committed.store(true, Ordering::SeqCst));
            if std::mem::take(&mut first) {
                let shared = shared.clone();
                thread::spawn(move || {
                    // A thread's first retire moves kovan's epoch on, so what the second
                    // transaction allocates is born after the reservation above.
                    let spare = TVar::new(0);
                    stm.atomically(|tx| tx.store(&spare, 1));
                    stm.atomically(|tx| {
                        slots.iter().try_for_each(|slot| {
                            tx.store(slot, Some(Arc::new(Entry(shared.clone()))))
                        })
                    });
                })
                .join()
                .expect("the thread that stores first panicked");
            }
            slots.iter().try_for_each(|slot| tx.store(slot, None))
        });
        let _ = ended_tx.send(());
    });
    ended_rx
        .recv_timeout(DEADLINE)
        .expect("the commit whose destructors run transactions never ended");
    committer.join().expect("the committing thread panicked");
    said_rx.try_recv().expect("no destructor ran")
}

/// A destructor that runs a transaction on variables of the commit it runs in does not
/// wait for that commit for good.
#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_destructor_that_runs_a_transaction_ends() {
    static STM: Stm = Stm::new();
    static TABLE: Slots = LazyLock::new(|| (0..SLOTS).map(|_| STM.tvar(None)).collect());
    let _serial = serial();
    let (committed, seen) = replace_all(&TABLE, &STM, || {
        STM.atomically(|tx| TABLE.iter().try_for_each(|slot| tx.load(slot).map(drop)));
        Ok(())
    });
    assert!(!committed, "no destructor ran inside the commit");
    assert_eq!(seen, Ok(()));
}

/// A destructor that a commit's retire runs sees every variable of that commit published
/// and unlocked.
#[test]
#[cfg_attr(miri, ignore)] // threads
fn a_retire_of_a_commit_finds_every_variable_published_and_unlocked() {
    static STM: Stm = Stm::new();
    static TABLE: Slots = LazyLock::new(|| (0..SLOTS).map(|_| STM.tvar(None)).collect());
    let _serial = serial();
    let (committed, seen) = replace_all(&TABLE, &STM, || {
        let mut attempts = 0;
        STM.try_atomically(|tx| {
            attempts += 1;
            // Nothing else runs on these variables: a second attempt met a lock.
            if attempts > 1 {
                return Err(StmError::User("a variable is locked".into()));
            }
            for slot in TABLE.iter() {
                if tx.load(slot)?.is_some() {
                    return Err(StmError::User("a variable is not published".into()));
                }
            }
            Ok(())
        })
        .map_err(|e| e.to_string())
    });
    assert!(!committed, "no destructor ran inside the commit");
    assert_eq!(seen, Ok(()));
}
