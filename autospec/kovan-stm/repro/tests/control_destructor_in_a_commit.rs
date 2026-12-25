//! Controls for STM-1: the same destructor, which reads every variable of a table, when kovan
//! runs it outside a commit; and the same schedule, with the destructor inside the commit, when
//! its transaction stays away from the variables that commit has locked. Both commit at once,
//! so what stops the transaction of `test_bug1_destructor_in_a_commit.rs` is the lock.

mod common;

use common::{COMMITTED, DEADLINE, PATIENCE, SLOTS, replace_all, serial, within};
use kovan_stm::{Stm, TVar};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, mpsc};

static STM: Stm = Stm::new();
type Slot = TVar<Option<Arc<Entry>>>;
static TABLE: LazyLock<Vec<Slot>> = LazyLock::new(|| (0..SLOTS).map(|_| STM.tvar(None)).collect());
static ELSEWHERE: LazyLock<Vec<Slot>> =
    LazyLock::new(|| (0..SLOTS).map(|_| STM.tvar(None)).collect());

/// What the first destructor that runs reads, and where it reports the attempts it took.
struct Entry(&'static LazyLock<Vec<Slot>>, mpsc::Sender<Option<u64>>);

static LOOKED: AtomicBool = AtomicBool::new(false);
/// The destructor ran before the commit of `replace_all` had released its locks.
static IN_COMMIT: AtomicBool = AtomicBool::new(false);

impl Drop for Entry {
    fn drop(&mut self) {
        if LOOKED.swap(true, Ordering::SeqCst) {
            return;
        }
        IN_COMMIT.store(!COMMITTED.load(Ordering::SeqCst), Ordering::SeqCst);
        let mut attempts = 0;
        let read = within(PATIENCE, &STM, |tx| {
            attempts += 1;
            self.0.iter().try_for_each(|slot| tx.load(slot).map(drop))
        });
        let _ = self.1.send(read.ok().map(|()| attempts));
    }
}

#[test]
fn a_destructor_outside_a_commit_reads_the_table_at_its_first_attempt() {
    let _serial = serial();
    LOOKED.store(false, Ordering::SeqCst);
    let (tx, rx) = mpsc::channel();
    let entry = Arc::new(Entry(&TABLE, tx));
    STM.atomically(|tx| tx.store(&TABLE[0], Some(entry.clone())));
    drop(entry);
    // The commit retires the entry; the flush after it frees it.
    STM.atomically(|tx| tx.store(&TABLE[0], None));
    kovan::flush();
    assert_eq!(rx.recv_timeout(DEADLINE), Ok(Some(1)));
}

#[test]
fn a_destructor_in_a_commit_reads_other_variables_at_its_first_attempt() {
    let _serial = serial();
    LOOKED.store(false, Ordering::SeqCst);
    let (tx, rx) = mpsc::channel();
    let tx: &'static mpsc::Sender<_> = Box::leak(Box::new(tx));
    LazyLock::force(&ELSEWHERE);
    replace_all(
        &STM,
        &TABLE,
        move |_| Some(Arc::new(Entry(&ELSEWHERE, tx.clone()))),
        |_| None,
    )
    .join()
    .expect("the committing thread panicked");
    assert_eq!(rx.recv_timeout(DEADLINE), Ok(Some(1)));
    assert!(IN_COMMIT.load(Ordering::SeqCst), "it ran after the commit");
}
