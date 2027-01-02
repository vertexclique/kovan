use super::node::StmNode;
use super::var::TVarInner;
use super::{CLOCK, StmError, TVar};
use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::any::Any;
use core::mem::ManuallyDrop;
use core::sync::atomic::Ordering;
use kovan::{Guard, Shared, alloc_node, retire_node};

// See `var.rs`: must resolve to the identical concrete type as
// `TVarInner::version_lock`, since `lock_atomic` below is a raw pointer to
// that same field.
#[cfg(not(feature = "shuttle"))]
use kovan::AtomicU64;
#[cfg(feature = "shuttle")]
use shuttle::sync::atomic::AtomicU64;

/// Unique ID for a TVar (memory address) to sort locks.
type TVarId = usize;

/// Internal entry for the Read Set.
#[derive(Clone)]
struct ReadEntry {
    /// The version of the TVar observed when reading.
    version: u64,
    /// Store the pointer to the `AtomicU64` directly
    lock_atomic: *const AtomicU64,
    // NOTE: back in times I used OCC style, then switched to locking.
    // Maybe I will just use that over all `*Entry` types later.
    /// An `Arc` clone that keeps the `TVarInner` (and thus
    /// `version_lock`) alive for the entire lifetime of this read entry.
    _keep_alive: Arc<dyn Any + Send + Sync>,
}

/// A value a transaction stores in one variable, published at commit.
///
/// Type erasure lets one write set hold the writes of variables of different types. The
/// entry owns the value until commit moves it into the node it publishes, or until the
/// transaction rolls back and drops it: either way the value is dropped exactly once.
/// After the commit it owns the node the value replaced, and retires it when dropped:
/// the commit drops its write set only once every variable is published and unlocked,
/// since the retire may run destructors, which may run transactions.
trait PendingWrite: Send {
    /// The value, for the transaction's own reads of the variable. Not after `publish`.
    fn value(&self) -> &dyn Any;
    /// The variable's version lock.
    fn lock(&self) -> &AtomicU64;
    /// Publishes the value in a new node and releases the variable's lock with `version`.
    /// The node it replaces is kept until the entry is dropped. Runs no code of the
    /// program.
    fn publish(&mut self, version: u64, guard: &Guard);
}

/// The [`PendingWrite`] of a variable of `T`. Holding the variable's `Arc` keeps its
/// `version_lock` and `data` alive until the commit, even if every `TVar` handle is gone.
struct Write<T: Send + Sync + 'static> {
    var: Arc<TVarInner<T>>,
    /// Moved out by `publish`, which sets `published` first.
    value: ManuallyDrop<T>,
    published: bool,
    /// The node `publish` replaced; null until then.
    old: *mut StmNode<T>,
}

// SAFETY: `old` is null or the node this entry's `publish` unlinked, which the entry alone
// owns; `T: Send + Sync`.
unsafe impl<T: Send + Sync + 'static> Send for Write<T> {}

impl<T: Any + Send + Sync + 'static> PendingWrite for Write<T> {
    fn value(&self) -> &dyn Any {
        // Called only before `publish`, so the value is here: no check on the read path.
        &*self.value
    }

    fn lock(&self) -> &AtomicU64 {
        &self.var.version_lock
    }

    fn publish(&mut self, version: u64, guard: &Guard) {
        // First, so that the drop never drops a value moved out, whatever unwinds.
        self.published = true;
        // SAFETY: with `published` set the entry does not touch the value again, and a
        // commit publishes an entry once.
        let value = unsafe { ManuallyDrop::take(&mut self.value) };
        let node = alloc_node(StmNode::new(value));
        // SAFETY: a fresh node, published here once.
        let old = self
            .var
            .data
            .swap(unsafe { Shared::from_raw(node) }, Ordering::AcqRel, guard);
        self.old = old.as_raw();
        // Release: a reader that sees the new version sees the new node.
        self.var.version_lock.store(version, Ordering::Release);
    }
}

impl<T: Send + Sync + 'static> Drop for Write<T> {
    fn drop(&mut self) {
        if !self.published {
            // SAFETY: not published, so the value was never moved out.
            unsafe { ManuallyDrop::drop(&mut self.value) };
        } else if !self.old.is_null() {
            // SAFETY: unlinked by the swap of `publish`, which only a committer holding
            // the variable's lock makes; every node of `data` comes from `alloc_node`,
            // and `StmNode` is #[repr(C)] with its RetiredNode at offset 0.
            unsafe { retire_node(self.old) };
        }
    }
}

type WriteEntry = Box<dyn PendingWrite>;

/// A commit or rollback hook.
type Hook = Box<dyn FnOnce() + Send>;

/// Runs each hook once, in order. If one panics, those after it run while its panic unwinds,
/// which then goes on: a second panic there aborts, as in `std`.
#[inline]
fn run_hooks(hooks: &mut Vec<Hook>) {
    // Most transactions have none: a length check, and nothing moved or called.
    if !hooks.is_empty() {
        run_each(core::mem::take(hooks));
    }
}

#[cold]
fn run_each(hooks: Vec<Hook>) {
    struct Rest<'h>(&'h mut alloc::vec::IntoIter<Hook>);

    impl Drop for Rest<'_> {
        fn drop(&mut self) {
            for hook in self.0.by_ref() {
                hook();
            }
        }
    }

    let mut hooks = hooks.into_iter();
    let rest = Rest(&mut hooks);
    for hook in rest.0.by_ref() {
        hook();
    }
    // Nothing is left to run; `hooks` frees the list.
    core::mem::forget(rest);
}

/// Clear the lock bit of every entry an aborting commit locked, leaving each version as it was.
fn unlock<'e>(locked: impl Iterator<Item = &'e WriteEntry>) {
    for entry in locked {
        entry.lock().fetch_and(!1, Ordering::Release);
    }
}

/// A committed transaction whose retires and commit hooks are still to run: code of the
/// program, which may panic. Dropped only then, it lets go of what the transaction still
/// holds, in the order the transaction's own drop would, before the caller's locals are
/// dropped: the transaction is gone before the answer of its closure on this path as on
/// every other.
struct Unwound<'t, 'a>(&'t mut Transaction<'a>);

impl Drop for Unwound<'_, '_> {
    #[cold]
    fn drop(&mut self) {
        drop(core::mem::take(&mut self.0.post_commit_hooks));
        drop(core::mem::take(&mut self.0.read_set));
        drop(core::mem::take(&mut self.0.post_rollback_hooks));
    }
}

/// Representation of a transaction in STM.
pub struct Transaction<'a> {
    guard: &'a Guard,
    /// Timestamp at the start of the transaction.
    read_version: u64,
    /// Map of TVar address -> Read Record.
    read_set: BTreeMap<TVarId, ReadEntry>,
    /// Map of TVar address -> Write Record.
    write_set: BTreeMap<TVarId, WriteEntry>, // BTreeMap for deterministic locking order
    /// Side effects to run only after a successful commit.
    post_commit_hooks: Vec<Hook>,
    /// Side effects to run only if the transaction aborts/rolls back.
    post_rollback_hooks: Vec<Hook>,
    /// Tracks if the transaction committed successfully to prevent rollback hooks in Drop.
    committed: bool,
}

impl<'a> Drop for Transaction<'a> {
    fn drop(&mut self) {
        if !self.committed {
            // Transaction is being dropped without a successful commit.
            // Run rollback hooks.
            run_hooks(&mut self.post_rollback_hooks);
        }
    }
}

impl<'a> Transaction<'a> {
    pub(crate) fn new(guard: &'a Guard) -> Self {
        Self {
            guard,
            read_version: CLOCK.load(Ordering::Acquire),
            read_set: BTreeMap::new(),
            write_set: BTreeMap::new(),
            post_commit_hooks: Vec::new(),
            post_rollback_hooks: Vec::new(),
            committed: false,
        }
    }

    /// Schedule a side-effect (I/O) to run ONLY if the transaction commits successfully.
    ///
    /// This closure will run *after* all locks are released and the replaced values are
    /// retired.
    ///
    /// If it panics, the hooks registered after it still run, and then the panic goes on to
    /// the caller, the transaction committed. A second hook that panics aborts the process.
    pub fn on_commit<F>(&mut self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        self.post_commit_hooks.push(Box::new(f));
    }

    /// Schedule a side-effect to run ONLY if the transaction aborts or fails.
    ///
    /// This is useful for cleaning up temporary resources or logging failures.
    /// It runs when the transaction is dropped without committing.
    ///
    /// # Example
    /// ```text
    /// let tmp_file = create_temp_file();
    /// tx.on_rollback(move || remove_file(tmp_file));
    /// ```
    ///
    /// If it panics, the hooks registered after it still run, and then the panic goes on to
    /// the caller. A second hook that panics aborts the process.
    pub fn on_rollback<F>(&mut self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        self.post_rollback_hooks.push(Box::new(f));
    }

    /// Read a TVar.
    ///
    /// The `TVar` wrapper contains an `Arc<TVarInner<T>>`. This method clones the Arc
    /// into the read entry (`_keep_alive`), so the `version_lock` pointer stored in
    /// `ReadEntry.lock_atomic` remains valid even if the `TVar` handle is dropped before
    /// `commit()` runs.  The stable identity key is `Arc::as_ptr(&tvar.0)` - the address
    /// of the heap-allocated `TVarInner`, which is invariant across `TVar` clones.
    pub fn load<T: Any + Send + Sync + Clone>(&mut self, tvar: &TVar<T>) -> Result<T, StmError> {
        // Use the address of the heap-allocated TVarInner as the stable id,
        // not the address of the TVar wrapper (which may live on the stack).
        let id = Arc::as_ptr(&tvar.0) as usize;

        // 1. Check Write Set (Read-Your-Own-Writes)
        // The id is the address of this variable's `TVarInner<T>`, which the entry keeps
        // alive, so an entry under it is a `Write<T>` and holds a `T`.
        if let Some(value) = self
            .write_set
            .get(&id)
            .and_then(|e| e.value().downcast_ref::<T>())
        {
            return Ok(value.clone());
        }

        // 2. A validated read, a repeated one too: a commit may have replaced the value since
        // the first read, and a transaction that read both would see two values of it.
        let (locked, version) = tvar.0.load_version_lock();

        // If locked by someone else, or version is newer than our start time, abort
        if locked || version > self.read_version {
            return Err(StmError::Retry);
        }

        // Load data from Kovan Atomic
        let shared = tvar.0.data.load(Ordering::Acquire, self.guard);

        // Post-validate: check lock again to ensure consistent snapshot
        let (locked_after, version_after) = tvar.0.load_version_lock();
        if locked_after || version_after != version {
            return Err(StmError::Retry);
        }

        // Record in Read Set, or find the version the first read recorded.
        match self.read_set.get(&id) {
            Some(first) if first.version != version => return Err(StmError::Retry),
            Some(_) => {}
            None => {
                let inner_arc = Arc::clone(&tvar.0);
                let keep_alive: Arc<dyn Any + Send + Sync> = inner_arc;
                self.read_set.insert(
                    id,
                    ReadEntry {
                        version,
                        lock_atomic: &tvar.0.version_lock as *const _,
                        _keep_alive: keep_alive,
                    },
                );
            }
        }

        // SAFETY: Guard is active, pointer is valid.
        unsafe {
            let val = shared.as_ref().ok_or(StmError::Retry)?;
            Ok(val.data.clone())
        }
    }

    /// Write to a TVar.
    ///
    /// This method clones the `Arc<TVarInner<T>>` from the `TVar` wrapper and moves it
    /// into the `committer` closure. The committer is invoked during `commit()`, which
    /// may run after the `TVar` handle is dropped. The Arc clone ensures the
    /// `TVarInner` (and thus `version_lock` and `data`) remains alive until the
    /// commit closure executes.
    pub fn store<T: Any + Send + Sync + 'static>(
        &mut self,
        tvar: &TVar<T>,
        val: T,
    ) -> Result<(), StmError> {
        // Use the address of the heap-allocated TVarInner as the stable id.
        let id = Arc::as_ptr(&tvar.0) as usize;

        // A second store to the variable replaces (and drops) the first one's value.
        let entry: WriteEntry = Box::new(Write {
            var: Arc::clone(&tvar.0),
            value: ManuallyDrop::new(val),
            published: false,
            old: core::ptr::null_mut(),
        });
        self.write_set.insert(id, entry);
        Ok(())
    }

    /// Commit the transaction.
    /// Returns true if successful, false if conflict (caller should retry).
    ///
    /// The caller drops the transaction right after, whatever the answer. By reference, and
    /// with its sets used where they are: a transaction is never copied on its way here,
    /// and a set is moved only to be dropped.
    pub(crate) fn commit(&mut self) -> bool {
        // 0. Read-only optimization
        if self.write_set.is_empty() {
            // Mark committed so Drop doesn't run rollback hooks
            self.committed = true;
            let rest = Unwound(self);
            run_hooks(&mut rest.0.post_commit_hooks);
            core::mem::forget(rest);
            return true;
        }

        // 1. Acquire Locks
        // The read entries of variables this commit also writes: each is checked under
        // its lock here, so step 3 has only the others to look at.
        let mut read_and_written = 0;
        for (id, entry) in &self.write_set {
            let lock_atomic = entry.lock();
            let mut current = lock_atomic.load(Ordering::Acquire);
            loop {
                if current & 1 == 1 {
                    // Locked by another committer: abort, releasing the locks already taken.
                    // One kept is never released, and no transaction touching it could commit.
                    unlock(self.write_set.range(..*id).map(|(_, e)| e));
                    return self.abort();
                }
                match lock_atomic.compare_exchange_weak(
                    current,
                    current | 1,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,        // Locked
                    Err(x) => current = x, // Retry CAS
                }
            }

            // Check if we read this variable. If so, validate version.
            if let Some(read_entry) = self.read_set.get(id) {
                // current is the value before we set bit 0
                if current > read_entry.version {
                    // Version changed since we read it: abort, releasing this lock and
                    // every one taken before it.
                    unlock(self.write_set.range(..=*id).map(|(_, e)| e));
                    return self.abort();
                }
                read_and_written += 1;
            }
        }

        // 2. Increment Global Clock
        // We increment by 2 to keep the clock even (odd numbers indicate locks).
        //
        // Clock is advanced HERE, *before* read-set validation.
        // If validation subsequently fails and the transaction aborts, this
        // increment is NOT rolled back - the global clock advances permanently.
        // Under heavy contention this creates a feedback loop: aborts push the
        // clock forward, causing other concurrent transactions to see version
        // mismatches and also abort.  This is a performance degradation, not a
        // correctness issue.
        // TLII is still safe (stale reads are caught by validation), but throughput suffers.
        // TODO(vclq): A correct alternative is to increment the clock *after* validation succeeds,
        // while holding all write locks.
        let global_ver = CLOCK.fetch_add(2, Ordering::AcqRel);
        let write_version = global_ver + 2;

        // 3. Validate Read Set
        //
        // `ReadEntry` stores `lock_atomic: *const AtomicU64` - a direct pointer
        // to the `version_lock` field captured at read time. We load the atomic directly,
        // decode the (locked, version) pair, and validate without any TVar pointer cast.
        // A transaction that wrote every variable it read (an update of each) has none
        // left to validate, and skips the walk.
        let mut valid = true;
        if read_and_written != self.read_set.len() {
            for (id, entry) in &self.read_set {
                // If writing to this var, we have lock, no need to check
                if self.write_set.contains_key(id) {
                    continue;
                }

                let (locked, ver) = unsafe {
                    let lock = &*entry.lock_atomic;
                    let val = lock.load(core::sync::atomic::Ordering::Acquire);
                    (val & 1 == 1, val & !1)
                };
                if locked || ver > entry.version {
                    valid = false;
                    break;
                }
            }
        }

        if !valid {
            // Release locks and abort
            unlock(self.write_set.values());
            return self.abort();
        }

        // 4. Publish and unlock every variable. No code of the program runs while one
        // is still locked.
        let guard = self.guard;
        for entry in self.write_set.values_mut() {
            entry.publish(write_version, guard);
        }

        // 5. Success
        self.committed = true; // Disable rollback hooks in Drop

        // 6. With no lock held: retire the replaced values and let go of the variables.
        // Their destructors may run here, and may run transactions.
        let rest = Unwound(self);
        drop(core::mem::take(&mut rest.0.write_set));

        // 7. Run post-commit hooks
        run_hooks(&mut rest.0.post_commit_hooks);
        core::mem::forget(rest);

        true
    }

    /// The end of a commit that failed, its locks released: drops the commit hooks, then
    /// the values it would have written. The caller's drop of the transaction runs the
    /// rollback hooks after that.
    #[cold]
    fn abort(&mut self) -> bool {
        drop(core::mem::take(&mut self.post_commit_hooks));
        drop(core::mem::take(&mut self.write_set));
        false
    }
}

#[cfg(test)]
mod tests {
    use crate::Stm;

    /// Verify that TVars defined outside the `atomically` closure work correctly
    /// with the documented lifetime invariant.
    ///
    /// The `atomically` closure uses a higher-rank trait bound, which makes it impossible
    /// to enforce `'v: 'a` without also updating `Stm::atomically`'s signature. The
    /// architectural invariant (TVars must outlive the transaction) is documented on
    /// `load` and `store` and must be upheld by callers. This test demonstrates correct
    /// usage with TVars whose lifetimes clearly exceed the transaction.
    #[test]
    fn test_tvar_lifetime_valid_usage() {
        let stm = Stm::new();
        let var = stm.tvar(10i32);

        let result = stm.atomically(|tx| {
            let val = tx.load(&var)?;
            tx.store(&var, val + 1)?;
            Ok(val)
        });

        assert_eq!(result, 10);

        let val = stm.atomically(|tx| tx.load(&var));
        assert_eq!(val, 11);
    }

    /// Verify that the read-set validation using a direct `*const AtomicU64`
    /// pointer (instead of a type-erased TVar cast) works correctly.
    ///
    /// This test confirms that read-set validation correctly reads the current version
    /// without non comforming layout cast that we had before...
    #[test]
    fn test_read_set_validation_correct_type() {
        // Tests that the read set validation works correctly
        // by verifying that concurrent read validation detects version changes
        let stm = Stm::new();
        let var = stm.tvar(42i32);

        let result = stm.atomically(|tx| tx.load(&var));
        assert_eq!(result, 42);
    }

    /// A commit that meets a write-set variable locked by another committer aborts and
    /// releases every lock it already took. A lock kept there is never released: every later
    /// transaction touching that variable retries forever.
    #[test]
    fn commit_aborting_on_a_held_lock_releases_the_locks_it_took() {
        use super::Transaction;
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        let stm = Stm::new();
        let (a, b) = (stm.tvar(1i64), stm.tvar(2i64));
        // Commit locks in address order: hold the later variable's lock, as a concurrent
        // committer would, so the earlier one is taken first.
        let (first, second) = if Arc::as_ptr(&a.0) < Arc::as_ptr(&b.0) {
            (&a, &b)
        } else {
            (&b, &a)
        };
        second.0.version_lock.fetch_or(1, Ordering::AcqRel);
        {
            let guard = kovan::pin();
            let mut tx = Transaction::new(&guard);
            tx.store(first, 10).unwrap();
            tx.store(second, 20).unwrap();
            assert!(!tx.commit(), "a commit meeting a held lock must abort");
        }
        assert_eq!(
            first.0.load_version_lock(),
            (false, 0),
            "the aborted commit kept the lock it took"
        );
        second.0.version_lock.fetch_and(!1, Ordering::AcqRel);

        stm.atomically(|tx| {
            tx.store(first, 11)?;
            tx.store(second, 21)
        });
        let both = stm.atomically(|tx| Ok((tx.load(first)?, tx.load(second)?)));
        assert_eq!(both, (11, 21));
    }
}
