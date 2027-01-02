//! Runs that take the path of a finding (`autospec/kovan-stm/confirmed-bugs.md`), on the code
//! as it is. A transaction that cannot commit is recorded for a few attempts; the thread's
//! recording ends there, and with it the trace: it is the beginning of a run without an end.

use super::*;

/// Runs a transaction that cannot commit: five attempts are recorded.
fn stuck<T>(stm: &Stm, body: impl FnMut(&mut Transaction) -> Result<T, StmError>) {
    let ended = run_on(stm, 5, trace::stop, body);
    check(ended.is_err(), "the transaction committed");
}

/// STM-1: the destructor's transaction stores to the variable that the commit it runs in has
/// locked. `t2` stores to it too, as long as the destructor runs.
pub fn blocked() {
    static TRIED: AtomicBool = AtomicBool::new(false);
    let holder: &'static TVar<OnDrop> = Box::leak(Box::new(TVar::new(OnDrop(None))));
    let _ = drop_in_a_commit(
        holder,
        || {
            inside("Destructor");
            stuck(&STM, |tx| tx.store(holder, OnDrop(None)));
            wait(&TRIED);
        },
        || {
            stuck(&STM, |tx| tx.store(holder, OnDrop(None)));
            TRIED.store(true, Ordering::Release);
        },
    );
}

/// STM-2, in a build of kovan without `std`: the destructor panics, and the panic leaves the
/// commit it runs in. `t3` then stores to the variable.
pub fn panics() {
    let holder: &'static TVar<OnDrop> = Box::leak(Box::new(TVar::new(OnDrop(None))));
    let stored = drop_in_a_commit(
        holder,
        || {
            trace::op("Panic", format_args!(""));
            panic!("the destructor panics")
        },
        || (),
    );
    check(stored.is_err(), "the panic did not leave the commit");
    thread::scope(|s| {
        s.spawn(|| {
            trace::thread("t3");
            stuck(&STM, |tx| tx.store(holder, OnDrop(None)));
        });
    });
}

/// STM-3: a transaction of one engine adds to a variable, then one of another engine does,
/// with nobody else running.
pub fn engines() {
    let (other, x) = (Stm::new(), TVar::new(0i64));
    let on = |name: &str, body: &(dyn Fn() + Sync)| {
        thread::scope(|s| {
            s.spawn(|| {
                trace::thread(name);
                body();
            });
        });
    };
    let add = |tx: &mut Transaction| {
        let n = tx.load(&x)?;
        tx.store(&x, n + 1)
    };
    on("t1", &|| {
        check(run(add).is_ok(), "the first addition failed")
    });
    on("t2", &|| stuck(&other, add));
}

/// STM-4: a closure reads a variable, starts a transaction that adds to it, and stores it. One
/// thread.
pub fn undone() {
    let x = TVar::new(0i64);
    let add = |tx: &mut Transaction| {
        let n = tx.load(&x)?;
        tx.store(&x, n + 1)
    };
    thread::scope(|s| {
        s.spawn(|| {
            trace::thread("t1");
            stuck(&STM, |tx| {
                let n = tx.load(&x)?;
                inside("Nest");
                run(add)?;
                tx.store(&x, n + 1)
            });
        });
    });
}
