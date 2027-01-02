//! Transactions over `TVar`s against a plain array.
//!
//! What is checked, and where kovan-stm says so:
//!
//! - A transaction reads what the transactions before it committed and what it stored
//!   itself; what it stores is published when it commits and only then
//!   (`Stm::try_atomically`: an error "rolls the transaction back ... nothing it stored is
//!   published", `StmError::Retry` "runs the closure again").
//! - `on_commit` hooks run "ONLY if the transaction commits successfully", `on_rollback`
//!   hooks "ONLY if the transaction aborts or fails", each once per attempt.
//! - Every value stored in a variable is dropped exactly once.
//! - On several threads, transfers between accounts move exactly what they say, and a
//!   transaction that reads every account sees their whole total: it never reads between
//!   the two stores of a transfer.

use ephyra::prelude::*;
use kovan_pbt_ephyra::{Ledger, Tracked, serial, together};
use kovan_stm::{Stm, StmError, TVar};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const VARS: usize = 4;

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Var(#[ephyra(gen = gens::int(0usize..=VARS - 1))] usize);

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Amount(#[ephyra(gen = gens::int(0u64..=9))] u64);

#[derive(Debug, Clone, Arbitrary)]
enum Access {
    Load(Var),
    Store(Var, Amount),
    /// Loads, adds and stores.
    Add(Var, Amount),
    /// Stores in the second what it loads from the first.
    Copy(Var, Var),
}

#[derive(Debug, Clone, Copy, Arbitrary)]
enum Ending {
    Commit,
    /// The closure answers a user error.
    Fail,
    /// The closure asks for a retry at its first attempt and commits at its second.
    RetryOnce,
}

#[derive(Debug, Clone, Arbitrary)]
struct Block {
    #[ephyra(gen = gens::vec(any::<Access>()).len(0..=8))]
    accesses: Vec<Access>,
    ending: Ending,
}

/// Reads every variable in one transaction.
fn read_all(stm: &Stm, vars: &[TVar<Tracked>]) -> [u64; VARS] {
    stm.atomically(|tx| {
        let mut now = [0; VARS];
        for (var, value) in vars.iter().zip(&mut now) {
            *value = tx.load(var)?.tag();
        }
        Ok(now)
    })
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 10_000)]
fn transactions_one_after_another_follow_a_plain_array(
    #[ephyra(gen = gens::vec(any::<Block>()).len(0..=24))] blocks: Vec<Block>,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let stm = Stm::new();
    let mut model: [u64; VARS] = std::array::from_fn(|var| var as u64);
    let vars: Vec<TVar<Tracked>> = model
        .iter()
        .map(|tag| stm.tvar(ledger.make(*tag)))
        .collect();

    for (at, block) in blocks.iter().enumerate() {
        let commits = Arc::new(AtomicUsize::new(0));
        let rollbacks = Arc::new(AtomicUsize::new(0));
        let mut attempts = 0;
        let outcome = stm.try_atomically(|tx| {
            attempts += 1;
            let (commits, rollbacks) = (Arc::clone(&commits), Arc::clone(&rollbacks));
            tx.on_commit(move || {
                commits.fetch_add(1, Ordering::SeqCst);
            });
            tx.on_rollback(move || {
                rollbacks.fetch_add(1, Ordering::SeqCst);
            });
            // What the transaction has to read: the committed values under its own stores.
            let mut view = model;
            for access in &block.accesses {
                match *access {
                    Access::Load(Var(var)) => {
                        let got = tx.load(&vars[var])?.tag();
                        assert_eq!(got, view[var], "block {at}: {access:?}");
                    }
                    Access::Store(Var(var), Amount(amount)) => {
                        tx.store(&vars[var], ledger.make(amount))?;
                        view[var] = amount;
                    }
                    Access::Add(Var(var), Amount(amount)) => {
                        let got = tx.load(&vars[var])?.tag();
                        assert_eq!(got, view[var], "block {at}: {access:?}");
                        view[var] += amount;
                        tx.store(&vars[var], ledger.make(view[var]))?;
                    }
                    Access::Copy(Var(from), Var(to)) => {
                        let got = tx.load(&vars[from])?;
                        assert_eq!(got.tag(), view[from], "block {at}: {access:?}");
                        view[to] = view[from];
                        tx.store(&vars[to], got)?;
                    }
                }
            }
            match block.ending {
                Ending::Fail => Err(StmError::User(format!("block {at}"))),
                Ending::RetryOnce if attempts == 1 => Err(StmError::Retry),
                Ending::Commit | Ending::RetryOnce => Ok(view),
            }
        });

        let commits = commits.load(Ordering::SeqCst);
        let rollbacks = rollbacks.load(Ordering::SeqCst);
        match (block.ending, outcome) {
            (Ending::Commit, Ok(view)) => {
                model = view;
                assert_eq!(
                    (attempts, commits, rollbacks),
                    (1, 1, 0),
                    "block {at}: a commit"
                );
            }
            (Ending::RetryOnce, Ok(view)) => {
                model = view;
                assert_eq!(
                    (attempts, commits, rollbacks),
                    (2, 1, 1),
                    "block {at}: a retry"
                );
            }
            (Ending::Fail, Err(StmError::User(message))) => {
                assert_eq!(
                    message,
                    format!("block {at}"),
                    "block {at}: the error answered"
                );
                assert_eq!(
                    (attempts, commits, rollbacks),
                    (1, 0, 1),
                    "block {at}: a failure"
                );
            }
            (ending, outcome) => panic!("block {at}: {ending:?} ended as {outcome:?}"),
        }
        assert_eq!(
            read_all(&stm, &vars),
            model,
            "block {at}: the variables after it"
        );
    }

    drop(vars);
    ledger.settle(0, "after the variables dropped");
}

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Transfer {
    from: Var,
    to: Var,
    amount: Amount,
}

/// What an account starts with: more than every transfer of a case can take from it.
const START: u64 = 10_000;

/// One thread's work.
enum Work {
    Transfers(Vec<Transfer>),
    Audits(usize),
}

#[ephyra::test(config = kovan_pbt_ephyra::config(), tests = 1000)]
fn transfers_on_several_threads_move_what_they_say_and_no_audit_sees_them_halfway(
    #[ephyra(gen = gens::vec(gens::vec(any::<Transfer>()).len(0..=40)).len(1..=4))] threads: Vec<
        Vec<Transfer>,
    >,
    #[ephyra(gen = gens::int(0usize..=60))] audits: usize,
) {
    let _serial = serial();
    let ledger = Ledger::new();
    let stm = Stm::new();
    let vars: Vec<TVar<Tracked>> = (0..VARS).map(|_| stm.tvar(ledger.make(START))).collect();
    let mut expected = [START; VARS];
    for transfer in threads.iter().flatten() {
        expected[transfer.from.0] -= transfer.amount.0;
        expected[transfer.to.0] += transfer.amount.0;
    }
    let work: Vec<Work> = threads
        .into_iter()
        .map(Work::Transfers)
        .chain([Work::Audits(audits)])
        .collect();

    together(work, |thread, work| match work {
        Work::Transfers(transfers) => {
            for Transfer { from, to, amount } in transfers {
                stm.atomically(|tx| {
                    let source = tx.load(&vars[from.0])?.tag();
                    tx.store(&vars[from.0], ledger.make(source - amount.0))?;
                    let target = tx.load(&vars[to.0])?.tag();
                    tx.store(&vars[to.0], ledger.make(target + amount.0))?;
                    Ok(())
                });
            }
        }
        Work::Audits(audits) => {
            for audit in 0..audits {
                let total: u64 = read_all(&stm, &vars).iter().sum();
                assert_eq!(
                    total,
                    START * VARS as u64,
                    "thread {thread} audit {audit}: a transfer was seen halfway"
                );
            }
        }
    });

    assert_eq!(
        read_all(&stm, &vars),
        expected,
        "the accounts after every transfer"
    );
    drop(vars);
    ledger.settle(0, "after the variables dropped");
}
