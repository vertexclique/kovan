//! Transfers between `TVar`s on several threads.
//!
//! What is checked, and where kovan-stm says so:
//!
//! - On several threads, transfers between accounts move exactly what they say, and a
//!   transaction that reads every account sees their whole total: it never reads between
//!   the two stores of a transfer.

use ephyra::prelude::*;
use kovan_pbt_ephyra::{Ledger, Tracked, serial, together};
use kovan_stm::{Stm, TVar};

const VARS: usize = 4;

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Var(#[ephyra(gen = gens::int(0usize..=VARS - 1))] usize);

#[derive(Debug, Clone, Copy, Arbitrary)]
struct Amount(#[ephyra(gen = gens::int(0u64..=9))] u64);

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
