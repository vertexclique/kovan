//! Three transactions: U writes `a`; T, Serializable, read `a` before that and writes `b`; R,
//! Serializable, reads both.

use kovan_mvcc::{IsolationLevel, KovanMVCC};
use kovan_mvcc_autospec_repro::*;
use std::sync::Arc;
use std::time::Duration;

/// What the three answered.
#[derive(Debug)]
pub struct Serial {
    /// T's commit timestamp, `None` when it was refused.
    pub t: Option<u64>,
    pub t_saw_u: bool,
    pub r_saw_u: bool,
    pub r_saw_t: bool,
}

impl Serial {
    /// Whether one order of the three explains the answers. T read `a` without U's value, so T
    /// comes before U; R read U's value and not T's, so U comes before R and R before T.
    pub fn has_a_serial_order(&self) -> bool {
        !(self.t.is_some() && !self.t_saw_u && self.r_saw_u && !self.r_saw_t)
    }
}

/// Runs the three, U at `level`: U has its commit timestamp, then R begins, then T commits, then
/// the oracle's answer reaches U. When T cannot commit before that, U goes on after a while.
pub fn one_of_each(level: IsolationLevel) -> Serial {
    let db = &KovanMVCC::with_oracle(Arc::new(Remote::default()));
    let turns = &*Box::leak(Box::new(Turns::default()));
    std::thread::scope(|s| {
        let t = s.spawn(move || {
            let mut txn = db.begin_with_isolation(SERIALIZABLE);
            let saw = txn.read("a").expect("no lock yet").is_some();
            txn.write("b", b"new".to_vec()).expect("buffered");
            turns.pass();
            turns.wait(3);
            let commit = txn.commit().ok();
            turns.pass();
            (saw, commit)
        });
        let u = s.spawn(move || {
            turns.wait(1);
            let mut txn = db.begin_with_isolation(level);
            txn.write("a", b"new".to_vec()).expect("buffered");
            next_timestamp(|| {
                turns.pass();
                turns.passed_within(4, Duration::from_millis(300));
            });
            txn.commit().expect("no rival writes a")
        });
        let r = s.spawn(move || {
            turns.wait(2);
            let txn = db.begin_with_isolation(SERIALIZABLE);
            turns.pass();
            turns.wait(4);
            // The locks of the two are gone once both have ended; until then a read waits or
            // gives up, and is asked again.
            let read = |key: &str| {
                loop {
                    if let Ok(value) = txn.read(key) {
                        return value.is_some();
                    }
                }
            };
            (read("a"), read("b"))
        });
        let wait = "a transaction's thread panicked";
        let (t_saw_u, t) = t.join().expect(wait);
        let u = u.join().expect(wait);
        let (r_saw_u, r_saw_t) = r.join().expect(wait);
        assert!(
            t.is_none_or(|t| u < t),
            "U took its timestamp after T: {u}, {t:?}"
        );
        Serial {
            t,
            t_saw_u,
            r_saw_u,
            r_saw_t,
        }
    })
}
