//! The check of what transactions report against the three rules a history must keep:
//! snapshot reads, first committer wins, and for Serializable transactions an order in
//! which each could have run alone.
//!
//! Every value names its writer (the writer's `start_ts`), so a read says whose commit it
//! answered. Reads of a key the transaction wrote before are left out: they answer its own
//! buffer.

use kovan_mvcc::IsolationLevel;

/// What one transaction did.
#[derive(Debug, Clone)]
pub struct Did {
    pub level: IsolationLevel,
    pub start_ts: u64,
    /// `None` for a transaction that did not commit.
    pub commit_ts: Option<u64>,
    /// Each read's key and the `start_ts` of the writer of what it answered, `None` for a
    /// key that held nothing.
    pub reads: Vec<(Vec<u8>, Option<u64>)>,
    /// The keys it wrote.
    pub writes: Vec<Vec<u8>>,
}

/// The committed writer of `key` with the greatest `commit_ts` at or below `ts`.
fn latest<'a>(history: &'a [Did], key: &[u8], ts: u64) -> Option<&'a Did> {
    history
        .iter()
        .filter(|did| did.writes.iter().any(|written| written == key))
        .filter(|did| did.commit_ts.is_some_and(|commit_ts| commit_ts <= ts))
        .max_by_key(|did| did.commit_ts)
}

/// `Err` with the first rule the history breaks.
pub fn serial(history: &[Did]) -> Result<(), String> {
    let committed = || history.iter().filter(|did| did.commit_ts.is_some());
    for (at, did) in history.iter().enumerate() {
        // Timestamps: a start is nobody else's, and a writer commits above its start and at
        // nobody else's commit.
        for other in &history[at + 1..] {
            if did.start_ts == other.start_ts {
                return Err(format!("two transactions began at {}", did.start_ts));
            }
            if !did.writes.is_empty()
                && !other.writes.is_empty()
                && did.commit_ts.is_some()
                && did.commit_ts == other.commit_ts
            {
                return Err(format!("two transactions committed at {:?}", did.commit_ts));
            }
        }
        if let Some(commit_ts) = did.commit_ts
            && !did.writes.is_empty()
            && commit_ts <= did.start_ts
        {
            return Err(format!(
                "the transaction of {} committed at {commit_ts}",
                did.start_ts
            ));
        }
        for (key, answered) in &did.reads {
            let writer = match answered {
                None => None,
                Some(start_ts) => Some(
                    committed()
                        .find(|writer| writer.start_ts == *start_ts)
                        .ok_or_else(|| {
                            format!(
                                "the transaction of {} read key {key:?} as written by the one \
                                 of {start_ts}, which did not commit",
                                did.start_ts
                            )
                        })?,
                ),
            };
            let at_start = latest(history, key, did.start_ts);
            let stale = match did.level {
                // A fresh snapshot for each read: never older than the one at its start.
                IsolationLevel::ReadCommitted => {
                    writer.and_then(|writer| writer.commit_ts)
                        < at_start.and_then(|writer| writer.commit_ts)
                }
                // One snapshot: the last commit at or below its start, exactly.
                IsolationLevel::RepeatableRead | IsolationLevel::Serializable => {
                    writer.map(|writer| writer.start_ts) != at_start.map(|writer| writer.start_ts)
                }
            };
            if stale {
                return Err(format!(
                    "the transaction of {} ({:?}) read key {key:?} as written by {answered:?}; \
                     the last commit at or below its start is {:?}",
                    did.start_ts,
                    did.level,
                    at_start.map(|writer| (writer.start_ts, writer.commit_ts))
                ));
            }
        }
    }
    for did in committed() {
        let commit_ts = did.commit_ts.unwrap_or_default();
        for other in committed().filter(|other| other.start_ts != did.start_ts) {
            let other_ts = other.commit_ts.unwrap_or_default();
            // First committer wins: two writers of a key do not overlap.
            if did.start_ts < other.start_ts
                && other.start_ts < commit_ts
                && let Some(key) = did.writes.iter().find(|key| other.writes.contains(key))
            {
                return Err(format!(
                    "key {key:?} was committed by the transaction of {} at {commit_ts} and by \
                     the one of {} that began meanwhile",
                    did.start_ts, other.start_ts
                ));
            }
            // A Serializable transaction ran alone at its commit: nobody committed a key it
            // read, and did not write, between its two timestamps.
            if did.level == IsolationLevel::Serializable
                && did.start_ts < other_ts
                && other_ts < commit_ts
                && let Some((key, _)) = did
                    .reads
                    .iter()
                    .find(|(key, _)| other.writes.contains(key) && !did.writes.contains(key))
            {
                return Err(format!(
                    "the Serializable transaction of {} committed at {commit_ts} although key \
                     {key:?}, which it read, was committed at {other_ts} by the one of {}",
                    did.start_ts, other.start_ts
                ));
            }
        }
    }
    Ok(())
}
