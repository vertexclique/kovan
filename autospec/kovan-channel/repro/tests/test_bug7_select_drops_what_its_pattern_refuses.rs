//! CH-7: an arm of `select!` takes a pattern that can fail to match, and a message that does
//! not match it is received and dropped without a word.

use kovan_channel::{select, unbounded};

#[test]
fn a_message_an_arm_does_not_match_is_not_lost() {
    let (tx, rx) = unbounded::<Result<u32, &str>>();
    tx.send(Err("a failure the caller should see"));
    tx.send(Ok(7));
    let mut seen = Vec::new();
    select! {
        Ok(v) = rx => seen.push(Ok(v)),
    }
    while let Some(message) = rx.try_recv() {
        seen.push(message);
    }
    seen.sort_unstable();
    assert_eq!(
        seen.len(),
        2,
        "two messages were sent and {seen:?} came out: the other is gone"
    );
}

/// Control: with a pattern that always matches, every message comes out.
#[test]
fn control_an_arm_that_matches_everything_loses_nothing() {
    let (tx, rx) = unbounded::<Result<u32, &str>>();
    tx.send(Err("a failure"));
    tx.send(Ok(7));
    let mut seen = Vec::new();
    for _ in 0..2 {
        select! {
            message = rx => seen.push(message),
        }
    }
    assert_eq!(seen, [Err("a failure"), Ok(7)]);
}
