//! CH-6: a `break` or `continue` in the body of a `select!` arm acts on a loop inside the
//! macro, not on the caller's.

use kovan_channel::{select, unbounded};

#[test]
#[allow(clippy::never_loop)]
fn a_break_in_an_arm_leaves_the_callers_loop() {
    let (tx, rx) = unbounded::<u32>();
    (0..5).for_each(|v| tx.send(v));
    let mut seen = Vec::new();
    for _round in 0..5 {
        select! {
            v = rx => {
                if v == 2 {
                    break;
                }
                seen.push(v);
            },
        }
    }
    assert_eq!(
        seen,
        [0, 1],
        "the arm's `break` at 2 did not leave the caller's loop"
    );
}

#[test]
fn a_continue_in_an_arm_goes_on_with_the_callers_loop() {
    let (tx, rx) = unbounded::<u32>();
    (0..5).for_each(|v| tx.send(v));
    let mut rounds = Vec::new();
    for round in 0..3 {
        select! {
            v = rx => {
                if v == 1 {
                    continue;
                }
                rounds.push((round, v));
            },
        }
    }
    assert_eq!(
        rounds,
        [(0, 0), (2, 2)],
        "the arm's `continue` ran the select! again within the same round"
    );
}

/// Control: a labelled `break` names the caller's loop and leaves it.
#[test]
fn control_a_labelled_break_leaves_the_callers_loop() {
    let (tx, rx) = unbounded::<u32>();
    (0..5).for_each(|v| tx.send(v));
    let mut seen = Vec::new();
    'rounds: for _round in 0..5 {
        select! {
            v = rx => {
                if v == 2 {
                    break 'rounds;
                }
                seen.push(v);
            },
        }
    }
    assert_eq!(seen, [0, 1]);
}
