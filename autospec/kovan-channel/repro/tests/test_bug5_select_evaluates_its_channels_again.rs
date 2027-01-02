//! CH-5: `select!` evaluates the channel expression of an arm again at every use, so an arm
//! that makes its channel in place (`_ = after(limit) => ...`, a timeout) starts a new clock
//! each time and never fires.

mod common;

use common::within;
use kovan_channel::{after, select, unbounded};
use std::cell::Cell;
use std::time::Duration;

const LIMIT: Duration = Duration::from_millis(20);
const PATIENCE: Duration = Duration::from_secs(5);

#[test]
fn a_timeout_arm_made_in_place_fires() {
    let fired = within(PATIENCE, || {
        let (_tx, rx) = unbounded::<u32>();
        select! {
            _v = rx => false,
            _at = after(LIMIT) => true,
        }
    });
    assert_eq!(
        fired,
        Some(true),
        "select! with a timeout arm of {LIMIT:?} had not returned after {PATIENCE:?}"
    );
}

#[test]
fn an_arm_evaluates_its_channel_once() {
    let (tx, rx) = unbounded::<u32>();
    tx.send(1);
    drop(tx);
    let evaluations = Cell::new(0);
    let channel = || {
        evaluations.set(evaluations.get() + 1);
        &rx
    };
    let got = select! {
        v = channel() => Some(v);
        disconnected => None,
    };
    assert_eq!((got, evaluations.get()), (Some(1), 1));
    let got = select! {
        v = channel() => Some(v);
        disconnected => None,
    };
    assert_eq!(got, None);
    assert_eq!(evaluations.get(), 2, "evaluations of the arm's expression");
}

/// Control: the same timeout, its channel made before the `select!`.
#[test]
fn control_a_timeout_made_before_the_select_fires() {
    let fired = within(PATIENCE, || {
        let (_tx, rx) = unbounded::<u32>();
        let timeout = after(LIMIT);
        select! {
            _v = rx => false,
            _at = timeout => true,
        }
    });
    assert_eq!(fired, Some(true));
}
