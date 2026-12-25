//! Every thread ID in use (65,536 of them): a transactional variable is made
//! and dropped on a thread that has none. The case runs in a process of its
//! own, since the IDs it hands out for good stay handed out.

#![cfg(not(miri))] // 65,536 threads, and a process of its own

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[path = "../../kovan/tests/support/no_id.rs"]
mod no_id;

use kovan_stm::Stm;
use no_id::thread_exit::{self, Val};
use no_id::{
    Holder, assert_no_id_left, hand_out_every_id, in_a_process_of_its_own, is_child, with_no_id,
};

#[test]
#[ignore = "run by the test below it, in a process of its own"]
fn case_a_variable_with_no_id_left() {
    if !is_child() {
        return;
    }
    let holders = hand_out_every_id(1);
    assert_no_id_left();
    let base = thread_exit::live();

    with_no_id(|| {
        let stm = Stm::new();
        drop(stm.tvar(Val::new()));
    })
    .expect("a variable made and dropped on a thread with no ID panicked");

    // The drop retired the value, and the thread's exit, which has no ID
    // either, placed it: nothing holds a value born after every section.
    assert_eq!(
        thread_exit::live(),
        base,
        "the variable's value was not freed"
    );
    assert_eq!(thread_exit::take_double_drops(), 0);
    holders.into_iter().for_each(Holder::end);
}

/// No thread ID left: the drop of a variable reads its value through its
/// exclusive access and retires it, and neither needs an ID. The drop pinned,
/// and so panicked there.
#[test]
fn a_variable_is_dropped_without_a_thread_id() {
    in_a_process_of_its_own("case_a_variable_with_no_id_left");
}
