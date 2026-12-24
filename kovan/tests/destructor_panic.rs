//! A destructor that panics while kovan frees its value. With `std` the
//! panic stops there: the other values of the batch are freed and the thread
//! goes on. Without `std` a panic cannot be caught, and the program ends at
//! once rather than go on with the thread's state half-changed.

#![cfg(not(target_arch = "wasm32"))] // threads, and a process of its own

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/local.rs"]
mod local;

use kovan::{RetiredNode, flush, pin, retire};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A value kovan reclaims: its drop is counted, and panics when told to.
#[repr(C)]
struct Node {
    retired: RetiredNode,
    drops: Arc<AtomicUsize>,
    panics: bool,
}

impl Drop for Node {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        if self.panics {
            panic!("a destructor panics");
        }
    }
}

fn retire_new(drops: &Arc<AtomicUsize>, panics: bool) {
    let node = Box::into_raw(Box::new(Node {
        retired: RetiredNode::new(),
        drops: drops.clone(),
        panics,
    }));
    // SAFETY: never shared, a `RetiredNode` first, retired once.
    unsafe { retire(node) };
}

/// One batch with a value whose destructor panics between two that do not.
fn retire_three(drops: &Arc<AtomicUsize>) {
    drop(pin());
    retire_new(drops, false);
    retire_new(drops, true);
    retire_new(drops, false);
}

#[cfg(any(feature = "std", not(feature = "no-std")))]
#[test]
fn a_destructor_that_panics_stops_nothing() {
    let drops = Arc::new(AtomicUsize::new(0));
    let seen = drops.clone();
    std::thread::spawn(move || {
        retire_three(&seen);
        flush();
        assert_eq!(
            seen.load(Ordering::SeqCst),
            3,
            "a value of the batch was left"
        );

        // The thread goes on: its next value is freed as any other.
        retire_new(&seen, false);
        flush();
        assert_eq!(seen.load(Ordering::SeqCst), 4);
    })
    .join()
    .expect("the panic left the flush");
    assert_eq!(drops.load(Ordering::SeqCst), 4);
}

/// Set in the process that runs the flush.
#[cfg(all(feature = "no-std", not(feature = "std")))]
const CHILD: &str = "KOVAN_DESTRUCTOR_PANIC_CHILD";

/// Printed by that process if its flush returns.
#[cfg(all(feature = "no-std", not(feature = "std")))]
const RETURNED: &str = "the flush returned";

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[test]
#[cfg_attr(miri, ignore)] // a process of its own
fn without_std_a_destructor_that_panics_ends_the_program() {
    const CASE: &str = "without_std_a_destructor_that_panics_ends_the_program";
    if std::env::var_os(CHILD).is_some() {
        let drops = Arc::new(AtomicUsize::new(0));
        retire_three(&drops);
        flush();
        println!("{RETURNED}");
        return;
    }
    let out = std::process::Command::new(std::env::current_exe().expect("the test's own path"))
        .args(["--exact", CASE, "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .expect("the process of the case did not start");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        !stdout.contains(RETURNED),
        "the flush went on after a destructor panicked"
    );
    assert!(
        !out.status.success(),
        "the process ended well: {:?}",
        out.status
    );
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        // SIGABRT: the panic met a frame it cannot pass.
        assert_eq!(out.status.signal(), Some(6), "ended with {:?}", out.status);
    }
}
