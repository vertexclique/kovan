#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "support/clock.rs"]
mod clock;
#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

use kovan_channel::bounded;
use std::thread;
use std::time::Duration;

#[test]
fn test_bounded_capacity_one() {
    let (s, r) = bounded(1);
    s.send(42);
    assert_eq!(r.recv(), Some(42));
}

/// A capacity of 0 is a rendezvous: a send returns once a receiver has
/// taken its value, and before that `try_recv` finds it. (It panicked.)
#[test]
#[cfg_attr(miri, ignore)] // threads
fn test_bounded_zero_capacity_is_a_rendezvous() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let (s, r) = bounded::<i32>(0);
    assert_eq!(
        r.try_recv(),
        None,
        "a rendezvous with no send under way held a value"
    );
    let returned = Arc::new(AtomicBool::new(false));
    let sender = {
        let returned = Arc::clone(&returned);
        thread::spawn(move || {
            s.send(7);
            returned.store(true, Ordering::SeqCst);
        })
    };
    thread::sleep(Duration::from_millis(50));
    assert!(
        !returned.load(Ordering::SeqCst),
        "a send returned before any receive"
    );
    assert_eq!(r.recv(), Some(7));
    sender.join().unwrap();
    assert!(returned.load(Ordering::SeqCst));
}

#[test]
fn test_bounded_simple() {
    let (s, r) = bounded(2);
    s.send(1);
    s.send(2);

    assert_eq!(r.try_recv(), Some(1));
    assert_eq!(r.try_recv(), Some(2));
    assert_eq!(r.try_recv(), None);
}

#[test]
#[cfg_attr(miri, ignore)]
fn test_bounded_capacity() {
    let (s, r) = bounded(1);
    s.send(1);

    let s_clone = s.clone();
    let t = thread::spawn(move || {
        s_clone.send(2);
    });

    // Give thread time to block/spin
    thread::sleep(Duration::from_millis(50));

    assert_eq!(r.recv(), Some(1));

    t.join().unwrap();
    assert_eq!(r.recv(), Some(2));
}

#[test]
#[cfg_attr(miri, ignore)]
fn test_bounded_threads() {
    let (s, r) = bounded(10);
    let s1 = s.clone();
    let s2 = s.clone();

    let t1 = thread::spawn(move || {
        for i in 0..100 {
            s1.send(i);
        }
    });

    let t2 = thread::spawn(move || {
        for i in 100..200 {
            s2.send(i);
        }
    });

    let mut received = Vec::new();
    for _ in 0..200 {
        received.push(r.recv().unwrap());
    }

    t1.join().unwrap();
    t2.join().unwrap();

    received.sort();
    assert_eq!(received.len(), 200);
    for (i, &item) in received.iter().enumerate() {
        assert_eq!(item, i);
    }
}
