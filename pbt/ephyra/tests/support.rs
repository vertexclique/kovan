//! The support the properties stand on (`src/lib.rs`), checked on its own: a property is
//! worth what its harness is.
//!
//! - A block from the allocator arrives filled, a zeroed one zero, and a grown one keeps
//!   its bytes and has its new ones filled. (That a block is filled again when it is given
//!   back cannot be read here: the fill is made of volatile writes, which the compiler
//!   keeps.)
//! - The threads at a gate go together, or are called off together, and a thread that
//!   comes to an open gate does not wait.
//! - `together` answers in the inputs' order, and raises a thread's panic with what it
//!   said, at the caller's line.
//! - A case that does not end ends the process, with the name of the thread it ran on.

use kovan_pbt_ephyra::{DEADLINE, Gate, said, serial, together};
use std::alloc::{Layout, alloc, alloc_zeroed, dealloc, realloc};
use std::hint::black_box;
use std::panic::{Location, catch_unwind};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// The bytes of the block at `block`, read through a pointer the compiler knows nothing of
/// (a read it can trace to a fresh allocation is one it may answer without reading).
///
/// # Safety
///
/// `block` is a live block of `size` bytes at least.
unsafe fn bytes(block: *mut u8, size: usize) -> Vec<u8> {
    // SAFETY: the caller's contract.
    unsafe { std::slice::from_raw_parts(black_box(block), size) }.to_vec()
}

#[test]
fn a_block_arrives_filled_and_a_zeroed_one_zero() {
    for size in [1usize, 7, 8, 24, 64, 4096, 1 << 20] {
        let layout = Layout::from_size_align(size, 8).expect("a layout");
        // SAFETY: the layout has a size, every block is read inside its size while it is
        // live, and each is given back once with the layout it has by then.
        unsafe {
            let fresh = alloc(layout);
            assert!(!fresh.is_null());
            assert_eq!(bytes(fresh, size), vec![0x55; size], "a block of {size}");

            fresh.write_bytes(0xA1, size);
            let grown = realloc(fresh, layout, 2 * size);
            assert!(!grown.is_null());
            let mut expected = vec![0xA1; size];
            expected.resize(2 * size, 0x55);
            assert_eq!(
                bytes(grown, 2 * size),
                expected,
                "a block grown from {size}"
            );
            dealloc(
                grown,
                Layout::from_size_align(2 * size, 8).expect("a layout"),
            );

            let zeroed = alloc_zeroed(layout);
            assert!(!zeroed.is_null());
            assert_eq!(
                bytes(zeroed, size),
                vec![0; size],
                "a zeroed block of {size}"
            );
            dealloc(zeroed, layout);
        }
    }
}

#[test]
fn the_threads_at_a_gate_go_together_or_are_called_off() {
    for go in [true, false] {
        let gate = Gate::default();
        thread::scope(|scope| {
            let waiting: Vec<_> = (0..4).map(|_| scope.spawn(|| gate.wait())).collect();
            assert!(gate.filled(4), "four threads did not reach the gate");
            gate.open(go);
            for thread in waiting {
                assert_eq!(thread.join().expect("a thread at the gate panicked"), go);
            }
        });
        // The gate stays open: a late thread is answered at once.
        assert_eq!(gate.wait(), go);
    }
}

#[test]
fn together_answers_in_order_and_raises_what_a_thread_said() {
    let doubled = together((0..6u64).collect(), |index, input| (index, 2 * input));
    assert_eq!(
        doubled,
        (0..6).map(|n| (n as usize, 2 * n)).collect::<Vec<_>>()
    );
    assert_eq!(
        together(Vec::<u8>::new(), |_, input| input),
        Vec::<u8>::new()
    );

    let raised = catch_unwind(|| {
        together(vec![1, 2, 3], |_, input| {
            assert!(input != 2, "the second of {}", 3);
            input
        })
    })
    .expect_err("a panic on a thread was not raised");
    assert_eq!(said(raised.as_ref()), "thread 1: the second of 3");
}

/// `together` raises a thread's panic where it was called from, so the failures of one
/// call have one place and shrink as one. The place is read by a panic hook, which hands
/// the panics of every other thread to the hook that was there.
#[test]
fn together_raises_at_its_callers_line() {
    let seen = Arc::new(Mutex::new(None));
    let earlier = Arc::new(std::panic::take_hook());
    let (record, others) = (Arc::clone(&seen), Arc::clone(&earlier));
    let this = thread::current().id();
    std::panic::set_hook(Box::new(move |info| {
        if thread::current().id() != this {
            return others(info);
        }
        let place = info
            .location()
            .map(|place| (place.file().to_owned(), place.line()));
        *record
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = place;
    }));
    // The call is on the line after this one.
    let here = Location::caller();
    let raised = catch_unwind(|| together(vec![()], |_, ()| panic!("on a thread")));
    std::panic::set_hook(Box::new(move |info| earlier(info)));
    assert!(raised.is_err());
    let place = seen
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take()
        .expect("the panic raised by `together` had no place");
    assert_eq!(place, (here.file().to_owned(), here.line() + 1));
}

/// The limit the two tests below give a case, in milliseconds.
const LIMIT_MS: u64 = 300;

/// Runs the ignored test `name` of this file in a process of its own, a case limited to
/// [`LIMIT_MS`], and answers how the process ended and what it wrote. The process runs as
/// the tests of a property do, what its tests print kept by the test harness until one
/// fails: what it says when it is ended has to reach its stderr all the same. The test runs
/// on a thread of its name (two test threads: with one, the tests run on the main thread).
fn alone(name: &str) -> (bool, String) {
    child(name, &[])
}

/// [`alone`], with more arguments for the test harness.
fn child(name: &str, more: &[&str]) -> (bool, String) {
    let mut child = Command::new(std::env::current_exe().expect("the path of this test"))
        .args(["--ignored", "--exact", name, "--test-threads=2"])
        .args(more)
        .env("KOVAN_PBT_CASE_LIMIT_MS", LIMIT_MS.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("this test started again as a process of its own");
    let deadline = Instant::now() + DEADLINE;
    let mut nap = Duration::from_millis(10);
    let status = loop {
        if let Some(status) = child.try_wait().expect("the state of the process") {
            break status;
        }
        if Instant::now() >= deadline {
            child
                .kill()
                .expect("the process that did not end was killed");
            panic!("the process of `{name}` did not end in {DEADLINE:?}");
        }
        thread::sleep(nap);
        nap = (2 * nap).min(Duration::from_millis(200));
    };
    let wrote = child.wait_with_output().expect("what the process wrote");
    (
        status.success(),
        String::from_utf8_lossy(&wrote.stderr).into_owned(),
    )
}

/// A case that waits for good.
#[test]
#[ignore = "run by a_case_that_does_not_end_ends_the_process_with_its_name"]
fn a_case_that_never_ends() {
    let _serial = serial();
    loop {
        thread::park();
    }
}

#[test]
fn a_case_that_does_not_end_ends_the_process_with_its_name() {
    let (ended_well, wrote) = alone("a_case_that_never_ends");
    assert!(!ended_well, "the process ended well: {wrote}");
    assert!(
        wrote.contains(&format!(
            "thread `a_case_that_never_ends` did not end in {LIMIT_MS}ms"
        )),
        "the process did not name the case: {wrote}"
    );
}

/// Cases that end, in a test that goes on for several times the limit of a case: before,
/// between and after them no case runs, and nothing is there to end.
#[test]
#[ignore = "run by a_test_whose_cases_end_is_left_alone"]
fn cases_that_end_in_a_test_that_goes_on() {
    for _ in 0..3 {
        drop(serial());
        thread::sleep(Duration::from_millis(2 * LIMIT_MS));
    }
}

#[test]
fn a_test_whose_cases_end_is_left_alone() {
    let (ended_well, wrote) = alone("cases_that_end_in_a_test_that_goes_on");
    assert!(ended_well, "the process was ended: {wrote}");
}
mod panics {
    use super::child;
    use kovan_pbt_ephyra::panics::{Brittle, Injected, Site, arm, burn, caught, disarm, quietly};
    use kovan_pbt_ephyra::{Ledger, config, said, serial};
    use std::panic::{AssertUnwindSafe, catch_unwind};

    #[test]
    fn an_armed_fuse_goes_off_at_its_call_and_not_again() {
        let _serial = serial();
        arm(Site::Closure, 3);
        let calls: Vec<_> = (0..5).map(|_| caught(|| burn(Site::Closure))).collect();
        assert_eq!(calls, [Ok(()), Ok(()), Err(Injected), Ok(()), Ok(())]);
        assert!(disarm(), "the fuse went off");
        arm(Site::Hook, 2);
        assert_eq!(caught(|| burn(Site::Hook)), Ok(()));
        assert!(!disarm(), "the fuse did not go off");
        assert_eq!(caught(|| burn(Site::Hook)), Ok(()), "a fuse taken back");
    }

    #[test]
    fn caught_lets_a_foreign_panic_through() {
        let foreign = catch_unwind(AssertUnwindSafe(|| caught(|| panic!("a real failure"))))
            .expect_err("a foreign panic was taken for an injected one");
        assert_eq!(said(foreign.as_ref()), "a real failure");
    }

    #[test]
    fn a_brittle_value_whose_drop_burns_is_still_dropped() {
        let _serial = serial();
        let ledger = Ledger::new();
        let value = Brittle(ledger.make(1));
        arm(Site::Clone, 1);
        assert!(caught(|| value.clone()).is_err());
        arm(Site::Drop, 1);
        assert_eq!(caught(|| drop(value)), Err(Injected));
        assert!(disarm());
        ledger.settle(0, "after a drop that panicked");
    }

    #[test]
    #[ignore = "run by a_panic_raised_quietly_prints_nothing"]
    fn a_quiet_panic_and_a_loud_one() {
        config();
        let _ = catch_unwind(|| quietly(|| panic!("hushed-marker")));
        let _ = catch_unwind(|| panic!("loud-marker"));
    }

    #[test]
    fn a_panic_raised_quietly_prints_nothing() {
        let (ended_well, wrote) = child("panics::a_quiet_panic_and_a_loud_one", &["--nocapture"]);
        assert!(ended_well, "{wrote}");
        assert!(wrote.contains("loud-marker"), "{wrote}");
        assert!(!wrote.contains("hushed-marker"), "{wrote}");
    }
}

mod heap {
    use kovan_pbt_ephyra::heap::{allocator_calls, heap, steady};
    use kovan_pbt_ephyra::{said, serial, together};
    use std::hint::black_box;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    #[test]
    fn rounds_that_leave_nothing_behind_are_steady() {
        let _serial = serial();
        steady("three threads a round", 8, 64, |_| {
            together(vec![(); 3], |_, ()| drop(black_box(Box::new([0u8; 24]))));
        });
    }

    #[test]
    fn a_round_that_leaks_one_small_block_is_reported() {
        let _serial = serial();
        // Held, not forgotten: the sanitizer's job reports a block nothing reaches.
        let mut held = Vec::with_capacity(72);
        let failed = catch_unwind(AssertUnwindSafe(|| {
            steady("a leak", 8, 64, |_| {
                held.push(black_box(Box::new([0u8; 24])))
            });
        }))
        .expect_err("a block a round was not reported");
        assert!(
            said(failed.as_ref()).contains("more blocks are held"),
            "{}",
            said(failed.as_ref())
        );
    }

    #[test]
    fn a_case_counts_what_it_holds_and_its_calls() {
        let _serial = serial();
        let (before, calls) = (heap(), allocator_calls());
        let block = black_box(Box::new([0u8; 40]));
        let during = heap();
        assert_eq!(
            (during.blocks - before.blocks, during.bytes - before.bytes),
            (1, 40)
        );
        drop(block);
        assert_eq!(heap(), before);
        assert_eq!(allocator_calls() - calls, 2);
    }
}

mod nodes {
    use kovan::{Atomic, pin};
    use kovan_pbt_ephyra::nodes::{Retire, exchange, kept, node, read, replaced_elsewhere};
    use kovan_pbt_ephyra::{Ledger, said, serial};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::ptr;

    #[test]
    fn a_read_of_a_cell_that_names_a_dropped_value_fails() {
        let _serial = serial();
        let ledger = Ledger::new();
        let named = node(ledger.make(7));
        let cell = Atomic::new(named);
        let guard = pin();
        // SAFETY: the cell names the node above, unlinked and retired at the end only.
        let seen = unsafe { read(&cell, &guard, &ledger) }.expect("the cell names a node");
        // SAFETY: the node lives; its value is written anew below, before anything drops it.
        unsafe { ptr::drop_in_place(&mut (*named).value) };
        // SAFETY: as above, and `seen` was read under `guard`, which lives.
        let found = unsafe {
            (
                kept(&seen, &ledger),
                catch_unwind(AssertUnwindSafe(|| read(&cell, &guard, &ledger))).is_err(),
            )
        };
        // SAFETY: the value was dropped in place and nothing read it since.
        unsafe { ptr::write(&mut (*named).value, ledger.make(7)) };
        assert_eq!(
            found,
            (false, true),
            "a dropped value passed for a kept one"
        );
        drop(guard);
        // SAFETY: the cell holds the node above.
        unsafe { exchange(&cell, ptr::null_mut(), Retire::AfterTheGuard) };
        // The ledger keeps the failed read.
        let settled = catch_unwind(AssertUnwindSafe(|| ledger.settle(0, "retired")))
            .expect_err("a read of a dropped value was forgotten");
        assert_eq!(
            said(settled.as_ref()),
            "retired: a value was read after its drop"
        );
    }

    #[test]
    fn a_node_replaced_elsewhere_is_kept_for_a_guard_and_freed_without_one() {
        let _serial = serial();
        let ledger = Ledger::new();
        let cell = Atomic::new(node(ledger.make(1)));
        let guard = pin();
        // SAFETY: the cell holds nodes of `node`, retired by the exchange that unlinks them.
        let seen = unsafe { read(&cell, &guard, &ledger) }.expect("the cell names a node");
        // SAFETY: as above.
        unsafe { replaced_elsewhere(&cell, node(ledger.make(2))) };
        // SAFETY: `seen` was read under `guard`, which lives.
        assert!(unsafe { kept(&seen, &ledger) });
        drop(guard);
        // SAFETY: as above.
        unsafe { replaced_elsewhere(&cell, ptr::null_mut()) };
        ledger.settle(0, "after both nodes were replaced");
    }
}

mod kinds {
    use kovan_pbt_ephyra::kinds::{Aligned, Kind, Large, Nothing};
    use kovan_pbt_ephyra::{Ledger, Tracked, said, serial};
    use std::panic::{AssertUnwindSafe, catch_unwind};

    fn lives_are_counted<V: Kind>(tag: Option<u64>) {
        let ledger = Ledger::new();
        let value = V::make(&ledger, 5);
        let copy = value.clone();
        assert!(value == copy, "{}", V::NAME);
        assert_eq!(copy.tag(), tag, "{}", V::NAME);
        assert_eq!(ledger.live(), 2, "{}", V::NAME);
        drop((value, copy));
        ledger.settle(0, V::NAME);
    }

    #[test]
    fn every_kind_is_counted() {
        let _serial = serial();
        lives_are_counted::<Tracked>(Some(5));
        lives_are_counted::<Nothing>(None);
        lives_are_counted::<Large>(Some(5));
        lives_are_counted::<Aligned>(Some(5));
    }

    #[test]
    fn a_zero_sized_value_dropped_twice_and_a_torn_large_one_are_reported() {
        let _serial = serial();
        let ledger = Ledger::new();
        let nothing = Nothing::make(&ledger, 0);
        // SAFETY: a `Nothing` owns no memory: the copy is one drop too many and nothing else.
        drop(unsafe { std::ptr::read(&nothing) });
        drop(nothing);
        let settled = catch_unwind(AssertUnwindSafe(|| ledger.settle(0, "twice")))
            .expect_err("a second drop passed");
        assert_eq!(
            said(settled.as_ref()),
            "twice: a zero-sized value was dropped twice"
        );

        let mut large = Large::make(&ledger, 3);
        large.words[511] ^= 1;
        assert!(catch_unwind(AssertUnwindSafe(|| large.tag())).is_err());
    }
}

mod hashers {
    use kovan_pbt_ephyra::hashers::{Chosen, Hashing, Maps};
    use std::hash::BuildHasher;

    #[test]
    fn a_chosen_hasher_hashes_as_its_hashing_says() {
        let hashed = |hashing| Chosen(hashing).hash_one(100u64);
        assert_eq!(hashed(Hashing::Identity), 100);
        assert_eq!(hashed(Hashing::Crowd), 4 | 4 << 10);
        assert_eq!(hashed(Hashing::Left(10)), 100 << 10);
        assert_eq!(hashed(Hashing::Right(2)), 25);
        assert_eq!(hashed(Hashing::Constant), 0);
        assert_ne!(hashed(Hashing::Mix), 100);
        assert_eq!(Chosen::default(), Chosen(Hashing::Identity));
        // The bytes of a `str` are folded, its end marker too.
        assert_eq!(
            Chosen(Hashing::Identity).hash_one("ab"),
            (u64::from(b'a') << 16) ^ (u64::from(b'b') << 8) ^ 0xff
        );
    }

    #[test]
    fn the_keys_of_one_hash_are_bounded() {
        assert_eq!(Hashing::Constant.most_keys(Maps::Hopscotch), 32);
        assert_eq!(Hashing::Right(1).most_keys(Maps::Hopscotch), 32);
        assert_eq!(Hashing::Right(0).most_keys(Maps::Hopscotch), 1024);
        assert_eq!(Hashing::Right(5).most_keys(Maps::Chained), 1024);
        assert_eq!(Hashing::Constant.most_keys(Maps::Chained), 128);
        assert_eq!(Hashing::Left(10).most_keys(Maps::Hopscotch), 1024);
    }
}

mod late {
    use kovan_pbt_ephyra::late::{Destroyed, over_the_exit};
    use kovan_pbt_ephyra::{said, serial};
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::thread;

    /// What the destructor sees of a thread-local that `before` set: gone, when the exit of
    /// the thread runs it.
    struct Early;

    impl Drop for Early {
        fn drop(&mut self) {}
    }

    thread_local! {
        static EARLY: Early = const { Early };
    }

    #[test]
    fn the_code_runs_over_the_exit_with_what_the_thread_answered() {
        let _serial = serial();
        for order in [Destroyed::AfterKovans, Destroyed::BeforeKovans] {
            let ((here, kept, gone), reached) = over_the_exit(
                order,
                || {
                    EARLY.with(|_| {});
                    (thread::current().id(), 9)
                },
                |(before, kept)| {
                    let here = thread::current().id();
                    (here == before, kept, EARLY.try_with(|_| {}).is_err())
                },
            );
            assert!(here, "{order:?}: another thread");
            assert_eq!(kept, 9);
            // The orders are the platform's; where Linux keeps them they are checked.
            if cfg!(target_os = "linux") {
                assert!(reached, "{order:?} was not reached");
                assert!(gone, "{order:?}: the code did not run at the exit");
            }
        }
    }

    #[test]
    fn a_panic_over_the_exit_is_raised_by_the_caller() {
        let _serial = serial();
        let raised = catch_unwind(AssertUnwindSafe(|| {
            over_the_exit(Destroyed::AfterKovans, || (), |()| panic!("over the exit"))
        }))
        .map(|((), _)| ())
        .expect_err("the panic was lost");
        assert_eq!(said(raised.as_ref()), "over the exit");
    }
}

mod lin {
    use kovan_pbt_ephyra::lin::{
        Clock, Event, Line, Sequential, linearizable, overlapped, printed,
    };
    use kovan_pbt_ephyra::{serial, together};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// A register that a call swaps.
    #[derive(Clone, PartialEq, Eq, Hash)]
    struct Register(u64);

    impl Sequential for Register {
        type Call = u64;
        type Answer = u64;
        fn apply(&mut self, call: &u64) -> u64 {
            std::mem::replace(&mut self.0, *call)
        }
    }

    fn event(call: u64, answer: u64, invoked: u64, answered: u64) -> Event<u64, u64> {
        Event {
            call,
            answer,
            invoked,
            answered,
        }
    }

    #[test]
    fn a_history_is_refused_when_no_order_gives_its_answers() {
        let right = [event(1, 0, 0, 1), event(2, 1, 2, 3)];
        let wrong = [event(1, 0, 0, 1), event(2, 0, 2, 3)];
        assert!(linearizable(&Register(0), &right));
        assert!(!linearizable(&Register(0), &wrong));
        // Two calls that overlap may swap, two that do not may not.
        assert!(linearizable(
            &Register(0),
            &[event(1, 2, 0, 3), event(2, 0, 1, 2)]
        ));
        assert!(!linearizable(
            &Register(0),
            &[event(1, 2, 0, 1), event(2, 0, 2, 3)]
        ));
        assert!(linearizable(&Register(0), &[]));
        assert_eq!(
            printed(&[event(2, 1, 2, 3), event(1, 0, 0, 1)]),
            "\n   0..1    1 -> 0\n   2..3    2 -> 1"
        );
    }

    /// How many of `cases` short histories of two threads had calls that overlapped, with
    /// the threads meeting at a line before their first call or going as they start.
    fn overlapping(cases: usize, at_a_line: bool) -> usize {
        (0..cases)
            .filter(|_| {
                let (register, clock, line) = (AtomicU64::new(0), Clock::default(), Line::new(2));
                let history: Vec<_> = together(vec![1u64, 3], |_, first| {
                    if at_a_line {
                        line.start();
                    }
                    [first, first + 1].map(|call| {
                        clock.record(call, |call| register.swap(*call, Ordering::SeqCst))
                    })
                })
                .into_iter()
                .flatten()
                .collect();
                assert!(
                    linearizable(&Register(0), &history),
                    "{}",
                    printed(&history)
                );
                overlapped(&history)
            })
            .count()
    }

    /// How many histories overlap depends on what else the machine runs (four in five with
    /// processors to spare, a quarter with twice as much work as processors), so the line is
    /// held to what the same threads do without it in the same run (one in thirty, and one
    /// in two hundred): four times as many overlap, and one in a hundred at least.
    #[test]
    fn the_threads_of_a_short_history_overlap() {
        let _serial = serial();
        const ROUNDS: usize = 4;
        const CASES: usize = 500;
        let (mut at_a_line, mut bare) = (0, 0);
        for _ in 0..ROUNDS {
            at_a_line += overlapping(CASES, true);
            bare += overlapping(CASES, false);
        }
        let said = format!(
            "{at_a_line} of {} histories overlapped at a line, {bare} without one",
            ROUNDS * CASES
        );
        println!("{said}");
        assert!(at_a_line >= 4 * bare.max(ROUNDS * CASES / 400), "{said}");
    }
}

mod wakers {
    use kovan_pbt_ephyra::DEADLINE;
    use kovan_pbt_ephyra::wakers::{CountingWaker, block_on, poll_once};
    use std::future::poll_fn;
    use std::pin::pin;
    use std::task::{Poll, Waker};
    use std::time::{Duration, Instant};

    #[test]
    fn a_future_is_polled_again_only_when_it_woke_its_waker() {
        let mut polls = 0;
        let never_woken = poll_fn(|_| {
            polls += 1;
            Poll::<()>::Pending
        });
        let answered = block_on(never_woken, Instant::now() + Duration::from_millis(20));
        assert_eq!((answered, polls), (None, 1));

        let mut polls = 0;
        let woken_once = poll_fn(|context| {
            polls += 1;
            if polls == 1 {
                context.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(polls)
            }
        });
        assert_eq!(block_on(woken_once, Instant::now() + DEADLINE), Some(2));
    }

    #[test]
    fn the_counting_waker_counts_its_wakes() {
        let counting = CountingWaker::new();
        let waker = Waker::from(counting.clone());
        let future = pin!(poll_fn(|context| {
            context.waker().wake_by_ref();
            context.waker().wake_by_ref();
            Poll::Ready(())
        }));
        assert_eq!(poll_once(future, &waker), Poll::Ready(()));
        assert_eq!(counting.wakes(), 2);
    }
}

mod maps {
    use kovan_map::{HashMap, HopscotchMap};
    use kovan_pbt_ephyra::hashers::{Chosen, Hashing};
    use kovan_pbt_ephyra::maps::Subject;
    use kovan_pbt_ephyra::serial;

    fn a_map_answers_through_the_subject<M: Subject<u64, u64>>() {
        let name = M::NAME;
        let map = M::made(128, Hashing::Constant);
        assert!(map.capacity() >= M::floor_of(128), "{name}");
        assert_eq!(map.insert(1, 10), None, "{name}");
        assert_eq!(map.insert(2, 20), None, "{name}");
        assert_eq!(map.remove(&1), Some(10), "{name}");
        assert_eq!(map.clone().into_entries(), [(2, 20)], "{name}");
        map.clear();
        assert!(map.is_empty(), "{name}: a clear left {:?}", map.entries());
    }

    #[test]
    fn every_map_is_a_subject_and_its_clear_empties_it() {
        let _serial = serial();
        a_map_answers_through_the_subject::<HashMap<u64, u64>>();
        a_map_answers_through_the_subject::<HashMap<u64, u64, Chosen>>();
        a_map_answers_through_the_subject::<HopscotchMap<u64, u64>>();
        a_map_answers_through_the_subject::<HopscotchMap<u64, u64, Chosen>>();
    }
}

mod channels {
    use kovan_pbt_ephyra::channels::{Micros, ReceiveBy, SendBy, channel};
    use kovan_pbt_ephyra::{serial, together};

    #[test]
    fn every_way_to_receive_gets_what_every_way_to_send_sent() {
        let _serial = serial();
        let receives = [
            ReceiveBy::Recv,
            ReceiveBy::TryRecv,
            ReceiveBy::Within(Micros(1)),
            ReceiveBy::Async,
            ReceiveBy::Select,
        ];
        for capacity in [None, Some(1)] {
            for how in receives {
                for send in [SendBy::Send, SendBy::Async] {
                    let (tx, rx) = channel::<u64>(capacity);
                    let got = together(vec![Some(tx), None], |_, tx| match tx {
                        Some(tx) => {
                            (0..8).for_each(|n| tx.send_by(send, n));
                            Vec::new()
                        }
                        None => std::iter::from_fn(|| rx.next(how)).collect(),
                    });
                    assert_eq!(
                        got[1],
                        (0..8).collect::<Vec<_>>(),
                        "{capacity:?} {send:?} {how:?}"
                    );
                }
            }
        }
    }
}

mod turns {
    use kovan_mvcc::{BackoffAction, BackoffStrategy};
    use kovan_pbt_ephyra::turns::{Waits, alone, in_turns, moved, point, wait};
    use kovan_pbt_ephyra::{DEADLINE, said, serial};
    use std::collections::BTreeSet;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    /// The order in which two threads of three steps ran under `schedule`.
    fn order(schedule: &[(u8, u8)]) -> Vec<usize> {
        let ran = Mutex::new(Vec::new());
        in_turns(schedule, vec![0, 1], |_, thread| {
            for _ in 0..3 {
                point();
                ran.lock().unwrap().push(thread);
            }
        });
        ran.into_inner().unwrap()
    }

    #[test]
    fn every_order_of_two_threads_of_three_steps_has_a_schedule() {
        let _serial = serial();
        let mut orders = BTreeSet::new();
        // Six entries of 0..=3 points each.
        for code in 0..4u32.pow(6) {
            let schedule: Vec<(u8, u8)> = (0..6)
                .map(|at| ((code / 4u32.pow(at) % 4) as u8, 0))
                .collect();
            orders.insert(order(&schedule));
        }
        assert_eq!(orders.len(), 20, "{orders:?}");
    }

    #[test]
    fn without_a_schedule_the_threads_run_one_after_another() {
        let _serial = serial();
        assert_eq!(order(&[]), [0, 0, 0, 1, 1, 1]);
        assert_eq!(order(&[(0, 0)]), [1, 1, 1, 0, 0, 0]);
    }

    #[test]
    fn threads_that_wait_for_each_other_fail_at_once() {
        let _serial = serial();
        let began = Instant::now();
        let failed = catch_unwind(|| in_turns(&[], vec![(), ()], |_, ()| wait()))
            .expect_err("two threads that wait for each other went on");
        assert!(
            said(failed.as_ref()).contains("every thread waits and nothing moves"),
            "{}",
            said(failed.as_ref())
        );
        assert!(began.elapsed() < DEADLINE);
    }

    #[test]
    fn a_waiting_thread_goes_on_after_a_move_and_no_one_enters_alone() {
        let _serial = serial();
        let (done, inside) = (AtomicBool::new(false), AtomicBool::new(false));
        // The turn moves at the first point of whoever holds it, four times over.
        let schedule = [(0, 0); 4];
        in_turns(&schedule, vec![0, 1], |_, thread| {
            alone(|| {
                assert!(!inside.swap(true, Ordering::SeqCst), "two are alone");
                alone(point);
                point();
                inside.store(false, Ordering::SeqCst);
            });
            if thread == 0 {
                while !done.load(Ordering::SeqCst) {
                    assert_eq!(Waits.backoff(0), BackoffAction::Retry);
                }
            } else {
                point();
                done.store(true, Ordering::SeqCst);
                moved();
            }
        });
    }

    #[test]
    fn a_thread_that_panics_gives_its_turn_away() {
        let _serial = serial();
        let failed = catch_unwind(AssertUnwindSafe(|| {
            in_turns(&[], vec![0, 1], |_, thread| {
                assert!(thread == 1, "the first")
            })
        }))
        .expect_err("the panic was lost");
        assert_eq!(said(failed.as_ref()), "thread 0: the first");
    }
}

mod interposed {
    use kovan_mvcc::{LockInfo, LockType, MvccError, Storage, TimestampOracle};
    use kovan_pbt_ephyra::interposed::{Act, At, Name, interposed};
    use kovan_pbt_ephyra::panics::caught;
    use kovan_pbt_ephyra::serial;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Arc, Mutex};

    #[test]
    fn a_plan_acts_at_its_call_on_the_right_side_of_it_and_once() {
        let _serial = serial();
        for after in [false, true] {
            let (storage, _, plan) = interposed();
            let seen = Arc::new(Mutex::new(Vec::new()));
            let (inside, record) = (Arc::clone(&storage), Arc::clone(&seen));
            let look = Box::new(move || {
                let found = inside.get_data(b"k", 2).is_some();
                record.lock().unwrap().push(found);
            });
            let act = if after {
                Act::After(look)
            } else {
                Act::Before(look)
            };
            plan.arm(At::Storage(Name::PutData, 2), act);
            storage.put_data(b"k", 1, Arc::new(vec![1]));
            assert!(seen.lock().unwrap().is_empty(), "it acted a call early");
            storage.put_data(b"k", 2, Arc::new(vec![2]));
            storage.put_data(b"k", 3, Arc::new(vec![3]));
            assert_eq!(*seen.lock().unwrap(), [after]);
            assert!(plan.disarm());
        }
    }

    #[test]
    fn a_plan_fails_panics_and_names_another_transaction() {
        let _serial = serial();
        let (storage, oracle, plan) = interposed();
        let lock = LockInfo {
            txn_id: 7,
            start_ts: 1,
            primary_key: Arc::from(&b"k"[..]),
            lock_type: LockType::Put,
            short_value: None,
        };
        plan.arm(At::Storage(Name::PutLock, 1), Act::Fail);
        assert!(matches!(
            storage.put_lock(b"k", lock.clone()),
            Err(MvccError::StorageError(_))
        ));
        assert_eq!(storage.get_lock(b"k"), None, "a failed call went through");
        storage
            .put_lock(b"k", lock.clone())
            .expect("the lock is free");
        plan.arm(At::Storage(Name::GetLock, 1), Act::Foreign);
        let found = storage.get_lock(b"k").expect("the lock is there");
        assert_ne!(found.txn_id, 7);
        assert_eq!(storage.get_lock(b"k"), Some(lock));
        plan.arm(At::Storage(Name::DeleteLock, 1), Act::Panic);
        assert!(caught(|| storage.delete_lock(b"k")).is_err());
        assert!(storage.get_lock(b"k").is_some(), "the inner call was made");
        plan.arm(At::Oracle(2), Act::Panic);
        assert_eq!(oracle.last(), 0);
        let first = oracle.get_timestamp();
        assert_eq!(oracle.last(), first);
        assert!(!plan.disarm(), "nothing happened yet");

        let refused = catch_unwind(AssertUnwindSafe(|| {
            plan.arm(At::Storage(Name::PutWrite, 1), Act::Fail);
        }));
        assert!(refused.is_err(), "`put_write` cannot fail");
    }
}

mod versions {
    use kovan_pbt_ephyra::versions::Versions;
    use std::collections::BTreeMap;

    #[test]
    fn a_version_is_read_from_its_commit_on() {
        let mut versions = Versions::default();
        versions.commit(5, &BTreeMap::from([(0, Some('a'))]));
        versions.commit(9, &BTreeMap::from([(0, None)]));
        let read: Vec<_> = [4, 5, 8, 9].map(|ts| versions.at(0, ts)).into();
        assert_eq!(read, [None, Some('a'), Some('a'), None]);
        assert_eq!(versions.at(1, 9), None);
        assert!(versions.between(0, 4, 6));
        // Neither bound counts, and bounds that cross hold nothing.
        for (after, before) in [(5, 9), (5, 5), (9, 5), (9, 20)] {
            assert!(!versions.between(0, after, before), "{after}..{before}");
        }
    }
}

mod attempts {
    use kovan_pbt_ephyra::attempts::within;
    use kovan_pbt_ephyra::serial;
    use kovan_stm::{Stm, StmError};

    #[test]
    fn a_transaction_that_never_commits_gives_up() {
        let _serial = serial();
        let stm = Stm::new();
        let mut made = 0;
        let outcome: Option<()> = within(&stm, 3, |_| {
            made += 1;
            Err(StmError::Retry)
        });
        assert_eq!((outcome, made), (None, 3));
        assert_eq!(within(&stm, 1, |_| Ok(4)), Some(4));
        assert_eq!(within(&stm, 0, |_| Ok(4)), None);
    }
}
