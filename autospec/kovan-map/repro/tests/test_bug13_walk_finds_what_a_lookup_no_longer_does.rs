//! D-13: `HopscotchMap::clear` takes the hop bits of a home away before it empties the later
//! slots of that home's neighborhood. In between, `get` no longer finds a key and a walk started
//! after that `get` still yields it.
//!
//! `HopscotchMap::iter`: "an entry the walk finds in a slot is one a lookup finds too".

mod common;

use common::{DEADLINE, Identity};
use kovan_map::{HashMap, HopscotchMap};
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

/// The rounds one test runs at most, one clear each.
const ROUNDS: usize = 200_000;

/// The key looked for: of home 0, in slot 31.
const KEY: u64 = 31 * 64;

/// The first round in which a walk started after a `get` had answered `None` yielded the key,
/// with one clear and no insert under way.
macro_rules! first_disagreement {
    ($map:ident) => {{
        let map = $map::with_capacity_and_hasher(64, Identity);
        let (start, end) = (Barrier::new(2), Barrier::new(2));
        let started = Instant::now();
        let mut found = None;
        let mut rounds = 0;
        let stop = std::sync::atomic::AtomicBool::new(false);
        thread::scope(|s| {
            s.spawn(|| {
                loop {
                    start.wait();
                    if stop.load(std::sync::atomic::Ordering::SeqCst) {
                        break;
                    }
                    map.clear();
                    end.wait();
                }
            });
            while found.is_none() && rounds < ROUNDS && started.elapsed() < DEADLINE {
                rounds += 1;
                // Slots 0 to 31 hold 32 keys of home 0, `KEY` in the last.
                for n in 0..32u64 {
                    map.insert(n * 64, n);
                }
                start.wait();
                while map.get(&KEY).is_some() {}
                if map.iter().any(|(key, _)| key == KEY) {
                    found = Some(rounds);
                }
                end.wait();
                assert_eq!(map.iter().count(), 0, "the clear left an entry");
            }
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
            start.wait();
        });
        println!("{}: {rounds} rounds, found in {found:?}", stringify!($map));
        found
    }};
}

#[test]
fn a_walk_yields_nothing_that_a_get_before_it_did_not_find() {
    let found = first_disagreement!(HopscotchMap);
    assert_eq!(
        found, None,
        "get answered None, and a walk started after it yielded the key, with no insert between"
    );
}

#[test]
fn control_the_chained_map_clears_at_once() {
    assert_eq!(first_disagreement!(HashMap), None);
}
