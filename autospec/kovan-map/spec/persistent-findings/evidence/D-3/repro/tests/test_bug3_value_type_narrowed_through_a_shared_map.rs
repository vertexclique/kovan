//! D-3: `HashMap<K, V, S>` is covariant in `K` and `V` although a value goes in through a shared
//! reference, so safe code reads a value back as a type it is not. The program here keeps a
//! `&'static str` that points into a string already freed.
//!
//! This file needs the feature `variance`: once the map refuses the conversion it no longer
//! compiles, and the program in `src/lib.rs`, which is to be refused, passes.

use kovan_map::HashMap;
use std::sync::Mutex;

type AnyStr = for<'a> fn(&'a str);
type StaticStr = fn(&'static str);

static KEPT: Mutex<Option<&'static str>> = Mutex::new(None);

fn keep(s: &'static str) {
    *KEPT.lock().unwrap() = Some(s);
}

fn ignore(_: &str) {}

/// The conversion a map written through `&self` must refuse.
fn narrowed(map: &HashMap<u32, AnyStr>) -> &HashMap<u32, StaticStr> {
    map
}

#[test]
fn a_static_str_points_to_memory_that_is_never_freed() {
    let map: HashMap<u32, AnyStr> = HashMap::with_capacity(64);
    map.insert(1, ignore);
    // `keep` takes only a `&'static str`; the map gives it back as a function of any `&str`.
    narrowed(&map).insert(1, keep);
    let of_any_str = map.get(&1).expect("the key is present");

    let short_lived = String::from("a string that is freed below");
    let bytes = short_lived.as_ptr();
    of_any_str(&short_lived);
    drop(short_lived);

    // Only the address is compared: the memory is no longer the string's.
    let kept = KEPT.lock().unwrap().map(str::as_ptr);
    assert_ne!(
        kept,
        Some(bytes),
        "safe code holds a &'static str into the memory of a freed String"
    );
}
