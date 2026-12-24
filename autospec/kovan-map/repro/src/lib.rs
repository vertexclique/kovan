//! Reproductions of the defects recorded in `autospec/kovan-map/confirmed-bugs.md`, one test file
//! each under `tests/`, with what the code documents asserted, so a test fails where the code does
//! otherwise. The control tests sit beside them and pass. The two programs below are the
//! regression test of D-3, which the type checker decides.
//!
//! A map takes values through a shared reference, so a `&HashMap<K, V>` must not turn into the
//! map of a wider value type: a value of the wider type put in through that view is read back as
//! the original one. This program is to be refused:
//!
//! ```compile_fail
//! use kovan_map::HashMap;
//!
//! type AnyStr = for<'a> fn(&'a str);
//! type StaticStr = fn(&'static str);
//!
//! fn narrowed(map: &HashMap<u32, AnyStr>) -> &HashMap<u32, StaticStr> {
//!     map
//! }
//! ```
//!
//! The control: the same program with the other map is refused.
//!
//! ```compile_fail
//! use kovan_map::HopscotchMap;
//!
//! type AnyStr = for<'a> fn(&'a str);
//! type StaticStr = fn(&'static str);
//!
//! fn narrowed(map: &HopscotchMap<u32, AnyStr>) -> &HopscotchMap<u32, StaticStr> {
//!     map
//! }
//! ```
