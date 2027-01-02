//! The `kovan_channel::clock!` line of the tests of a build without `std`: the
//! time since the first call, from the standard clock the test programs have.
//!
//! Included as `kovan/tests/support/local.rs` is. With `std` the line defines
//! nothing.

use core::time::Duration;
use std::sync::OnceLock;
use std::time::Instant;

fn since_the_first_call() -> Duration {
    static FIRST: OnceLock<Instant> = OnceLock::new();
    FIRST.get_or_init(Instant::now).elapsed()
}

kovan_channel::clock!(since_the_first_call);
