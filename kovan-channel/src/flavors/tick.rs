use crate::Instant;
use crate::flavors::bounded;
use crate::flavors::clock::Clock;
use core::time::Duration;

/// Creates a channel that delivers a message, the instant it was due,
/// every `duration`, the first `duration` from now. The next message is due
/// one `duration` after a receive takes one: ticks nobody received while
/// they were due are skipped, not queued.
///
/// No thread stands behind it: a receive reads the clock, and a blocking
/// one sleeps on the receiving thread until a message is due. A task
/// awaiting it (`recv_async`) sleeps on the runtime's timer until then, once
/// a runtime has installed one ([`set_timer`](crate::set_timer)); with none,
/// it asks to be polled again until then.
///
/// Without `std` a blocking receive does not sleep: it runs
/// [`kovan::yield_now`] until a message is due, and the program names its
/// clock with [`clock!`](crate::clock).
pub fn tick(duration: Duration) -> bounded::Receiver<Instant> {
    bounded::clock_receiver(Clock::tick(duration))
}
