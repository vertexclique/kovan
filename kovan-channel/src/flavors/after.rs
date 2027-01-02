use crate::Instant;
use crate::flavors::bounded;
use crate::flavors::clock::Clock;
use core::time::Duration;

/// Creates a channel that delivers one message, the instant it was due,
/// `duration` from now.
///
/// No thread stands behind it: a receive reads the clock, and a blocking
/// one sleeps on the receiving thread until the message is due. A task
/// awaiting it (`recv_async`) sleeps on the runtime's timer until then, once
/// a runtime has installed one ([`set_timer`](crate::set_timer)); with none,
/// it asks to be polled again until then.
///
/// Without `std` a blocking receive does not sleep: it runs
/// [`kovan::yield_now`] until the message is due, and the program names its
/// clock with [`clock!`](crate::clock).
pub fn after(duration: Duration) -> bounded::Receiver<Instant> {
    bounded::clock_receiver(Clock::after(duration))
}
