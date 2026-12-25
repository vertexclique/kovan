//! The link check of a build without `std`: a program that makes only untimed
//! calls, waits among them, links without a `kovan_channel::clock!` line. Built
//! with `KOVAN_CHANNEL_USE_AFTER` set it also calls `after`, and then does not
//! link: the symbol `_kovan_channel_clock` is missing.

#[cfg(all(feature = "no-std", not(feature = "std")))]
#[path = "../../kovan/tests/support/local.rs"]
mod local;

#[cfg(not(target_arch = "wasm32"))]
fn main() {
    use kovan_channel::{bounded, select, unbounded};

    let (s, r) = unbounded::<u32>();
    s.send(1);
    assert_eq!(r.recv(), Some(1));
    let (full, taken) = bounded::<u32>(1);
    full.send(2);
    let got = select! {
        v = r => v,
        v = taken => v,
    };
    assert_eq!(got, 2);
    assert_eq!(taken.try_recv(), None);

    if option_env!("KOVAN_CHANNEL_USE_AFTER").is_some() {
        let due = kovan_channel::after(core::time::Duration::ZERO).recv();
        assert!(due.is_some());
    }
}

// No blocking call exists on wasm32.
#[cfg(target_arch = "wasm32")]
fn main() {}
