//! `Disruptor::start` for the tests of both builds: with `std` it is that
//! call; without it, `start_with` over `std::thread::spawn`, with the threads
//! joined after the producer is dropped, as `start`'s producer joins its own.

use kovan_queue::disruptor::{Disruptor, Producer};
use std::ops::{Deref, DerefMut};
use std::thread::JoinHandle;

/// A started disruptor's producer. Dropping it ends the consumers and waits
/// for them.
pub struct Started<T> {
    // Declared first: dropped before the threads are joined.
    producer: Producer<T>,
    _threads: Joined,
}

/// Joins its threads when dropped.
struct Joined(Vec<JoinHandle<()>>);

impl Drop for Joined {
    fn drop(&mut self) {
        for handle in self.0.drain(..) {
            let _ = handle.join();
        }
    }
}

impl<T> Deref for Started<T> {
    type Target = Producer<T>;

    fn deref(&self) -> &Producer<T> {
        &self.producer
    }
}

impl<T> DerefMut for Started<T> {
    fn deref_mut(&mut self) -> &mut Producer<T> {
        &mut self.producer
    }
}

pub fn start<T: Send + Sync + 'static>(disruptor: Disruptor<T>) -> Started<T> {
    #[cfg(any(feature = "std", not(feature = "no-std")))]
    let (producer, threads) = (disruptor.start(), Vec::new());
    #[cfg(all(feature = "no-std", not(feature = "std")))]
    let (producer, threads) = {
        let mut threads = Vec::new();
        let producer = disruptor.start_with(|run| threads.push(std::thread::spawn(run)));
        (producer, threads)
    };
    Started {
        producer,
        _threads: Joined(threads),
    }
}
