//! What a destructor uses so that a value whose destructor panics does not
//! stop it: the other values are still dropped, each once, the memory is
//! freed, and the panic goes on. A second panic while unwinding aborts, as in
//! `std`'s collections.

/// Runs `release` on `state`, and runs it again while unwinding if a
/// destructor panics in it. `release` takes each value out of `state` before
/// it drops it, so the second run drops what is left.
pub(crate) fn release_all<S>(state: &mut S, release: fn(&mut S)) {
    struct Rest<'a, S>(&'a mut S, fn(&mut S));

    impl<S> Drop for Rest<'_, S> {
        fn drop(&mut self) {
            (self.1)(self.0);
        }
    }

    let rest = Rest(state, release);
    (rest.1)(rest.0);
    core::mem::forget(rest);
}
