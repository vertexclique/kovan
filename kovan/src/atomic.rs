//! Atomic pointer types with memory reclamation
//!
//! This module provides `Atomic<T>` and `Shared<'g, T>` for safe concurrent
//! access to heap-allocated data with automatic memory reclamation.

use crate::guard::Guard;
use core::marker::PhantomData as marker;
use core::ptr;
use core::sync::atomic::Ordering;

// vertexia: under the `shuttle` feature, the pointer word backing `Atomic<T>`
// (and `guard::protect_load`'s parameter, which must name the same type) is
// shuttle's instrumented `AtomicUsize` instead of `core::sync::atomic`'s.
// This gives shuttle's scheduler a yield point at every pointer load, store,
// swap and CAS across every kovan-based data structure, without touching the
// 128-bit DCAS epoch/slot protocol in `slot.rs` (shuttle has no 128-bit
// atomic, and that protocol's correctness isn't what these tests probe).
// Optional dependency, off by default: no cost in a normal build.
#[cfg(not(feature = "shuttle"))]
pub(crate) use core::sync::atomic::AtomicUsize;
#[cfg(feature = "shuttle")]
pub(crate) use shuttle::sync::atomic::AtomicUsize;

/// A 64-bit atomic integer: the standard library's where the target has
/// one, and `portable-atomic`'s elsewhere (32-bit microcontrollers), with the
/// same methods. kovan's epochs and the other kovan crates' counters,
/// timestamps and sequences are 64 bits wide on every target and use this
/// type.
///
/// Where it comes from `portable-atomic` an operation takes a lock inside
/// that crate, so nothing built on it is lock-free there.
#[cfg(target_has_atomic = "64")]
pub use core::sync::atomic::AtomicU64;
#[cfg(not(target_has_atomic = "64"))]
pub use portable_atomic::AtomicU64;

/// A signed 64-bit atomic integer, chosen as [`AtomicU64`] is: the
/// sequences of kovan-queue's disruptor.
#[cfg(target_has_atomic = "64")]
pub use core::sync::atomic::AtomicI64;
#[cfg(not(target_has_atomic = "64"))]
pub use portable_atomic::AtomicI64;

/// A pointer to a heap-allocated value with atomic operations.
///
/// This type provides atomic load, store, and compare-exchange operations
/// on pointers to `T`. Memory reclamation is handled automatically through
/// the guard-based protocol.
///
/// # Examples
///
/// ```
/// use kovan::{Atomic, pin};
/// use std::sync::atomic::Ordering;
///
/// let atomic = Atomic::new(Box::into_raw(Box::new(42)));
/// let guard = pin();
/// let ptr = atomic.load(Ordering::Acquire, &guard);
/// ```
pub struct Atomic<T> {
    data: AtomicUsize,
    marker: marker<*mut T>,
}

unsafe impl<T: Send + Sync> Send for Atomic<T> {}
unsafe impl<T: Send + Sync> Sync for Atomic<T> {}

impl<T> Atomic<T> {
    /// Creates a new atomic pointer.
    ///
    /// # Examples
    ///
    /// ```
    /// use kovan::Atomic;
    ///
    /// let atomic: Atomic<i32> = Atomic::new(std::ptr::null_mut());
    /// ```
    #[inline]
    pub fn new(ptr: *mut T) -> Self {
        Self {
            data: AtomicUsize::new(ptr as usize),
            marker,
        }
    }

    /// Creates a null atomic pointer.
    #[inline]
    pub fn null() -> Self {
        Self::new(ptr::null_mut())
    }

    /// The pointer this atomic holds, read through exclusive access.
    ///
    /// `&mut self` shows that no other thread reaches the atomic, so the read
    /// needs no [`Guard`]: it does not pin, and so needs no thread ID. It is
    /// for a destructor, and for a method that consumes its structure: such
    /// code owns the structure alone, and a [`pin()`](crate::pin) there would
    /// panic on a thread that holds no ID while every ID is in use.
    ///
    /// kovan gives the pointer no protection: the pointee stays allocated for
    /// as long as the caller's exclusive access keeps every other thread from
    /// retiring it.
    ///
    /// # Examples
    ///
    /// ```
    /// use kovan::Atomic;
    ///
    /// struct Cell {
    ///     value: Atomic<i32>,
    /// }
    ///
    /// impl Drop for Cell {
    ///     fn drop(&mut self) {
    ///         let value = self.value.load_mut();
    ///         if !value.is_null() {
    ///             // SAFETY: from `Box::into_raw`, and nobody else reaches the cell.
    ///             drop(unsafe { Box::from_raw(value) });
    ///         }
    ///     }
    /// }
    ///
    /// drop(Cell { value: Atomic::new(Box::into_raw(Box::new(42))) });
    /// ```
    #[inline]
    pub fn load_mut(&mut self) -> *mut T {
        *self.data.get_mut() as *mut T
    }

    /// Loads a pointer from the atomic.
    ///
    /// Performs era tracking: reads the pointer, then checks
    /// the global epoch. If the epoch has advanced since the last check,
    /// the thread's slot era is updated so `try_retire()` counts this thread
    /// as protecting the loaded pointer's batch.
    ///
    /// # Protection
    ///
    /// The guard keeps the node allocated until it is dropped when the node
    /// was reachable at this load: linked, not yet retired. A pointer read out
    /// of a node that may itself be retired already (the successor stored in a
    /// node another thread unlinked) can name a node retired, and freed, since:
    /// check that it is still reachable from a live location before using it,
    /// as kovan-map's chain walks and kovan-queue's segment walk do.
    ///
    /// Fast path cost: 1 atomic pointer load, 1 epoch load, 1 compare
    ///
    /// The pointer is loaded with `SeqCst` whatever `order` is: the guard's
    /// protection rests on this load pairing with a retirer's scan fence in
    /// the SeqCst order. On x86-64 a `SeqCst` load is the same instruction as
    /// an `Acquire` one.
    ///
    /// # Examples
    ///
    /// ```
    /// use kovan::{Atomic, pin};
    /// use std::sync::atomic::Ordering;
    ///
    /// let atomic = Atomic::new(Box::into_raw(Box::new(42)));
    /// let guard = pin();
    /// let ptr = atomic.load(Ordering::Acquire, &guard);
    /// ```
    #[inline]
    pub fn load<'g>(&self, order: Ordering, _guard: &'g Guard) -> Shared<'g, T> {
        // The protected load is SeqCst whatever `order` is (see the doc above).
        let _ = order;
        let raw = crate::guard::protect_load(&self.data);
        Shared {
            data: raw as *mut T,
            marker,
        }
    }

    /// Loads a pointer from the atomic without era tracking: the guard does not protect it.
    ///
    /// For a caller that keeps the pointee alive by an exclusion of its own, where the era check
    /// of [`load`](Atomic::load) buys nothing: a writer holding a lock that every retirement of a
    /// value this atomic names takes.
    ///
    /// # Safety
    ///
    /// If the pointer loaded is not null, its pointee stays allocated until the caller's last use
    /// of the returned [`Shared`]: it was not retired when it was loaded, no thread retires it
    /// before that use, and nothing frees it any other way meanwhile (a retired value that owns
    /// it, say). The guard gives it no protection: a retired pointee may be freed while the guard
    /// is still held.
    ///
    /// # Examples
    ///
    /// ```
    /// use kovan::{Atomic, pin};
    /// use std::sync::atomic::Ordering;
    ///
    /// let atomic = Atomic::new(Box::into_raw(Box::new(42)));
    /// let guard = pin();
    /// // SAFETY: no other thread can reach `atomic`, so nothing retires or frees the value before
    /// // its last use below.
    /// let ptr = unsafe { atomic.load_unprotected(Ordering::Acquire, &guard) };
    /// assert_eq!(unsafe { *ptr.deref() }, 42);
    /// drop(unsafe { Box::from_raw(ptr.as_raw()) });
    /// ```
    #[inline]
    pub unsafe fn load_unprotected<'g>(&self, order: Ordering, _guard: &'g Guard) -> Shared<'g, T> {
        Shared {
            data: self.data.load(order) as *mut T,
            marker,
        }
    }

    /// Stores a pointer into the atomic.
    ///
    /// Unlike [`load`](Atomic::load), this does not require a `Guard`
    /// because no pointer is returned that needs lifetime protection.
    /// The caller is responsible for ensuring the stored pointer is valid
    /// and that any previously-stored pointer is properly retired.
    ///
    /// # Examples
    ///
    /// ```
    /// use kovan::{Atomic, Shared};
    /// use std::sync::atomic::Ordering;
    ///
    /// let atomic = Atomic::new(std::ptr::null_mut());
    /// let ptr = Box::into_raw(Box::new(42));
    /// unsafe {
    ///     atomic.store(Shared::from_raw(ptr), Ordering::Release);
    /// }
    /// ```
    #[inline]
    pub fn store(&self, ptr: Shared<T>, order: Ordering) {
        self.data.store(ptr.data as usize, order);
    }

    /// Compares and exchanges the pointer.
    ///
    /// # Examples
    ///
    /// ```
    /// use kovan::{Atomic, Shared, pin};
    /// use std::sync::atomic::Ordering;
    ///
    /// let atomic = Atomic::new(Box::into_raw(Box::new(42)));
    /// let guard = pin();
    /// let current = atomic.load(Ordering::Acquire, &guard);
    /// let new = Box::into_raw(Box::new(43));
    /// unsafe {
    ///     atomic.compare_exchange(
    ///         current,
    ///         Shared::from_raw(new),
    ///         Ordering::AcqRel,
    ///         Ordering::Acquire,
    ///         &guard
    ///     );
    /// }
    /// ```
    #[inline]
    pub fn compare_exchange<'g>(
        &self,
        current: Shared<T>,
        new: Shared<T>,
        success: Ordering,
        failure: Ordering,
        _guard: &'g Guard,
    ) -> Result<Shared<'g, T>, Shared<'g, T>> {
        match self
            .data
            .compare_exchange(current.data as usize, new.data as usize, success, failure)
        {
            Ok(prev) => Ok(Shared {
                data: prev as *mut T,
                marker,
            }),
            Err(prev) => Err(Shared {
                data: prev as *mut T,
                marker,
            }),
        }
    }

    /// Compares and exchanges the pointer (weak version).
    ///
    /// This version may spuriously fail even when the comparison succeeds.
    #[inline]
    pub fn compare_exchange_weak<'g>(
        &self,
        current: Shared<T>,
        new: Shared<T>,
        success: Ordering,
        failure: Ordering,
        _guard: &'g Guard,
    ) -> Result<Shared<'g, T>, Shared<'g, T>> {
        match self.data.compare_exchange_weak(
            current.data as usize,
            new.data as usize,
            success,
            failure,
        ) {
            Ok(prev) => Ok(Shared {
                data: prev as *mut T,
                marker,
            }),
            Err(prev) => Err(Shared {
                data: prev as *mut T,
                marker,
            }),
        }
    }

    /// Swaps the pointer with a new value.
    #[inline]
    pub fn swap<'g>(&self, new: Shared<T>, order: Ordering, _guard: &'g Guard) -> Shared<'g, T> {
        let prev = self.data.swap(new.data as usize, order);
        Shared {
            data: prev as *mut T,
            marker,
        }
    }
}

impl<T> Default for Atomic<T> {
    fn default() -> Self {
        Self::null()
    }
}

/// A pointer to a heap-allocated value protected by a guard.
///
/// This type represents a pointer that is guaranteed to remain valid
/// for the lifetime of the guard. It cannot outlive the guard.
///
/// # Safety
///
/// The pointer is only valid while the guard is alive. Dereferencing
/// the pointer after the guard is dropped is undefined behavior.
pub struct Shared<'g, T> {
    data: *mut T,
    marker: marker<(&'g Guard, *mut T)>,
}

impl<'g, T> Shared<'g, T> {
    /// Creates a shared pointer from a raw pointer.
    ///
    /// # Safety
    ///
    /// - `ptr` must be null or point to a valid, aligned `T` allocation.
    /// - The allocation must remain valid for the lifetime `'g` of the
    ///   returned `Shared<'g, T>`. In practice this means it must not be
    ///   freed until all guards in scope have been dropped.
    #[inline]
    pub unsafe fn from_raw(ptr: *mut T) -> Self {
        Self { data: ptr, marker }
    }

    /// Returns the raw pointer.
    #[inline]
    pub fn as_raw(&self) -> *mut T {
        self.data
    }

    /// Returns true if the pointer is null.
    #[inline]
    pub fn is_null(&self) -> bool {
        self.data.is_null()
    }

    /// Converts to an optional reference.
    ///
    /// # Safety
    ///
    /// The caller must ensure the pointer is properly aligned and points
    /// to a valid value of type `T`.
    #[inline]
    pub unsafe fn as_ref(&self) -> Option<&'g T> {
        if self.is_null() {
            None
        } else {
            // SAFETY: Caller guarantees pointer validity
            unsafe { Some(&*self.data) }
        }
    }

    /// Converts to a reference without checking for null.
    ///
    /// # Safety
    ///
    /// The pointer must not be null and must point to a valid value.
    #[inline]
    pub unsafe fn deref(&self) -> &'g T {
        // SAFETY: Caller guarantees pointer is non-null and valid
        unsafe { &*self.data }
    }

    /// Converts to a mutable reference.
    ///
    /// # Safety
    ///
    /// The caller must ensure exclusive access to the value.
    #[inline]
    pub unsafe fn as_mut(&mut self) -> Option<&'g mut T> {
        if self.is_null() {
            None
        } else {
            // SAFETY: Caller guarantees exclusive access
            unsafe { Some(&mut *self.data) }
        }
    }
}

impl<'g, T> Clone for Shared<'g, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'g, T> Copy for Shared<'g, T> {}

impl<'g, T> PartialEq for Shared<'g, T> {
    fn eq(&self, other: &Self) -> bool {
        self.data == other.data
    }
}

impl<'g, T> Eq for Shared<'g, T> {}

impl<'g, T> core::fmt::Debug for Shared<'g, T> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "Shared({:p})", self.data)
    }
}
