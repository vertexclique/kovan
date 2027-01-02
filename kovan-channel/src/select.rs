/// Waits on multiple concurrent branches.
///
/// # Examples
///
/// With a `default` case, so the example is safe to compile on every
/// target -- including `wasm32-*`, where the blocking arm below (no
/// `default`, parking on a shared [`crate::signal::Signal`]) is gated out.
/// See [`crate::signal::Signal`] for a blocking `select!` example.
///
/// ```
/// use kovan_channel::{unbounded, select};
///
/// let (s1, r1) = unbounded::<i32>();
///
/// select! {
///     v1 = r1 => panic!("Should not receive");
///     default => println!("No message available"),
/// }
/// ```
///
/// It works in a `no_std` caller. Without `std` a wait polls (see
/// [`Signal`](crate::signal::Signal)); a `clock!` line is needed only by a
/// program that makes a channel of `after` or `tick`.
///
/// Without a `default` arm, `select!` waits until an arm can run. Once every
/// channel is disconnected and empty none ever can: a `disconnected` arm then
/// runs, and without one `select!` panics rather than wait for good.
///
/// ```
/// use kovan_channel::{unbounded, select};
///
/// let (s1, r1) = unbounded::<i32>();
/// drop(s1);
///
/// let gone = select! {
///     v1 = r1 => v1 == 0;
///     disconnected => true,
/// };
/// assert!(gone);
/// ```
///
/// A `select!` that waits makes each arm's channel once, in the order written,
/// before it tries the first: the expression of an arm may make its channel,
/// and what it makes lives until the `select!` is done. A timeout is an arm:
///
/// ```
/// use kovan_channel::{after, select, unbounded};
/// use std::time::Duration;
///
/// let (s1, r1) = unbounded::<i32>();
///
/// let timed_out = select! {
///     _v = r1 => false,
///     _at = after(Duration::from_millis(10)) => true
/// };
/// assert!(timed_out);
/// # drop(s1);
/// ```
///
/// With a `default` arm each expression is used once as well, when its arm is
/// tried, so not for the arms after the one that runs.
///
/// A `select!` that waits takes one level of the compiler's macro recursion
/// for every eight arms: one of more than about 900 arms needs a
/// `#![recursion_limit]` above the default of 128.
///
/// # What an arm cannot do yet
///
/// Three things about an arm are as they were in 0.2.6, and change in 0.3:
///
/// - `break` and `continue` in an arm act on the loop `select!` runs in, not
///   on a loop of the caller's: `break` ends the `select!`, and `continue`
///   runs it again. To leave a loop of your own from an arm, label that loop
///   (`'serve: loop { select! { _ = stop => break 'serve, .. } }`), or let
///   the `select!` return a value and branch on it after.
/// - An arm whose pattern can fail (`Ok(v) = rx => ..`) takes a message its
///   pattern does not match out of the channel and drops it, and `select!`
///   goes on to the next arm. Bind the message whole and match in the body
///   (`m = rx => match m { Ok(v) => .., Err(e) => .. }`).
/// - Inside `select!`, the names `Arc`, `Ordering`, `fence` and `Signal`
///   are the ones `select!` imports (`Ordering` is
///   `core::sync::atomic::Ordering`). An arm that means another type of one
///   of these names writes its path (`core::cmp::Ordering::Less`).
#[macro_export]
macro_rules! select {
    // Case with default
    (
        $($name:pat = $rx:expr => $body:expr),* ;
        default => $default_body:expr $(,)?
    ) => {
        {
            loop {
                // 1. Try all
                $(
                    if let Some($name) = $rx.try_recv() {
                        #[allow(unreachable_code)]
                        break $body;
                    }
                )*

                // 2. Default
                break $default_body;
            }
        }
    };
    // Case with an arm for every channel disconnected and empty
    (
        $($name:pat = $rx:expr => $body:expr),* ;
        disconnected => $disconnected_body:expr $(,)?
    ) => {
        $crate::select!(@bind [] [$(($name, $rx, $body))*] { $disconnected_body })
    };
    // Case without default: no arm can ever run once every channel is
    // disconnected and empty, so that is a panic, not a hang
    (
        $($name:pat = $rx:expr => $body:expr),* $(,)?
    ) => {
        $crate::select!(@bind [] [$(($name, $rx, $body))*] {
            panic!("select!: every channel is disconnected and empty, so no arm can ever run")
        })
    };
    (@wait $($name:pat = $rx:expr => $body:expr),* ; $disconnected_body:block) => {
        $crate::select!(@bind [] [$(($name, $rx, $body))*] $disconnected_body)
    };
    // Eight arms more get a name each for their channels, while eight are
    // left: one level of the compiler's macro recursion for every eight arms,
    // so that a `select!` of some hundred arms needs no `recursion_limit`.
    (@bind [$($done:tt)*] [
        ($n1:pat, $r1:expr, $b1:expr) ($n2:pat, $r2:expr, $b2:expr)
        ($n3:pat, $r3:expr, $b3:expr) ($n4:pat, $r4:expr, $b4:expr)
        ($n5:pat, $r5:expr, $b5:expr) ($n6:pat, $r6:expr, $b6:expr)
        ($n7:pat, $r7:expr, $b7:expr) ($n8:pat, $r8:expr, $b8:expr)
        $($rest:tt)*
    ] $disconnected_body:block) => {
        $crate::select!(@bind [
            $($done)*
            (rx1, $n1, $r1, $b1) (rx2, $n2, $r2, $b2) (rx3, $n3, $r3, $b3) (rx4, $n4, $r4, $b4)
            (rx5, $n5, $r5, $b5) (rx6, $n6, $r6, $b6) (rx7, $n7, $r7, $b7) (rx8, $n8, $r8, $b8)
        ] [$($rest)*] $disconnected_body)
    };
    // One arm more gets a name for its channel: `rx` written in this rule is
    // a new identifier in each expansion of it.
    (@bind [$($done:tt)*] [($name:pat, $rx:expr, $body:expr) $($rest:tt)*] $disconnected_body:block) => {
        $crate::select!(@bind [$($done)* (rx, $name, $rx, $body)] [$($rest)*] $disconnected_body)
    };
    (@bind [$(($id:ident, $name:pat, $rx:expr, $body:expr))*] [] $disconnected_body:block) => {
        {
            // In scope for the arms, as they always were: an arm written
            // against an earlier release may name them without an import.
            #[allow(unused_imports)]
            use $crate::__private::{Arc, Ordering, fence};
            #[allow(unused_imports)]
            use $crate::signal::Signal;

            // Each arm's channel, made once: an expression that makes a
            // channel (`after(limit)`) would make a new one at each use
            // below, and a timeout written in place would never come due. A
            // `match` and not a `let`: whatever the expression makes lives
            // until the arm is done.
            match ($(&$rx,)*) { ($($id,)*) => {

            // A wakeup this select! took, which may have been meant for a
            // waiter on another channel than the arm it takes: it passes one
            // on to every channel that still holds a value.
            let mut woken = false;
            let pass_on = || {
                $(
                    if !$id.is_empty() {
                        $id.wake_one_waiter();
                    }
                )*
            };

            loop {
                // 1. Try all
                $(
                    if let Some($name) = $id.try_recv() {
                        if woken {
                            pass_on();
                        }
                        #[allow(unreachable_code)]
                        break $body;
                    }
                )*

                // Every channel disconnected and empty: no arm can run.
                // (A channel can disconnect after its try_recv above, so it
                // is drained once more first.)
                if true $(&& $id.is_disconnected())* {
                    $(
                        if let Some($name) = $id.try_recv() {
                            if woken {
                                pass_on();
                            }
                            #[allow(unreachable_code)]
                            break $body;
                        }
                    )*
                    // Without a `disconnected` arm this is a panic, which never
                    // breaks: the lint below is the macro's choice, not the caller's.
                    #[allow(unreachable_code, clippy::diverging_sub_expression)]
                    break $disconnected_body;
                }

                // 2. Register on every channel that can still deliver. A
                // fresh `Signal` every iteration: `Signal` has no reset. A
                // disconnected channel gets none: nothing is left to wake
                // its waiters but its disconnect, which already happened.
                // A wakeup taken by an earlier pass found nothing: none is
                // owed now.
                woken = false;
                let signal = $crate::__private::Arc::new($crate::signal::Signal::new());
                let mut live = 0usize;
                $(
                    if !$id.is_disconnected() {
                        $id.register_signal(signal.clone());
                        live += 1;
                    }
                )*

                // Loss-free wakeup: pairs registration with the recheck
                // below (a sender that publishes after we start step 1
                // must still see this registration). See the
                // `crate::waitlist` module docs for the full proof.
                $crate::__private::fence($crate::__private::Ordering::SeqCst);

                // The earliest message a clock (`after`, `tick`) has due,
                // which no channel wakes the signal for. Read before the
                // re-check: a message another receiver takes after this read
                // was due, so the wait ends at once; one taken before it is
                // an `after` the re-check finds disconnected.
                let mut due: ::core::option::Option<$crate::Instant> = ::core::option::Option::None;
                $(
                    if let Some(at) = $id.next_due() {
                        due = Some(due.map_or(at, |due| due.min(at)));
                    }
                )*

                // 3. Re-check all: a value, or a channel that disconnected
                // since it was registered on, ends the wait.
                let mut ready = false;
                let mut live_now = 0usize;
                $(
                    if !$id.is_empty() {
                        ready = true;
                    }
                    if !$id.is_disconnected() {
                        live_now += 1;
                    }
                )*

                // No channel registered on: each disconnected after the
                // check above, and nothing is left to end the wait, so that
                // check runs again.
                if ready || live == 0 || live_now < live {
                    // Not going to wait: take the signal back, withdraw it,
                    // and pass on a wakeup a channel delivered to it first.
                    $(
                        $id.unregister_signal(&*signal);
                    )*
                    if !signal.cancel() {
                        $(
                            $id.wake_one_waiter();
                        )*
                    }
                    continue;
                }

                // 4. Wait: until a channel wakes the signal, or until the
                // earliest message a clock has due.
                match due {
                    Some(due) => {
                        signal.wait_deadline(due);
                    }
                    None => signal.wait(),
                }
                // Take the signal back from every channel. A cancel that
                // loses means a channel woke it: that wakeup is this pass's.
                $(
                    $id.unregister_signal(&*signal);
                )*
                woken = !signal.cancel();
            }

            }}
        }
    };
}
