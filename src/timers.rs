//! Timer traits, modelled on the common parts of `tokio::time`.
//!
//! A timer comes from [`GatotkacaRuntimeHandle::timer`](crate::runtime::GatotkacaRuntimeHandle::timer). It is a cheap clone, so it
//! can move into spawned work. Like the runtime traits, everything is generic so calls go straight to the executor.

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

/// Sleeps, timeouts, intervals and timed callbacks on the underlying runtime.
pub trait GatotkacaTimer: Clone + Send + Sync + 'static {
    /// The future returned by [`sleep`](Self::sleep) and [`sleep_until`](Self::sleep_until).
    type Sleep: Future<Output = ()> + Send + 'static;

    /// The future returned by [`timeout`](Self::timeout). It is `Send` when `F` is, for a concrete timer.
    type Timeout<F: Future>: Future<Output = Result<F::Output, Self::Elapsed>>;

    /// The error a [`timeout`](Self::timeout) yields when the deadline passes first.
    type Elapsed: std::error::Error + Send + Sync + 'static;

    /// The ticker returned by [`interval`](Self::interval).
    type Interval: GatotkacaInterval;

    /// The handle returned by [`run_after`](Self::run_after) and [`run_every`](Self::run_every).
    type TimerTask: GatotkacaTimerTask;

    /// The re-armable timer returned by [`deadline`](Self::deadline).
    type Deadline: GatotkacaDeadline;

    /// A disarmed [`GatotkacaDeadline`]: one timer to arm and disarm around many operations, such as each request on a
    /// connection.
    fn deadline(&self) -> Self::Deadline;

    /// Completes after `duration` has passed.
    fn sleep(&self, duration: Duration) -> Self::Sleep;

    /// Completes once `deadline` is reached. Completes at once if it is already past.
    fn sleep_until(&self, deadline: Instant) -> Self::Sleep;

    /// Runs `future`, giving up if it has not finished within `duration`. On timeout the future is dropped.
    fn timeout<F: Future>(&self, duration: Duration, future: F) -> Self::Timeout<F>;

    /// A ticker that fires every `period`. The first tick completes at once. Ticks missed during a stall are skipped, not
    /// fired in a burst; the next tick lands on the original schedule.
    ///
    /// # Panics
    ///
    /// Panics if `period` is zero.
    fn interval(&self, period: Duration) -> Self::Interval;

    /// Calls `callback` once, after `delay`, on the runtime.
    fn run_after<F>(&self, delay: Duration, callback: F) -> Self::TimerTask
    where
        F: FnOnce() + Send + 'static;

    /// Calls `callback` every `period` on the runtime until cancelled. The first call is after one `period`. Missed calls are
    /// skipped, as with [`interval`](Self::interval). If `callback` panics, the timer stops; the runtime carries on.
    ///
    /// # Panics
    ///
    /// Panics if `period` is zero.
    fn run_every<F>(&self, period: Duration, callback: F) -> Self::TimerTask
    where
        F: FnMut() + Send + 'static;
}

/// A ticker that fires at a fixed period, from [`GatotkacaTimer::interval`].
pub trait GatotkacaInterval: Send + 'static {
    /// Completes at the next tick and returns the instant it was scheduled for.
    fn tick(&mut self) -> impl Future<Output = Instant> + Send + '_;

    /// Moves the next tick to `deadline` (at once if it is past); later ticks follow one period apart from it. The other
    /// resets are built on this one.
    fn reset_at(&mut self, deadline: Instant);

    /// Restarts the period from now, so the next tick is one period away.
    fn reset(&mut self) {
        self.reset_after(self.period());
    }

    /// Makes the next tick complete at once; later ticks follow one period apart from it.
    fn reset_immediately(&mut self) {
        self.reset_at(Instant::now());
    }

    /// Moves the next tick to `after` from now; later ticks follow one period apart from it.
    fn reset_after(&mut self, after: Duration) {
        self.reset_at(Instant::now() + after);
    }

    /// The period between ticks.
    fn period(&self) -> Duration;
}

/// A running timed callback, from [`GatotkacaTimer::run_after`] or [`GatotkacaTimer::run_every`].
///
/// Dropping it cancels the callback, so a forgotten `run_every` cannot run forever. Call [`detach`](Self::detach) to let it run
/// on unowned.
pub trait GatotkacaTimerTask: Send + Sync + 'static {
    /// Stops the callback. A call already in progress runs to completion.
    fn cancel(&self);

    /// Whether the task has ended, by finishing, being cancelled or panicking.
    fn is_finished(&self) -> bool;

    /// Lets the callback keep running without this handle. It can no longer be cancelled.
    fn detach(self);
}

/// A timer armed and disarmed many times, from [`GatotkacaTimer::deadline`]. Typically one per connection, armed around each
/// request.
///
/// [`GatotkacaTimer::timeout`] makes a new timer each call. A deadline is one timer that stays: arming and disarming are cheap
/// stores on executors with a timer wheel (monoio moves the entry only when it must), and a `Sleep` reset elsewhere.
///
/// **Pinned**, like the timers underneath it (tokio's `Sleep`, monoio's `Deadline`): the timer wheel points at it, so it must
/// not move once used. Pin it once, with [`std::pin::pin!`] on the stack or `Box::pin` to keep it in a struct, and pass
/// `Pin<&mut D>` around; that costs no allocation on the stack. One task owns it. It works from any thread, like the timer
/// that made it.
///
/// ```
/// use std::pin::Pin;
/// use std::time::Duration;
///
/// use adaptif_gatotkaca_runtime::timers::{DeadlineElapsed, GatotkacaDeadline};
///
/// async fn serve<D: GatotkacaDeadline>(mut deadline: Pin<&mut D>) -> Result<(), DeadlineElapsed> {
///     loop {
///         let request = async { /* read and answer one request */ false };
///         // Armed for 10 s, disarmed when the request finishes or the future is dropped.
///         if !deadline.as_mut().timeout(Duration::from_secs(10), request).await? {
///             return Ok(());
///         }
///     }
/// }
/// // let deadline = std::pin::pin!(timer.deadline());
/// // serve(deadline).await?;
/// ```
pub trait GatotkacaDeadline: Send + 'static {
    /// Arms the deadline to expire `after` from now, replacing any earlier expiry.
    fn arm(self: Pin<&mut Self>, after: Duration);

    /// Arms the deadline to expire at `deadline` (already expired if it is past), replacing any earlier expiry.
    fn arm_at(self: Pin<&mut Self>, deadline: Instant);

    /// Disarms the deadline. A disarmed deadline never expires.
    fn disarm(self: Pin<&mut Self>);

    /// Whether the deadline is armed. Expiry does not disarm it.
    fn is_armed(&self) -> bool;

    /// `Ready` once the armed expiry has passed, and on every poll after that until it is re-armed or disarmed. `Pending`
    /// while it is disarmed; arming needs the same `Pin<&mut Self>`, so whoever arms it polls again afterwards.
    ///
    /// Like every timer, it may fire a little after the expiry, never before it by the executor's clock.
    fn poll_expired(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()>;

    /// Completes once the armed expiry has passed. Never completes while disarmed. See [`poll_expired`](Self::poll_expired).
    fn expired(self: Pin<&mut Self>) -> impl Future<Output = ()> + Send + '_ {
        let mut this = self;
        std::future::poll_fn(move |cx| this.as_mut().poll_expired(cx))
    }

    /// Arms the deadline for `after`, then runs `future` under it. Resolves to the output if it finishes first, or to
    /// [`DeadlineElapsed`] once the deadline expires, dropping the future. The deadline is disarmed when this resolves or is
    /// dropped.
    ///
    /// The returned future is `Send` when `future` is.
    fn timeout<F: Future>(mut self: Pin<&mut Self>, after: Duration, future: F) -> DeadlineTimeout<'_, Self, F>
    where
        Self: Sized,
    {
        self.as_mut().arm(after);
        DeadlineTimeout { deadline: self, future }
    }
}

/// A future run under a [`GatotkacaDeadline`], from [`GatotkacaDeadline::timeout`]. Disarms the deadline when it resolves or
/// is dropped.
#[must_use = "futures do nothing unless polled"]
pub struct DeadlineTimeout<'a, D: GatotkacaDeadline, F> {
    deadline: Pin<&'a mut D>,
    future: F,
}

impl<D: GatotkacaDeadline, F: Future> Future for DeadlineTimeout<'_, D, F> {
    type Output = Result<F::Output, DeadlineElapsed>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `future` is structurally pinned: it is never moved out of `self`, nor moved by `Drop` (which touches only
        // `deadline`), and `DeadlineTimeout` does not implement `Unpin` unless `F` does. `deadline` is a `Pin<&mut D>`,
        // already pinned on its own, and is only used through it.
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: see above; `this.future` stays where it is until `this` is dropped.
        let future = unsafe { Pin::new_unchecked(&mut this.future) };
        // The future goes first, so one that is ready when the deadline passes still wins.
        if let Poll::Ready(output) = future.poll(cx) {
            this.deadline.as_mut().disarm();
            return Poll::Ready(Ok(output));
        }
        match this.deadline.as_mut().poll_expired(cx) {
            Poll::Ready(()) => {
                this.deadline.as_mut().disarm();
                Poll::Ready(Err(DeadlineElapsed(())))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<D: GatotkacaDeadline, F> Drop for DeadlineTimeout<'_, D, F> {
    fn drop(&mut self) {
        self.deadline.as_mut().disarm();
    }
}

/// The error of [`GatotkacaDeadline::timeout`] when the deadline expires first. Converts to an [`io::Error`] of kind
/// `TimedOut`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadlineElapsed(());

impl fmt::Display for DeadlineElapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl std::error::Error for DeadlineElapsed {}

impl From<DeadlineElapsed> for io::Error {
    fn from(elapsed: DeadlineElapsed) -> Self {
        io::Error::new(io::ErrorKind::TimedOut, elapsed)
    }
}
