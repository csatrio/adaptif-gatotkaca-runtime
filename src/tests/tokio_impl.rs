//! A tokio implementation of every trait, to prove the interface maps onto a real executor.

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::runtime::{Handle, Runtime, RuntimeFlavor};
use tokio::task::coop::Unconstrained;
use tokio::task::futures::TaskLocalFuture;
use tokio::task::{AbortHandle, JoinError, JoinHandle, LocalKey};
use tokio::time::{Interval, MissedTickBehavior, Sleep, Timeout, error::Elapsed};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tokio_util::task::{LocalPoolHandle, TaskTracker};

use adaptif_gatotkaca_threadpool::BlockingExecutor;

use crate::cancellation::GatotkacaCancellationToken;
use crate::readiness::{GatotkacaReadiness, GatotkacaRegistration, RawSource};
use crate::runtime::{GatotkacaJoinHandle, GatotkacaRuntimeHandle, OwnedRuntime, ShutdownResult};
use crate::signals::{GatotkacaSignalListener, GatotkacaSignals, Signal};
use crate::task_local::GatotkacaTaskLocal;
use crate::timers::{GatotkacaDeadline, GatotkacaInterval, GatotkacaTimer, GatotkacaTimerTask};

/// State every handle shares, so shutdown can reach all spawned work.
struct Shared {
    closed: AtomicBool,
    shutdown: CancellationToken,
    tracker: TaskTracker,
    /// Threads for `spawn_local` and `spawn_local_on`, one per worker index, started on first use.
    local_pool: OnceLock<LocalPoolHandle>,
    /// The next pool thread `spawn_local` picks, round robin.
    next_local: AtomicUsize,
    /// Abort handles of local tasks, for shutdown to abort the ones still running: they run on the pool's own runtimes, which
    /// `shutdown_background` does not reach. Finished ones are pruned when the vector is full.
    local_tasks: Mutex<Vec<AbortHandle>>,
}

thread_local! {
    /// The worker index of a local pool thread, set by the first `spawn_local_on` that runs there.
    static LOCAL_WORKER: Cell<Option<usize>> = const { Cell::new(None) };
}

/// tokio shuts down by consuming its runtime, so the runtime sits in a lock that `shutdown` can take it out of.
pub struct TokioRuntime {
    runtime: RwLock<Option<Runtime>>,
    handle: TokioHandle,
}

impl OwnedRuntime for TokioRuntime {
    type Handle = TokioHandle;

    fn create() -> Self {
        let runtime = Runtime::new().expect("failed to build tokio runtime");
        let shared = Shared {
            closed: AtomicBool::new(false),
            shutdown: CancellationToken::new(),
            tracker: TaskTracker::new(),
            local_pool: OnceLock::new(),
            next_local: AtomicUsize::new(0),
            local_tasks: Mutex::new(Vec::new()),
        };
        let handle = TokioHandle { inner: runtime.handle().clone(), shared: Arc::new(shared) };
        Self { runtime: RwLock::new(Some(runtime)), handle }
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        let runtime = self.runtime.read().unwrap();
        // tokio itself panics if this is a worker thread.
        runtime.as_ref().expect("Gatotkaca runtime is shut down").block_on(future)
    }

    fn handle(&self) -> TokioHandle {
        self.handle.clone()
    }

    fn shutdown(&self, timeout: Option<Duration>) -> ShutdownResult {
        let Some(runtime) = self.runtime.write().unwrap().take() else {
            return ShutdownResult::AlreadyShutDown;
        };
        let shared = &self.handle.shared;
        shared.closed.store(true, Ordering::SeqCst);
        shared.shutdown.cancel();
        shared.tracker.close();

        let tracker = shared.tracker.clone();
        let finished = runtime.block_on(async move {
            match timeout {
                Some(limit) => tokio::time::timeout(limit, tracker.wait()).await.is_ok(),
                None => {
                    tracker.wait().await;
                    true
                }
            }
        });
        // Aborts every task still running: local tasks on the pool's runtimes first, then this runtime's.
        for task in shared.local_tasks.lock().unwrap().drain(..) {
            task.abort();
        }
        runtime.shutdown_background();
        if finished { ShutdownResult::Clean } else { ShutdownResult::TimedOut }
    }
}

/// A tokio handle plus the shared shutdown state.
#[derive(Clone)]
pub struct TokioHandle {
    inner: Handle,
    shared: Arc<Shared>,
}

impl TokioHandle {
    /// The tokio handle underneath, for the reference `net`.
    pub fn tokio(&self) -> &Handle {
        &self.inner
    }

    fn check_worker(&self, i: usize) {
        let count = GatotkacaRuntimeHandle::worker_count(self);
        assert!(i < count, "no worker {i}: the runtime has {count}");
    }
}

/// The blocking pool of the reference handle: tokio's `spawn_blocking`, behind the thread pool interface.
#[derive(Clone)]
pub struct TokioBlockingPool(TokioHandle);

impl BlockingExecutor for TokioBlockingPool {
    type Error = JoinError;
    type Handle<R: Send + 'static> = JoinHandle<R>;

    fn spawn<F, R>(&self, func: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        GatotkacaRuntimeHandle::spawn_blocking(&self.0, func)
    }

    // A tokio handle owns nothing: shutdown is the runtime's, so this is `false` on every handle.
    fn is_my_pool(&self) -> bool {
        false
    }

    fn is_shutdown(&self) -> bool {
        self.0.shared.closed.load(Ordering::SeqCst)
    }
}

impl GatotkacaRuntimeHandle for TokioHandle {
    type JoinError = JoinError;
    type JoinHandle<T: Send + 'static> = JoinHandle<T>;
    type Timer = TokioHandle;
    type Signals = TokioSignals;
    type CancellationToken = CancellationToken;
    type Readiness = TokioReadiness;
    type Unconstrained<F: Future> = Unconstrained<F>;
    type BlockingPool = TokioBlockingPool;

    fn blocking_pool(&self) -> TokioBlockingPool {
        TokioBlockingPool(self.clone())
    }

    fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        if self.shared.closed.load(Ordering::SeqCst) {
            return cancelled_task(&self.inner);
        }
        self.shared.tracker.spawn_on(future, &self.inner)
    }

    fn spawn_blocking<F, T>(&self, work: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        if self.shared.closed.load(Ordering::SeqCst) {
            return cancelled_task(&self.inner);
        }
        self.shared.tracker.spawn_blocking_on(work, &self.inner)
    }

    fn spawn_local<M, Fut>(&self, make: M) -> JoinHandle<Fut::Output>
    where
        M: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        // Round robin rather than tokio-util's least-burdened choice, so every local task knows its worker index.
        let i = self.shared.next_local.fetch_add(1, Ordering::Relaxed) % self.worker_count();
        self.spawn_local_on(i, make)
    }

    fn worker_count(&self) -> usize {
        self.inner.metrics().num_workers()
    }

    fn current_worker(&self) -> Option<usize> {
        // A local pool thread runs its own current-thread runtime, where tokio would report `Some(0)`.
        LOCAL_WORKER.get().or_else(tokio::runtime::worker_index)
    }

    fn spawn_on<F>(&self, i: usize, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        // tokio steals work between threads, so placement is only a hint: check the index, then spawn anywhere.
        self.check_worker(i);
        GatotkacaRuntimeHandle::spawn(self, future)
    }

    fn spawn_local_on<M, Fut>(&self, i: usize, make: M) -> JoinHandle<Fut::Output>
    where
        M: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        self.check_worker(i);
        if self.shared.closed.load(Ordering::SeqCst) {
            return cancelled_task(&self.inner);
        }
        let pool = self.shared.local_pool.get_or_init(|| LocalPoolHandle::new(self.worker_count()));
        // One task: tokio-util's, on the pool. Its join handle forwards panics and aborts the pinned future when aborted. The
        // tracker token, taken here before `make` can run, makes shutdown wait for the future; dropping the future (it finished
        // or was aborted) releases it.
        let token = self.shared.tracker.token();
        let make = move || {
            LOCAL_WORKER.set(Some(i));
            let future = make();
            async move {
                let _token = token;
                future.await
            }
        };
        let task = pool.spawn_pinned_by_idx(make, i);
        let mut tasks = self.shared.local_tasks.lock().unwrap();
        if tasks.len() == tasks.capacity() {
            tasks.retain(|task| !task.is_finished());
        }
        tasks.push(task.abort_handle());
        task
    }

    fn yield_now(&self) -> impl Future<Output = ()> + Send + 'static {
        tokio::task::yield_now()
    }

    fn consume_budget(&self) -> impl Future<Output = ()> + Send + 'static {
        tokio::task::consume_budget()
    }

    fn has_budget_remaining(&self) -> bool {
        tokio::task::coop::has_budget_remaining()
    }

    fn unconstrained<F: Future>(&self, future: F) -> Unconstrained<F> {
        tokio::task::unconstrained(future)
    }

    fn block_in_place<F, T>(&self, work: F) -> T
    where
        F: FnOnce() -> T,
    {
        // tokio can only free a multi-thread worker; on a current-thread or local runtime it would panic, so run in place.
        match Handle::try_current() {
            Ok(current) if current.runtime_flavor() != RuntimeFlavor::MultiThread => work(),
            _ => tokio::task::block_in_place(work),
        }
    }

    fn timer(&self) -> TokioHandle {
        self.clone()
    }

    fn signals(&self) -> TokioSignals {
        TokioSignals(self.inner.clone())
    }

    fn shutdown_token(&self) -> CancellationToken {
        self.shared.shutdown.child_token()
    }

    fn readiness(&self) -> TokioReadiness {
        TokioReadiness { inner: self.inner.clone(), shared: self.shared.clone() }
    }
}

/// A join handle for work refused after shutdown. The work itself is dropped unrun.
fn cancelled_task<T: Send + 'static>(handle: &Handle) -> JoinHandle<T> {
    let task = handle.spawn(std::future::pending::<T>());
    task.abort();
    task
}

impl<T: Send + 'static> GatotkacaJoinHandle for JoinHandle<T> {
    fn abort(&self) {
        JoinHandle::abort(self);
    }

    fn is_finished(&self) -> bool {
        JoinHandle::is_finished(self)
    }
}

// tokio timers find the runtime through thread-local context, so each constructor enters the handle first.
// That lets the timer work from any thread, not only from inside a task.
impl GatotkacaTimer for TokioHandle {
    type Sleep = Sleep;
    type Timeout<F: Future> = Timeout<F>;
    type Elapsed = Elapsed;
    type Interval = Interval;
    type TimerTask = TokioTimerTask;
    type Deadline = TokioDeadline;

    fn sleep(&self, duration: Duration) -> Sleep {
        let _ctx = self.inner.enter();
        tokio::time::sleep(duration)
    }

    fn sleep_until(&self, deadline: Instant) -> Sleep {
        let _ctx = self.inner.enter();
        tokio::time::sleep_until(deadline.into())
    }

    fn timeout<F: Future>(&self, duration: Duration, future: F) -> Timeout<F> {
        let _ctx = self.inner.enter();
        tokio::time::timeout(duration, future)
    }

    fn interval(&self, period: Duration) -> Interval {
        let _ctx = self.inner.enter();
        let mut ticks = tokio::time::interval(period);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        ticks
    }

    fn deadline(&self) -> TokioDeadline {
        // Disarmed, so the expiry is never looked at; 30 years keeps it clear of overflow, as tokio's own far future does.
        TokioDeadline { sleep: GatotkacaTimer::sleep(self, Duration::from_secs(86_400 * 365 * 30)), armed: false }
    }

    fn run_after<F>(&self, delay: Duration, callback: F) -> TokioTimerTask
    where
        F: FnOnce() + Send + 'static,
    {
        let sleep = GatotkacaTimer::sleep(self, delay);
        TokioTimerTask(Some(GatotkacaRuntimeHandle::spawn(self, async move {
            sleep.await;
            callback();
        })))
    }

    fn run_every<F>(&self, period: Duration, mut callback: F) -> TokioTimerTask
    where
        F: FnMut() + Send + 'static,
    {
        let mut ticks = GatotkacaTimer::interval(self, period);
        TokioTimerTask(Some(GatotkacaRuntimeHandle::spawn(self, async move {
            // The first tick is immediate; skip it so the first call is one period away.
            ticks.tick().await;
            loop {
                ticks.tick().await;
                callback();
            }
        })))
    }
}

impl GatotkacaInterval for Interval {
    async fn tick(&mut self) -> Instant {
        Interval::tick(self).await.into_std()
    }

    fn reset_at(&mut self, deadline: Instant) {
        Interval::reset_at(self, deadline.into());
    }

    fn period(&self) -> Duration {
        Interval::period(self)
    }
}

/// One tokio `Sleep`, reset on each arm, held inline: pinned with the deadline, so no allocation. Disarming is a store; the
/// sleep keeps its old expiry, and a wake-up from it while disarmed is spurious, which is allowed.
pub struct TokioDeadline {
    sleep: Sleep,
    armed: bool,
}

impl TokioDeadline {
    /// Pin projection: the sleep stays pinned, the flag does not need to be.
    fn project(self: Pin<&mut Self>) -> (Pin<&mut Sleep>, &mut bool) {
        // SAFETY: `sleep` is structurally pinned: `TokioDeadline` never moves it out, has no `Drop` impl, and is `!Unpin`
        // because `Sleep` is. `armed` is never pinned: it is a plain `bool`, handed out as `&mut bool` only.
        let this = unsafe { self.get_unchecked_mut() };
        // SAFETY: see above; `this.sleep` stays where it is for as long as `this` is pinned.
        (unsafe { Pin::new_unchecked(&mut this.sleep) }, &mut this.armed)
    }
}

impl GatotkacaDeadline for TokioDeadline {
    fn arm(self: Pin<&mut Self>, after: Duration) {
        self.arm_at(Instant::now() + after);
    }

    fn arm_at(self: Pin<&mut Self>, deadline: Instant) {
        let (sleep, armed) = self.project();
        sleep.reset(deadline.into());
        *armed = true;
    }

    fn disarm(self: Pin<&mut Self>) {
        *self.project().1 = false;
    }

    fn is_armed(&self) -> bool {
        self.armed
    }

    fn poll_expired(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let (sleep, armed) = self.project();
        if !*armed {
            return Poll::Pending;
        }
        sleep.poll(cx)
    }
}

/// Aborts its task on drop. `None` only after `detach`.
pub struct TokioTimerTask(Option<JoinHandle<()>>);

impl GatotkacaTimerTask for TokioTimerTask {
    fn cancel(&self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }

    fn is_finished(&self) -> bool {
        self.0.as_ref().is_none_or(JoinHandle::is_finished)
    }

    fn detach(mut self) {
        // Dropping a tokio JoinHandle detaches its task.
        self.0.take();
    }
}

impl Drop for TokioTimerTask {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl GatotkacaCancellationToken for CancellationToken {
    type Cancelled = WaitForCancellationFutureOwned;

    fn new() -> Self {
        CancellationToken::new()
    }

    fn cancel(&self) {
        CancellationToken::cancel(self);
    }

    fn is_cancelled(&self) -> bool {
        CancellationToken::is_cancelled(self)
    }

    fn cancelled(&self) -> WaitForCancellationFutureOwned {
        self.clone().cancelled_owned()
    }

    fn child_token(&self) -> Self {
        CancellationToken::child_token(self)
    }
}

/// Signals through tokio. Entering the handle lets `listen` work from any thread.
#[derive(Clone)]
pub struct TokioSignals(Handle);

impl GatotkacaSignals for TokioSignals {
    type Listener = TokioSignalListener;

    fn listen(&self, signal: Signal) -> io::Result<TokioSignalListener> {
        let _ctx = self.0.enter();
        #[cfg(unix)]
        {
            use tokio::signal::unix::SignalKind;
            let kind = match signal {
                Signal::Interrupt => SignalKind::interrupt(),
                Signal::Terminate => SignalKind::terminate(),
                Signal::Hangup => SignalKind::hangup(),
            };
            tokio::signal::unix::signal(kind).map(TokioSignalListener)
        }
        // The tests run on Unix; elsewhere only `ctrl_c` is wired up.
        #[cfg(not(unix))]
        {
            let _ = signal;
            Err(io::ErrorKind::Unsupported.into())
        }
    }

    fn ctrl_c(&self) -> impl Future<Output = io::Result<()>> + Send + 'static {
        tokio::signal::ctrl_c()
    }
}

/// One signal's deliveries.
pub struct TokioSignalListener(#[cfg(unix)] tokio::signal::unix::Signal, #[cfg(not(unix))] std::convert::Infallible);

impl GatotkacaSignalListener for TokioSignalListener {
    async fn recv(&mut self) -> Option<()> {
        #[cfg(unix)]
        {
            self.0.recv().await
        }
        #[cfg(not(unix))]
        {
            match self.0 {}
        }
    }
}

impl<T: 'static> GatotkacaTaskLocal for LocalKey<T> {
    type Value = T;
    type Scope<F: Future> = TaskLocalFuture<T, F>;

    fn scope<F: Future>(&'static self, value: T, future: F) -> TaskLocalFuture<T, F> {
        LocalKey::scope(self, value, future)
    }

    fn sync_scope<F, R>(&'static self, value: T, work: F) -> R
    where
        F: FnOnce() -> R,
    {
        LocalKey::sync_scope(self, value, work)
    }

    fn with<F, R>(&'static self, f: F) -> R
    where
        F: FnOnce(&T) -> R,
    {
        LocalKey::with(self, f)
    }

    fn try_with<F, R>(&'static self, f: F) -> Option<R>
    where
        F: FnOnce(&T) -> R,
    {
        LocalKey::try_with(self, f).ok()
    }
}

/// Readiness through tokio's reactor: `AsyncFd` on unix.
///
/// tokio (mio) polls edge-triggered and caches readiness per registration until it is cleared. Two details make that fit the
/// level contract of [`crate::readiness`]:
///
/// - waiting drops tokio's ready guard without clearing it, so readiness stays set until `clear_*`;
/// - clearing takes a guard first (it carries tokio's readiness tick), then asks the OS for the object's level with a
///   zero-timeout `poll(2)`, and clears only if the object is not ready. An edge processed after the guard was taken changes
///   the tick, and tokio then ignores the clear; an edge before it shows up in `poll(2)`. No wake-up is lost.
///
/// Windows has no `AsyncFd`, and mio cannot register a socket it does not own, so a Windows implementation needs its own poller
/// (for example one `WSAPoll` thread over the registered sockets, woken through a socket pair when the set changes). This
/// reference implementation returns `Unsupported` there.
#[derive(Clone)]
pub struct TokioReadiness {
    inner: Handle,
    shared: Arc<Shared>,
}

impl GatotkacaReadiness for TokioReadiness {
    type Registration = TokioRegistration;

    unsafe fn register(&self, source: RawSource) -> io::Result<TokioRegistration> {
        if self.shared.closed.load(Ordering::SeqCst) {
            return Err(io::Error::other("Gatotkaca runtime is shut down"));
        }
        #[cfg(unix)]
        {
            use tokio::io::Interest;
            use tokio::io::unix::AsyncFd;
            // `AsyncFd` finds the reactor through the thread's runtime context; entering lets `register` run on any thread.
            let _ctx = self.inner.enter();
            // SAFETY: the caller of `register` keeps `source` open, referring to the same file description, until the
            // registration (which owns this `AsyncFd`) is dropped; `BorrowedSource` always returns that same number.
            let fd = unsafe { AsyncFd::register_with_interest(BorrowedSource(source), Interest::READABLE | Interest::WRITABLE) }?;
            Ok(TokioRegistration { fd })
        }
        #[cfg(not(unix))]
        {
            let _ = (source, &self.inner);
            Err(io::ErrorKind::Unsupported.into())
        }
    }
}

/// A raw file descriptor the registration does not own: dropping it closes nothing.
#[cfg(unix)]
struct BorrowedSource(RawSource);

#[cfg(unix)]
impl std::os::fd::AsRawFd for BorrowedSource {
    fn as_raw_fd(&self) -> RawSource {
        self.0
    }
}

/// One registered descriptor. Dropping the `AsyncFd` deregisters it from the reactor and leaves the descriptor open.
#[cfg(unix)]
pub struct TokioRegistration {
    fd: tokio::io::unix::AsyncFd<BorrowedSource>,
}

#[cfg(unix)]
impl TokioRegistration {
    /// Clears one direction unless the descriptor is ready at the OS level right now (see [`TokioReadiness`]).
    fn clear(&self, read: bool) {
        use std::os::fd::AsRawFd;
        use std::task::{Context, Poll, Waker};
        let events = if read { libc::POLLIN } else { libc::POLLOUT };
        // Not ready in tokio's view: nothing to clear. The no-op waker is stored only in the slot `poll_*_ready` uses, never in
        // the waiter list that `readable` / `writable` use, so pending waits keep their wakers. `unconstrained` keeps tokio's
        // task budget from turning a ready poll into `Pending`.
        let mut clear = std::pin::pin!(tokio::task::unconstrained(std::future::poll_fn(|cx| {
            let ready = if read { self.fd.poll_read_ready(cx) } else { self.fd.poll_write_ready(cx) };
            if let Poll::Ready(Ok(mut guard)) = ready
                && !os_ready(self.fd.as_raw_fd(), events)
            {
                guard.clear_ready();
            }
            Poll::Ready(())
        })));
        let _ = clear.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    }
}

/// Whether `fd` reports any of `events` (or an error, hang-up or invalid descriptor) right now.
#[cfg(unix)]
fn os_ready(fd: RawSource, events: libc::c_short) -> bool {
    let mut entry = libc::pollfd { fd, events, revents: 0 };
    // SAFETY: `entry` is one valid, writable `pollfd`, and the count passed is 1. A zero timeout never blocks.
    let found = unsafe { libc::poll(&mut entry, 1, 0) };
    // On a poll failure (EINTR, ENOMEM) report ready: a spurious wake-up is allowed, a lost one is not.
    found != 0
}

#[cfg(unix)]
impl GatotkacaRegistration for TokioRegistration {
    async fn readable(&self) -> io::Result<()> {
        // The guard is dropped without `clear_ready`, so readiness stays set until `clear_readable`.
        self.fd.readable().await.map(drop)
    }

    async fn writable(&self) -> io::Result<()> {
        self.fd.writable().await.map(drop)
    }

    fn clear_readable(&self) {
        self.clear(true);
    }

    fn clear_writable(&self) {
        self.clear(false);
    }
}

/// No registrations exist where `register` is unsupported.
#[cfg(not(unix))]
pub struct TokioRegistration(std::convert::Infallible);

#[cfg(not(unix))]
impl GatotkacaRegistration for TokioRegistration {
    async fn readable(&self) -> io::Result<()> {
        match self.0 {}
    }

    async fn writable(&self) -> io::Result<()> {
        match self.0 {}
    }

    fn clear_readable(&self) {
        match self.0 {}
    }

    fn clear_writable(&self) {
        match self.0 {}
    }
}
