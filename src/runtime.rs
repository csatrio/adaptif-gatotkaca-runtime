//! Runtime traits: the stable interface over the executor running underneath gatotkaca.
//!
//! The traits are generic rather than object-safe. The executor is known at compile time, so calls go straight to it with no boxing
//! or dynamic dispatch. For a process-wide singleton, see [`declare_runtime!`](crate::declare_runtime).

use std::future::Future;
use std::time::Duration;

use adaptif_gatotkaca_threadpool::BlockingExecutor;

use crate::cancellation::GatotkacaCancellationToken;
use crate::readiness::GatotkacaReadiness;
use crate::signals::GatotkacaSignals;
use crate::timers::GatotkacaTimer;

/// A runtime implementation that can be owned and created.
pub trait OwnedRuntime: Sized + Send + Sync + 'static {
    /// The handle type this runtime hands out.
    type Handle: GatotkacaRuntimeHandle;

    /// Creates a runtime with the implementation's defaults, ready to run work.
    ///
    /// Implementations that need configuration offer their own constructors; anything built that way installs the same.
    fn create() -> Self;

    /// Drives `future` to completion on the calling thread, blocking until it resolves.
    ///
    /// Call it from outside the runtime, such as `main` or a foreign host thread. Calling it from a runtime worker would block
    /// the worker on itself, so implementations should panic there instead of deadlocking. Inside a task, use
    /// [`GatotkacaRuntimeHandle::block_in_place`] for blocking work.
    fn block_on<F: Future>(&self, future: F) -> F::Output;

    /// A handle to this runtime. Handles are cheap to clone and can move into spawned work.
    fn handle(&self) -> Self::Handle;

    /// Shuts the runtime down gracefully, then forcibly.
    ///
    /// In order: stop accepting new work (later spawns are cancelled), cancel the
    /// [shutdown token](GatotkacaRuntimeHandle::shutdown_token) so tasks can flush, wait up to `timeout` for spawned tasks to
    /// finish (`None` waits forever), then abort whatever is left. Blocking work that has started cannot be aborted and may
    /// outlive the call.
    ///
    /// Call it from outside the runtime, like [`block_on`](Self::block_on). Later calls return
    /// [`ShutdownResult::AlreadyShutDown`].
    fn shutdown(&self, timeout: Option<Duration>) -> ShutdownResult;
}

/// The outcome of [`OwnedRuntime::shutdown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShutdownResult {
    /// Every spawned task finished within the timeout.
    Clean,
    /// The timeout passed first; the remaining tasks were aborted.
    TimedOut,
    /// The runtime was already shut down.
    AlreadyShutDown,
}

/// The Gatotkaca runtime, wrapping a concrete executor.
pub struct GatotkacaRuntime<R: OwnedRuntime> {
    /// The executor that runs the work.
    pub runtime: R,
}

impl<R: OwnedRuntime> GatotkacaRuntime<R> {
    /// Wraps `runtime`.
    pub fn new(runtime: R) -> Self {
        Self { runtime }
    }

    /// Blocks the calling thread until `future` resolves, then returns its output. See [`OwnedRuntime::block_on`].
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.runtime.block_on(future)
    }

    /// Returns a handle to the underlying runtime.
    pub fn handle(&self) -> R::Handle {
        self.runtime.handle()
    }

    /// Shuts the runtime down. See [`OwnedRuntime::shutdown`].
    pub fn shutdown(&self, timeout: Option<Duration>) -> ShutdownResult {
        self.runtime.shutdown(timeout)
    }
}

/// A handle to the Gatotkaca runtime, handed out by [`OwnedRuntime::handle`].
pub trait GatotkacaRuntimeHandle: Clone + Send + Sync + 'static {
    /// The error a join handle yields when its task panics or is cancelled.
    type JoinError: std::error::Error + Send + Sync + 'static;

    /// Resolves to the output of spawned work.
    type JoinHandle<T: Send + 'static>: GatotkacaJoinHandle + Future<Output = Result<T, Self::JoinError>>;

    /// The timer this runtime hands out.
    type Timer: GatotkacaTimer;

    /// The signal source this runtime hands out.
    type Signals: GatotkacaSignals;

    /// The cancellation token this runtime uses.
    type CancellationToken: GatotkacaCancellationToken;

    /// The readiness source this runtime hands out.
    type Readiness: GatotkacaReadiness;

    /// The future returned by [`unconstrained`](Self::unconstrained). It is `Send` when `F` is, for a concrete handle.
    type Unconstrained<F: Future>: Future<Output = F::Output>;

    /// The blocking pool this runtime hands out, through the thread pool interface of `adaptif-gatotkaca-threadpool`
    /// ([`blocking_pool`](Self::blocking_pool)).
    type BlockingPool: BlockingExecutor + Clone + Send + Sync + 'static;

    /// Spawns `future` on the underlying runtime.
    fn spawn<F>(&self, future: F) -> Self::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static;

    /// Runs `work` on the underlying runtime's blocking pool.
    fn spawn_blocking<F, T>(&self, work: F) -> Self::JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static;

    /// The runtime's blocking pool, as the thread pool interface ([`BlockingExecutor`]). Code written against that interface runs
    /// its blocking work on this runtime, and the implementation may share its own pool or adapt its `spawn_blocking`.
    ///
    /// Its `spawn` is [`spawn_blocking`](Self::spawn_blocking): the work is tracked by [`shutdown`](OwnedRuntime::shutdown), and
    /// work spawned after shutdown has begun is cancelled before it runs. `spawn_mandatory` is where an implementation may promise
    /// more: work still queued at shutdown runs instead of being cancelled. `is_my_pool` is `false`, since every handle shares the
    /// pool and only the runtime's shutdown ends it. `is_shutdown` follows [`shutdown`](OwnedRuntime::shutdown). The handle is
    /// cheap to take: it is a clone of the implementation's pool, or of its handle.
    fn blocking_pool(&self) -> Self::BlockingPool;

    /// Spawns a future that is not `Send`, pinned to one thread for its whole life.
    ///
    /// `make` is `Send`: the handle forwards it to a thread of the implementation's choosing (a local worker, or a core of a
    /// thread-per-core executor), and `make` runs there to build the future. The future is then polled and dropped only on that
    /// thread, so it may hold `Rc`, `RefCell` and other thread-bound state. Only the output crosses back.
    ///
    /// Works from any thread, inside or outside the runtime. Everything else matches [`spawn`](Self::spawn): a panic in `make` or
    /// the future becomes a join error, dropping the join handle detaches, `abort` cancels, and
    /// [`shutdown`](OwnedRuntime::shutdown) waits for and then aborts local tasks like any other. After shutdown begins the join
    /// handle resolves to a cancellation error and `make` never runs.
    fn spawn_local<M, Fut>(&self, make: M) -> Self::JoinHandle<Fut::Output>
    where
        M: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static;

    /// The number of workers, so the valid indices of [`spawn_on`](Self::spawn_on) and
    /// [`spawn_local_on`](Self::spawn_local_on) are `0..worker_count()`. At least 1, and fixed for the runtime's life.
    ///
    /// On a thread-per-core executor a worker is a core with its own ring or reactor; on a work-stealing pool it is one of its
    /// threads.
    fn worker_count(&self) -> usize;

    /// The index of the worker the caller runs on, or `None` outside this runtime's workers (a host thread in
    /// [`block_on`](OwnedRuntime::block_on), the blocking pool).
    ///
    /// Inside [`spawn_local_on(i, ..)`](Self::spawn_local_on) work it is `Some(i)`. Elsewhere it may change across an
    /// `.await` on an executor that moves tasks between threads.
    fn current_worker(&self) -> Option<usize>;

    /// Spawns `future` with a preference for worker `i`. Everything else is as for [`spawn`](Self::spawn).
    ///
    /// A **hint**: a thread-per-core executor runs the future on worker `i` for its whole life; an executor without placement
    /// (a work-stealing pool) may run it anywhere. For work that must stay on one worker, use
    /// [`spawn_local_on`](Self::spawn_local_on). A typical use is one listener per worker:
    /// [`ListenOptions::reuse_port`](crate::net::ListenOptions::reuse_port) on every `i` in `0..worker_count()`.
    ///
    /// # Panics
    ///
    /// Panics if `i >= worker_count()`.
    fn spawn_on<F>(&self, i: usize, future: F) -> Self::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static;

    /// Spawns a future that is not `Send` on worker `i`, exactly: `make` runs there to build it, and the future is polled and
    /// dropped only there. Every call with the same `i` lands on the same thread, and different indices on different threads,
    /// so per-worker state (a thread-local cache, a listener) set up by one call is seen by the next. Everything else is as for
    /// [`spawn_local`](Self::spawn_local).
    ///
    /// # Panics
    ///
    /// Panics if `i >= worker_count()`.
    fn spawn_local_on<M, Fut>(&self, i: usize, make: M) -> Self::JoinHandle<Fut::Output>
    where
        M: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static;

    /// Yields once to the scheduler, letting other tasks run before this one continues.
    fn yield_now(&self) -> impl Future<Output = ()> + Send + 'static;

    /// Takes one unit of the current task's cooperative budget, yielding to the scheduler first if it is used up.
    ///
    /// Executors give each task poll a budget of operations so one busy task cannot starve the others on its worker; their
    /// own I/O and timers draw from it. Call this in a loop that does work the executor does not see (CPU work, or polling
    /// something already ready) to take part. Where there is no budget (outside a task, or an executor without one) it
    /// completes at once.
    fn consume_budget(&self) -> impl Future<Output = ()> + Send + 'static;

    /// Whether the current task has budget left. `true` where there is no budget. A combinator can use it to tell whether
    /// its inner future, rather than itself, used the budget up.
    fn has_budget_remaining(&self) -> bool;

    /// Runs `future` without the cooperative budget: its operations never yield to the scheduler because the budget ran out.
    /// For short sections that must not be preempted; a long one starves the other tasks on its worker.
    fn unconstrained<F: Future>(&self, future: F) -> Self::Unconstrained<F>;

    /// Runs blocking `work` inside a task without stalling the other tasks on this worker.
    ///
    /// Use it in place of [`OwnedRuntime::block_on`] when already inside the runtime. How the worker is freed is up to the
    /// implementation; one that cannot free it, such as a [local](Self::spawn_local) worker, runs `work` in place. It must not
    /// panic in either case.
    fn block_in_place<F, T>(&self, work: F) -> T
    where
        F: FnOnce() -> T;

    /// A timer bound to this runtime.
    fn timer(&self) -> Self::Timer;

    /// The signal source for this runtime.
    fn signals(&self) -> Self::Signals;

    /// The readiness source for this runtime: registers OS objects (file descriptors on unix, sockets on Windows) with its
    /// poller. See [`readiness`](crate::readiness) for the contract.
    fn readiness(&self) -> Self::Readiness;

    /// A token cancelled when [`OwnedRuntime::shutdown`] begins, so tasks can flush and exit. Each call returns a child of the
    /// runtime's token, so cancelling it does not affect the runtime.
    fn shutdown_token(&self) -> Self::CancellationToken;
}

/// Control over a spawned task, from [`GatotkacaRuntimeHandle::spawn`], [`GatotkacaRuntimeHandle::spawn_on`],
/// [`GatotkacaRuntimeHandle::spawn_local`], [`GatotkacaRuntimeHandle::spawn_local_on`] or
/// [`GatotkacaRuntimeHandle::spawn_blocking`].
///
/// Dropping it detaches the task; it does not cancel it.
pub trait GatotkacaJoinHandle: Send + 'static {
    /// Cancels the task. Its join handle then resolves to a cancellation error. Blocking work that has started cannot be
    /// aborted and runs to completion.
    fn abort(&self);

    /// Whether the task has ended, by finishing, being aborted or panicking.
    fn is_finished(&self) -> bool;
}
