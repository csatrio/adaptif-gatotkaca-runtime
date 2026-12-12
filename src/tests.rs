//! Tests for every trait and the singleton macro, run against the tokio implementation in `tokio_impl`.

mod fs_impl;
mod net_impl;
mod tokio_impl;

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use adaptif_gatotkaca_threadpool::BlockingExecutor;

use crate::bytes::Bytes;
use crate::cancellation::GatotkacaCancellationToken;
use crate::runtime::{GatotkacaJoinHandle, GatotkacaRuntime, GatotkacaRuntimeHandle, OwnedRuntime, ShutdownResult};
#[cfg(unix)]
use crate::signals::{GatotkacaSignalListener, GatotkacaSignals, Signal};
use crate::task_local::GatotkacaTaskLocal;
use crate::timers::{GatotkacaInterval, GatotkacaTimer, GatotkacaTimerTask};
use tokio_impl::TokioRuntime;

fn runtime() -> GatotkacaRuntime<TokioRuntime> {
    GatotkacaRuntime::new(TokioRuntime::create())
}

#[test]
fn block_on_returns_output() {
    assert_eq!(runtime().block_on(async { 21 * 2 }), 42);
}

#[test]
fn block_on_waits_for_pending_future() {
    let rt = runtime();
    let value = rt.block_on(async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        "done"
    });
    assert_eq!(value, "done");
}

#[test]
fn handle_spawns_future() {
    let rt = runtime();
    let handle = rt.handle();
    let task = GatotkacaRuntimeHandle::spawn(&handle, async { 42 });
    assert_eq!(rt.block_on(task).unwrap(), 42);
}

#[test]
fn handle_spawns_blocking_work() {
    let rt = runtime();
    let handle = rt.handle();
    let task = GatotkacaRuntimeHandle::spawn_blocking(&handle, || "ran");
    assert_eq!(rt.block_on(task).unwrap(), "ran");
}

/// Generic over the thread pool interface, as code written against it is.
fn spawn_on_pool<E: BlockingExecutor, R: Send + 'static>(pool: &E, work: impl FnOnce() -> R + Send + 'static) -> E::Handle<R> {
    pool.spawn(work)
}

#[test]
fn blocking_pool_runs_work_through_the_thread_pool_interface() {
    let rt = runtime();
    let pool = rt.handle().blocking_pool();
    assert_eq!(rt.block_on(spawn_on_pool(&pool, || 21 * 2)).unwrap(), 42);
}

#[test]
fn blocking_pool_follows_shutdown() {
    let rt = runtime();
    let pool = rt.handle().blocking_pool();
    assert!(!pool.is_shutdown());
    assert!(!pool.is_my_pool());
    assert_eq!(rt.shutdown(None), ShutdownResult::Clean);
    assert!(pool.is_shutdown());
    // Refused after shutdown: the work never runs, and the handle resolves to an error.
    let ran = Arc::new(AtomicBool::new(false));
    let seen = ran.clone();
    let task = pool.spawn(move || seen.store(true, Ordering::SeqCst));
    let other = tokio::runtime::Runtime::new().unwrap();
    assert!(other.block_on(task).is_err());
    assert!(!ran.load(Ordering::SeqCst));
}

#[test]
fn join_handle_reports_panic() {
    let rt = runtime();
    let handle = rt.handle();
    let task = GatotkacaRuntimeHandle::spawn(&handle, async { panic!("boom") });
    assert!(rt.block_on(task).unwrap_err().is_panic());
}

#[test]
fn sleep_waits_for_duration() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let start = Instant::now();
    rt.block_on(timer.sleep(Duration::from_millis(20)));
    assert!(start.elapsed() >= Duration::from_millis(20));
}

#[test]
fn sleep_until_waits_for_deadline() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let deadline = Instant::now() + Duration::from_millis(20);
    rt.block_on(timer.sleep_until(deadline));
    assert!(Instant::now() >= deadline);
}

#[test]
fn yield_now_lets_other_task_run() {
    let rt = runtime();
    let handle = rt.handle();
    let ran = rt.block_on(async {
        // A local set pins both tasks to this thread, so the other task can only run if we yield.
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let flag = Arc::new(AtomicUsize::new(0));
                let seen = flag.clone();
                tokio::task::spawn_local(async move { seen.store(1, Ordering::SeqCst) });
                handle.yield_now().await;
                flag.load(Ordering::SeqCst)
            })
            .await
    });
    assert_eq!(ran, 1);
}

#[test]
fn timeout_returns_output_when_in_time() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let result = rt.block_on(timer.timeout(Duration::from_secs(5), async { 3 }));
    assert_eq!(result.unwrap(), 3);
}

#[test]
fn timeout_elapses_when_too_slow() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let slow = timer.sleep(Duration::from_secs(5));
    assert!(rt.block_on(timer.timeout(Duration::from_millis(10), slow)).is_err());
}

#[test]
fn interval_ticks_at_period() {
    let rt = runtime();
    let mut ticks = rt.handle().timer().interval(Duration::from_millis(10));
    assert_eq!(ticks.period(), Duration::from_millis(10));
    let start = Instant::now();
    rt.block_on(async {
        for _ in 0..3 {
            GatotkacaInterval::tick(&mut ticks).await;
        }
    });
    // Three ticks, the first immediate.
    assert!(start.elapsed() >= Duration::from_millis(20));
}

#[test]
fn run_after_calls_once() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let task = timer.run_after(Duration::from_millis(10), move || {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    rt.block_on(timer.sleep(Duration::from_millis(50)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(GatotkacaTimerTask::is_finished(&task));
}

#[test]
fn run_after_cancelled_never_calls() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let task = timer.run_after(Duration::from_millis(20), move || {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    task.cancel();
    rt.block_on(timer.sleep(Duration::from_millis(50)));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn run_every_repeats_until_cancelled() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let task = timer.run_every(Duration::from_millis(10), move || {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    rt.block_on(timer.sleep(Duration::from_millis(55)));
    task.cancel();
    rt.block_on(timer.sleep(Duration::from_millis(20)));
    let after_cancel = calls.load(Ordering::SeqCst);
    assert!(after_cancel >= 2, "expected repeated calls, got {after_cancel}");
    assert!(GatotkacaTimerTask::is_finished(&task));

    rt.block_on(timer.sleep(Duration::from_millis(30)));
    assert_eq!(calls.load(Ordering::SeqCst), after_cancel);
}

#[test]
fn timer_task_cancels_on_drop() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    drop(timer.run_every(Duration::from_millis(10), move || {
        counter.fetch_add(1, Ordering::SeqCst);
    }));
    rt.block_on(timer.sleep(Duration::from_millis(40)));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn timer_task_detach_keeps_running() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    timer
        .run_after(Duration::from_millis(10), move || {
            counter.fetch_add(1, Ordering::SeqCst);
        })
        .detach();
    rt.block_on(timer.sleep(Duration::from_millis(40)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn interval_skips_missed_ticks() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let mut ticks = timer.interval(Duration::from_millis(50));
    let fast_ticks = rt.block_on(async {
        GatotkacaInterval::tick(&mut ticks).await;
        // Stall for several periods, then count ticks that are already due. A zero timeout still polls the tick once.
        std::thread::sleep(Duration::from_millis(260));
        let mut ready = 0;
        while timer.timeout(Duration::ZERO, GatotkacaInterval::tick(&mut ticks)).await.is_ok() {
            ready += 1;
        }
        ready
    });
    // Burst would fire ~5 catch-up ticks at once. Skip fires one; the period is long enough that a slow, loaded machine sees
    // at most one more on schedule.
    assert!(fast_ticks <= 2, "expected missed ticks to be skipped, got {fast_ticks} ready");
}

#[test]
fn join_handle_abort_cancels_task() {
    let rt = runtime();
    let task = rt.handle().spawn(std::future::pending::<()>());
    GatotkacaJoinHandle::abort(&task);
    assert!(rt.block_on(task).unwrap_err().is_cancelled());
}

#[test]
fn join_handle_reports_finished() {
    let rt = runtime();
    let handle = rt.handle();
    let task = handle.spawn(async { 1 });
    rt.block_on(handle.timer().sleep(Duration::from_millis(20)));
    assert!(GatotkacaJoinHandle::is_finished(&task));
}

#[test]
fn block_in_place_runs_inside_task() {
    let rt = runtime();
    let handle = rt.handle();
    let inner = handle.clone();
    let task = handle.spawn(async move { inner.block_in_place(|| 5) });
    assert_eq!(rt.block_on(task).unwrap(), 5);
}

#[test]
fn shutdown_is_clean_when_tasks_flush() {
    let rt = runtime();
    let handle = rt.handle();
    let flushed = Arc::new(AtomicBool::new(false));
    let seen = flushed.clone();
    let token = handle.shutdown_token();
    handle.spawn(async move {
        token.cancelled().await;
        seen.store(true, Ordering::SeqCst);
    });
    assert_eq!(rt.shutdown(Some(Duration::from_secs(5))), ShutdownResult::Clean);
    assert!(flushed.load(Ordering::SeqCst));
    assert_eq!(rt.shutdown(None), ShutdownResult::AlreadyShutDown);
}

#[test]
fn shutdown_times_out_and_aborts_stuck_tasks() {
    let rt = runtime();
    rt.handle().spawn(std::future::pending::<()>());
    assert_eq!(rt.shutdown(Some(Duration::from_millis(20))), ShutdownResult::TimedOut);
}

#[test]
fn spawn_after_shutdown_is_cancelled() {
    let rt = runtime();
    let handle = rt.handle();
    rt.shutdown(None);
    let task = handle.spawn(async { 1 });
    // The Gatotkaca runtime is gone, so a throwaway one polls the join handle.
    let other = tokio::runtime::Runtime::new().unwrap();
    assert!(other.block_on(task).unwrap_err().is_cancelled());
}

/// Sets its flag when dropped, to see that a local future was dropped rather than leaked.
struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn spawn_local_runs_non_send_future() {
    let rt = runtime();
    let handle = rt.handle();
    let timer = handle.timer();
    let task = handle.spawn_local(move || async move {
        // `Rc` is not `Send`; holding it across an await is what spawn_local allows.
        let shared = std::rc::Rc::new(std::cell::Cell::new(20));
        timer.sleep(Duration::from_millis(10)).await;
        shared.set(shared.get() + 1);
        shared.get() * 2
    });
    assert_eq!(rt.block_on(task).unwrap(), 42);
}

#[test]
fn spawn_local_stays_on_one_thread() {
    let rt = runtime();
    let handle = rt.handle();
    let timer = handle.timer();
    let task = handle.spawn_local(move || {
        let built_on = std::thread::current().id();
        async move {
            let first_poll = std::thread::current().id();
            for _ in 0..3 {
                timer.sleep(Duration::from_millis(5)).await;
                assert_eq!(std::thread::current().id(), first_poll);
            }
            (built_on, first_poll)
        }
    });
    let (built_on, polled_on) = rt.block_on(task).unwrap();
    assert_eq!(built_on, polled_on);
}

#[test]
fn spawn_local_from_inside_a_task() {
    let rt = runtime();
    let handle = rt.handle();
    let inner = handle.clone();
    let task = handle.spawn(async move {
        let local = inner.spawn_local(|| {
            let value = std::rc::Rc::new(7);
            async move { *value }
        });
        local.await
    });
    assert_eq!(rt.block_on(task).unwrap().unwrap(), 7);
}

#[test]
fn spawn_local_reports_panic() {
    let rt = runtime();
    let task = rt.handle().spawn_local(|| async { panic!("boom") });
    assert!(rt.block_on(task).unwrap_err().is_panic());
}

#[test]
fn spawn_local_abort_cancels_and_drops_future() {
    let rt = runtime();
    let handle = rt.handle();
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = dropped.clone();
    let task = handle.spawn_local(move || async move {
        let _guard = DropFlag(flag);
        std::future::pending::<()>().await
    });
    rt.block_on(handle.timer().sleep(Duration::from_millis(20)));
    GatotkacaJoinHandle::abort(&task);
    assert!(rt.block_on(task).unwrap_err().is_cancelled());
    // The pinned future is dropped on its own thread, a little after the abort.
    rt.block_on(handle.timer().sleep(Duration::from_millis(100)));
    assert!(dropped.load(Ordering::SeqCst));
}

#[test]
fn spawn_local_after_shutdown_is_cancelled() {
    let rt = runtime();
    let handle = rt.handle();
    rt.shutdown(None);
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    let task = handle.spawn_local(move || {
        flag.store(true, Ordering::SeqCst);
        async { 1 }
    });
    let other = tokio::runtime::Runtime::new().unwrap();
    assert!(other.block_on(task).unwrap_err().is_cancelled());
    assert!(!ran.load(Ordering::SeqCst));
}

#[test]
fn shutdown_waits_for_local_tasks() {
    let rt = runtime();
    let handle = rt.handle();
    let flushed = Arc::new(AtomicBool::new(false));
    let seen = flushed.clone();
    let token = handle.shutdown_token();
    let timer = handle.timer();
    handle.spawn_local(move || async move {
        token.cancelled().await;
        // Still flushing after the token fires; shutdown must wait for this.
        timer.sleep(Duration::from_millis(50)).await;
        seen.store(true, Ordering::SeqCst);
    });
    assert_eq!(rt.shutdown(Some(Duration::from_secs(5))), ShutdownResult::Clean);
    assert!(flushed.load(Ordering::SeqCst));
}

#[test]
fn shutdown_aborts_stuck_local_tasks() {
    let rt = runtime();
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = dropped.clone();
    rt.handle().spawn_local(move || async move {
        let _guard = DropFlag(flag);
        std::future::pending::<()>().await
    });
    assert_eq!(rt.shutdown(Some(Duration::from_millis(50))), ShutdownResult::TimedOut);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !dropped.load(Ordering::SeqCst) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(dropped.load(Ordering::SeqCst), "stuck local task was not aborted");
}

#[test]
fn block_in_place_runs_inside_local_task() {
    let rt = runtime();
    let handle = rt.handle();
    let inner = handle.clone();
    let task = handle.spawn_local(move || async move { inner.block_in_place(|| 5) });
    assert_eq!(rt.block_on(task).unwrap(), 5);
}

#[test]
fn shutdown_token_child_does_not_cancel_runtime() {
    let rt = runtime();
    let handle = rt.handle();
    handle.shutdown_token().cancel();
    assert!(!handle.shutdown_token().is_cancelled());
}

fn exercise_token<C: GatotkacaCancellationToken>(rt: &GatotkacaRuntime<TokioRuntime>) {
    let parent = C::new();
    let child = parent.child_token();
    child.cancel();
    assert!(child.is_cancelled());
    assert!(!parent.is_cancelled());

    let other_child = parent.child_token();
    let waiting = other_child.cancelled();
    parent.cancel();
    assert!(other_child.is_cancelled());
    rt.block_on(waiting);
}

#[test]
fn cancellation_token_propagates_to_children() {
    exercise_token::<tokio_util::sync::CancellationToken>(&runtime());
}

#[cfg(unix)]
#[test]
fn signal_listener_receives_hangup() {
    let rt = runtime();
    let handle = rt.handle();
    let mut listener = handle.signals().listen(Signal::Hangup).unwrap();
    let status = std::process::Command::new("kill").args(["-HUP", &std::process::id().to_string()]).status().unwrap();
    assert!(status.success());
    let got = rt.block_on(handle.timer().timeout(Duration::from_secs(5), listener.recv()));
    assert_eq!(got.unwrap(), Some(()));
}

tokio::task_local! {
    static REQUEST_ID: u32;
}

fn read_local<K: GatotkacaTaskLocal<Value = u32>>(key: &'static K) -> Option<u32> {
    key.try_with(|id| *id)
}

fn scoped<K: GatotkacaTaskLocal<Value = u32>>(key: &'static K, value: u32) -> K::Scope<impl Future<Output = Option<u32>>> {
    key.scope(value, async move { read_local(key) })
}

#[test]
fn task_local_visible_only_in_scope() {
    let rt = runtime();
    assert_eq!(rt.block_on(scoped(&REQUEST_ID, 7)), Some(7));
    assert_eq!(read_local(&REQUEST_ID), None);
    assert_eq!(GatotkacaTaskLocal::sync_scope(&REQUEST_ID, 9, || GatotkacaTaskLocal::with(&REQUEST_ID, |id| *id)), 9);
}

#[test]
fn run_every_stops_after_callback_panics() {
    let rt = runtime();
    let timer = rt.handle().timer();
    let task = timer.run_every(Duration::from_millis(5), || panic!("callback failed"));
    rt.block_on(timer.sleep(Duration::from_millis(40)));
    assert!(GatotkacaTimerTask::is_finished(&task));
    // The runtime still runs work.
    assert_eq!(rt.block_on(rt.handle().spawn(async { 2 })).unwrap(), 2);
}

// Each singleton test gets its own module, and so its own static, because tests run in parallel.
mod installed {
    use super::tokio_impl::TokioRuntime;
    use crate::runtime::{GatotkacaRuntimeHandle, OwnedRuntime};

    crate::declare_runtime!(TokioRuntime);

    #[test]
    fn install_then_get_returns_same_runtime() {
        let first = install(TokioRuntime::create());
        let second = install(TokioRuntime::create());
        assert!(std::ptr::eq(first, second));
        assert!(std::ptr::eq(first, get()));
        assert!(try_get().is_some());

        let task = GatotkacaRuntimeHandle::spawn(&get().handle(), async { 7 });
        assert_eq!(get().block_on(task).unwrap(), 7);
    }
}

mod missing {
    use super::tokio_impl::TokioRuntime;

    crate::declare_runtime!(TokioRuntime);

    #[test]
    fn try_get_is_none_before_install() {
        assert!(try_get().is_none());
    }

    #[test]
    #[should_panic(expected = "not installed")]
    fn get_panics_before_install() {
        get();
    }
}

// Readiness on unix descriptors: pipes and unix socket pairs, registered from outside any task.
#[cfg(unix)]
mod readiness {
    use std::io::{self, Read, Write};
    use std::os::fd::{AsRawFd, RawFd};
    use std::os::unix::net::UnixStream;
    use std::time::Duration;

    use super::runtime;
    use super::tokio_impl::{TokioRegistration, TokioRuntime};
    use crate::readiness::{GatotkacaReadiness, GatotkacaRegistration};
    use crate::runtime::{GatotkacaRuntime, GatotkacaRuntimeHandle};

    /// Long enough that a wait which should stay pending would have resolved by then.
    const QUIET: Duration = Duration::from_millis(50);
    /// Generous bound for a wait that should resolve.
    const SOON: Duration = Duration::from_secs(5);

    /// Registers `fd`. Every caller keeps the descriptor open until the registration is dropped.
    fn register(rt: &GatotkacaRuntime<TokioRuntime>, fd: &impl AsRawFd) -> TokioRegistration {
        // SAFETY: each test drops the registration before the descriptor it borrows.
        unsafe { rt.handle().readiness().register(fd.as_raw_fd()) }.expect("register")
    }

    fn set_nonblocking(fd: RawFd) {
        // SAFETY: `fd` is an open descriptor owned by the calling test; F_GETFL / F_SETFL only change its status flags.
        unsafe {
            let flags = libc::fcntl(fd, libc::F_GETFL);
            assert!(flags >= 0, "F_GETFL: {}", io::Error::last_os_error());
            assert!(libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) >= 0, "F_SETFL: {}", io::Error::last_os_error());
        }
    }

    /// A pipe with both ends non-blocking.
    fn pipe() -> (io::PipeReader, io::PipeWriter) {
        let (reader, writer) = io::pipe().unwrap();
        set_nonblocking(reader.as_raw_fd());
        set_nonblocking(writer.as_raw_fd());
        (reader, writer)
    }

    fn resolves(rt: &GatotkacaRuntime<TokioRuntime>, wait: impl Future<Output = io::Result<()>>, within: Duration) -> bool {
        match rt.block_on(async { tokio::time::timeout(within, wait).await }) {
            Ok(result) => {
                result.expect("readiness error");
                true
            }
            Err(_elapsed) => false,
        }
    }

    /// Checks that a cleared direction stays pending for `QUIET`. The contract allows spurious wake-ups (a poller can deliver
    /// an event queued before the clear), so a wait that resolves anyway is accepted only if `attempt` (the caller's
    /// non-blocking operation) still returns `WouldBlock`; the test then clears and waits again, as a real caller would.
    fn stays_pending(
        rt: &GatotkacaRuntime<TokioRuntime>,
        registration: &TokioRegistration,
        read: bool,
        mut attempt: impl FnMut() -> io::Result<usize>,
    ) -> bool {
        for _ in 0..5 {
            let woke = if read { resolves(rt, registration.readable(), QUIET) } else { resolves(rt, registration.writable(), QUIET) };
            if !woke {
                return true;
            }
            match attempt() {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                other => panic!("woke with the object ready: {other:?}"),
            }
            if read { registration.clear_readable() } else { registration.clear_writable() }
        }
        false
    }

    /// Reads until `WouldBlock`; returns how many bytes came out.
    fn drain(mut reader: impl Read) -> usize {
        let mut buf = [0u8; 4096];
        let mut total = 0;
        loop {
            match reader.read(&mut buf) {
                Ok(0) => return total,
                Ok(n) => total += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return total,
                Err(e) => panic!("read: {e}"),
            }
        }
    }

    #[test]
    fn readable_resolves_after_a_write() {
        let rt = runtime();
        let (reader, mut writer) = pipe();
        let registration = register(&rt, &reader);
        assert!(!resolves(&rt, registration.readable(), QUIET), "an empty pipe is not readable");

        writer.write_all(b"x").unwrap();
        assert!(resolves(&rt, registration.readable(), SOON));
        drop(registration);
    }

    #[test]
    fn readable_stays_set_until_cleared() {
        let rt = runtime();
        let (reader, mut writer) = pipe();
        let registration = register(&rt, &reader);
        writer.write_all(b"x").unwrap();
        assert!(resolves(&rt, registration.readable(), SOON));

        // Consuming the data does not clear readiness: waiting resolves at once until `clear_readable`.
        assert_eq!(drain(&reader), 1);
        for _ in 0..3 {
            assert!(resolves(&rt, registration.readable(), QUIET));
        }

        // After `WouldBlock`, clearing makes the next wait pend until more data arrives.
        registration.clear_readable();
        assert!(stays_pending(&rt, &registration, true, || (&reader).read(&mut [0u8; 1])));
        writer.write_all(b"y").unwrap();
        assert!(resolves(&rt, registration.readable(), SOON));
        drop(registration);
    }

    #[test]
    fn clearing_keeps_readiness_while_data_remains() {
        let rt = runtime();
        let (reader, mut writer) = pipe();
        let registration = register(&rt, &reader);
        writer.write_all(b"x").unwrap();
        assert!(resolves(&rt, registration.readable(), SOON));

        // Clearing while the pipe still holds data must not lose the wake-up (the edge has already been consumed).
        registration.clear_readable();
        assert!(resolves(&rt, registration.readable(), QUIET));
        drop(registration);
    }

    #[test]
    fn a_source_ready_at_registration_wakes_the_first_wait() {
        let rt = runtime();
        let (reader, mut writer) = pipe();
        writer.write_all(b"x").unwrap();
        let registration = register(&rt, &reader);
        assert!(resolves(&rt, registration.readable(), SOON));
        drop(registration);
    }

    #[test]
    fn writable_waits_on_a_full_pipe() {
        let rt = runtime();
        let (reader, mut writer) = pipe();
        let registration = register(&rt, &writer);
        assert!(resolves(&rt, registration.writable(), SOON), "an empty pipe is writable");

        // Fill the pipe until the kernel refuses even one byte: a refused large write can leave room the OS still reports
        // as writable (macOS reports a pipe writable with `PIPE_BUF` bytes free).
        let mut written = 0;
        for chunk in [&[0u8; 4096][..], &[0u8; 1][..]] {
            loop {
                match writer.write(chunk) {
                    Ok(n) => written += n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("write: {e}"),
                }
            }
        }
        assert!(written > 0);
        registration.clear_writable();
        assert!(stays_pending(&rt, &registration, false, || (&writer).write(&[0u8; 1])), "a full pipe is not writable");

        assert_eq!(drain(&reader), written);
        assert!(resolves(&rt, registration.writable(), SOON));
        drop(registration);
    }

    #[test]
    fn hang_up_counts_as_readable() {
        let rt = runtime();
        let (ours, peer) = UnixStream::pair().unwrap();
        ours.set_nonblocking(true).unwrap();
        let registration = register(&rt, &ours);
        assert!(!resolves(&rt, registration.readable(), QUIET));

        drop(peer);
        assert!(resolves(&rt, registration.readable(), SOON));
        assert_eq!(drain(&ours), 0, "end of file");
        drop(registration);
    }

    #[test]
    fn drop_deregisters_and_the_source_can_close() {
        let rt = runtime();
        let (ours, mut peer) = UnixStream::pair().unwrap();
        ours.set_nonblocking(true).unwrap();

        // On epoll a second registration of a still-registered descriptor fails with `AlreadyExists`, so registering again
        // after the drop proves the first one was removed.
        drop(register(&rt, &ours));
        let registration = register(&rt, &ours);
        peer.write_all(b"x").unwrap();
        assert!(resolves(&rt, registration.readable(), SOON));
        drop(registration);

        // The descriptor closes normally after its registration is gone, and its number can be reused.
        let number = ours.as_raw_fd();
        drop(ours);
        let (again, mut other) = UnixStream::pair().unwrap();
        again.set_nonblocking(true).unwrap();
        let registration = register(&rt, &again);
        other.write_all(b"y").unwrap();
        assert!(resolves(&rt, registration.readable(), SOON), "new source (old number {number}) is watched");
        drop(registration);
    }

    #[test]
    fn many_registrations_on_one_runtime() {
        const PAIRS: usize = 64;
        let rt = runtime();
        let handle = rt.handle();
        let mut peers = Vec::with_capacity(PAIRS);
        let mut tasks = Vec::with_capacity(PAIRS);
        for _ in 0..PAIRS {
            let (ours, peer) = UnixStream::pair().unwrap();
            ours.set_nonblocking(true).unwrap();
            let registration = register(&rt, &ours);
            peers.push(peer);
            // The task owns both, dropping the registration before the stream.
            tasks.push(handle.spawn(async move {
                let mut got = Vec::new();
                while got.is_empty() {
                    registration.readable().await.unwrap();
                    let mut buf = [0u8; 16];
                    match (&ours).read(&mut buf) {
                        Ok(n) => got.extend_from_slice(&buf[..n]),
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => registration.clear_readable(),
                        Err(e) => panic!("read: {e}"),
                    }
                }
                drop(registration);
                drop(ours);
                got
            }));
        }
        for (i, peer) in peers.iter_mut().enumerate() {
            peer.write_all(&[i as u8]).unwrap();
        }
        let results = rt.block_on(async { tokio::time::timeout(SOON, async { futures_join(tasks).await }).await }).expect("all wake");
        for (i, got) in results.into_iter().enumerate() {
            assert_eq!(got, [i as u8]);
        }
    }

    async fn futures_join<T>(tasks: Vec<tokio::task::JoinHandle<T>>) -> Vec<T> {
        let mut out = Vec::with_capacity(tasks.len());
        for task in tasks {
            out.push(task.await.unwrap());
        }
        out
    }

    #[test]
    fn register_fails_after_shutdown() {
        let rt = runtime();
        let readiness = rt.handle().readiness();
        rt.shutdown(Some(Duration::from_secs(1)));
        let (ours, _peer) = UnixStream::pair().unwrap();
        // SAFETY: registration fails, so nothing outlives `ours`.
        let result = unsafe { readiness.register(ours.as_raw_fd()) };
        assert!(result.is_err());
    }
}

/// The `fs` traits, run against `std::fs` both on the tokio blocking pool and inline.
mod filesystem {
    use std::fs::{FileTimes, TryLockError};
    use std::future::Future;
    use std::io::{ErrorKind, SeekFrom};
    use std::path::PathBuf;
    use std::time::SystemTime;

    use super::fs_impl::{Inline, InlineFs, TokioFs};
    use super::*;
    use crate::fs::{GatotkacaDirEntry, GatotkacaFile, GatotkacaFs, GatotkacaMetadata, GatotkacaReadDir, OpenOptions};

    /// A fresh directory under the system temp dir, removed on drop.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let unique = NEXT.fetch_add(1, Ordering::SeqCst);
            let dir = std::env::temp_dir().join(format!("gatotkaca-fs-{}-{name}-{unique}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self, relative: &str) -> PathBuf {
            self.0.join(relative)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// Runs each check against both reference filesystems, as `tokio_pool::<check>` and `inline::<check>`.
    macro_rules! on_every_fs {
        ($($check:ident),* $(,)?) => {
            mod tokio_pool {
                $(
                    #[test]
                    fn $check() {
                        let rt = super::runtime();
                        let fs = super::TokioFs::new(rt.handle());
                        rt.block_on(super::$check(fs, super::Scratch::new(stringify!($check))));
                    }
                )*
            }
            mod inline {
                $(
                    #[test]
                    fn $check() {
                        let rt = super::runtime();
                        let fs = super::InlineFs::new(super::Inline);
                        rt.block_on(super::$check(fs, super::Scratch::new(stringify!($check))));
                    }
                )*
            }
        };
    }

    on_every_fs!(
        whole_files,
        copy_rename_remove_and_links,
        directories,
        positional_io,
        cursor_io,
        open_options,
        permissions_and_times,
        advisory_locks,
        zero_copy_reads_and_writes,
    );

    async fn zero_copy_reads_and_writes<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let path = dir.path("zc");
        fs.write(&path, &b"hello world"[..]).await.unwrap();
        let file = fs.open_with(&path, OpenOptions::new().read(true).write(true)).await.unwrap();

        assert_eq!(&file.read_bytes_at(5, 6).await.unwrap()[..], b"world");
        assert_eq!(&file.read_bytes_at(100, 0).await.unwrap()[..], b"hello world", "short only at end of file");
        assert!(file.read_bytes_at(4, 100).await.unwrap().is_empty(), "nothing past the end");
        assert_eq!(file.read_bytes_at(2, u64::MAX).await.unwrap_err().kind(), ErrorKind::InvalidInput);

        let (written, back) = file.write_bytes_at(Bytes::from_static(b"HELLO"), 0).await;
        written.unwrap();
        assert_eq!(&back[..], b"HELLO", "the buffer comes back");
        assert_eq!(fs.read(&path).await.unwrap(), b"HELLO world");
    }

    async fn whole_files<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let path = dir.path("a.txt");
        assert!(!fs.exists(&path).await.unwrap());
        fs.write(&path, "hello").await.unwrap();
        assert!(fs.exists(&path).await.unwrap());
        assert_eq!(fs.read(&path).await.unwrap(), b"hello");
        assert_eq!(fs.read_to_string(&path).await.unwrap(), "hello");
        assert_eq!(fs.metadata(&path).await.unwrap().len(), 5);

        fs.write(&path, vec![0xff, 0xfe]).await.unwrap();
        assert_eq!(fs.read_to_string(&path).await.unwrap_err().kind(), ErrorKind::InvalidData);
        assert_eq!(fs.read(dir.path("missing")).await.unwrap_err().kind(), ErrorKind::NotFound);
    }

    async fn copy_rename_remove_and_links<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let original = dir.path("a");
        fs.write(&original, "abc").await.unwrap();
        assert_eq!(fs.copy(&original, dir.path("b")).await.unwrap(), 3);
        fs.rename(dir.path("b"), dir.path("c")).await.unwrap();
        assert!(!fs.exists(dir.path("b")).await.unwrap());
        assert_eq!(fs.read(dir.path("c")).await.unwrap(), b"abc");

        fs.hard_link(&original, dir.path("h")).await.unwrap();
        fs.remove_file(&original).await.unwrap();
        assert!(!fs.exists(&original).await.unwrap());
        assert_eq!(fs.read(dir.path("h")).await.unwrap(), b"abc");
        assert_eq!(fs.remove_file(&original).await.unwrap_err().kind(), ErrorKind::NotFound);

        assert_eq!(fs.canonicalize(dir.path("c")).await.unwrap(), std::fs::canonicalize(dir.path("c")).unwrap());

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.path("c"), dir.path("s")).unwrap();
            assert_eq!(fs.read_link(dir.path("s")).await.unwrap(), dir.path("c"));
            assert!(fs.symlink_metadata(dir.path("s")).await.unwrap().is_symlink());
            assert!(fs.metadata(dir.path("s")).await.unwrap().is_file());
            fs.remove_file(dir.path("c")).await.unwrap();
            // A broken link does not exist.
            assert!(!fs.exists(dir.path("s")).await.unwrap());
        }
    }

    async fn directories<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let nested = dir.path("x/y/z");
        assert_eq!(fs.create_dir(&nested).await.unwrap_err().kind(), ErrorKind::NotFound);
        fs.create_dir_all(&nested).await.unwrap();
        fs.write(nested.join("f"), "1").await.unwrap();
        fs.create_dir(dir.path("x/empty")).await.unwrap();
        fs.write(dir.path("x/file"), "2").await.unwrap();

        let mut listing = fs.read_dir(dir.path("x")).await.unwrap();
        let mut seen = Vec::new();
        while let Some(entry) = listing.next_entry().await.unwrap() {
            assert_eq!(entry.path(), dir.path("x").join(entry.file_name()));
            let is_dir = entry.file_type().await.unwrap().is_dir();
            assert_eq!(entry.metadata().await.unwrap().is_dir(), is_dir);
            seen.push((entry.file_name().into_string().unwrap(), is_dir));
        }
        seen.sort();
        assert_eq!(seen, [("empty".into(), true), ("file".into(), false), ("y".into(), true)]);
        // Exhausted stays exhausted.
        assert!(listing.next_entry().await.unwrap().is_none());

        assert_eq!(fs.remove_dir(dir.path("x/y")).await.unwrap_err().kind(), ErrorKind::DirectoryNotEmpty);
        fs.remove_dir(dir.path("x/empty")).await.unwrap();
        fs.remove_dir_all(dir.path("x")).await.unwrap();
        assert!(!fs.exists(dir.path("x")).await.unwrap());
    }

    async fn positional_io<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let file = fs.create_new(dir.path("p")).await.unwrap();
        let (result, buf) = file.write_all_at(b"0123456789".to_vec(), 0).await;
        result.unwrap();
        assert_eq!(buf, b"0123456789", "the buffer comes back");
        let (written, _) = file.write_at(b"ab".to_vec(), 4).await;
        assert_eq!(written.unwrap(), 2);
        let contents = b"0123ab6789";

        // Reads go after the existing contents, into spare capacity only.
        let mut buf = Vec::with_capacity(5);
        buf.push(b'>');
        let (read, buf) = file.read_at(buf, 2).await;
        let read = read.unwrap();
        assert!(read > 0);
        assert_eq!(buf[0], b'>');
        assert_eq!(&buf[1..], &contents[2..2 + read]);

        let buf = Vec::with_capacity(4);
        let want = buf.capacity();
        let (result, buf) = file.read_exact_at(buf, 3).await;
        result.unwrap();
        assert_eq!(buf, &contents[3..3 + want]);

        // No spare capacity reads nothing.
        let (read, buf) = file.read_at(Vec::new(), 0).await;
        assert_eq!(read.unwrap(), 0);
        assert!(buf.is_empty());

        let (read, _) = file.read_at(Vec::with_capacity(4), 10).await;
        assert_eq!(read.unwrap(), 0, "end of file");
        let (result, buf) = file.read_exact_at(Vec::with_capacity(4), 8).await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::UnexpectedEof);
        assert!(buf.capacity() >= 4, "the buffer comes back on error too");

        // Positional calls take `&self`, so several can be in flight on one file.
        let (first, second) = tokio::join!(file.read_exact_at(Vec::with_capacity(2), 0), file.read_exact_at(Vec::with_capacity(2), 4));
        first.0.unwrap();
        second.0.unwrap();
        assert_eq!((first.1, second.1), (b"01".to_vec(), b"ab".to_vec()));
    }

    async fn cursor_io<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let path = dir.path("c");
        let mut file = fs.open_with(&path, OpenOptions::new().read(true).write(true).create(true)).await.unwrap();
        let (result, _) = file.write_all(b"hello world".to_vec()).await;
        result.unwrap();
        assert_eq!(file.stream_position().await.unwrap(), 11);
        file.flush().await.unwrap();

        assert_eq!(file.seek(SeekFrom::Start(6)).await.unwrap(), 6);
        let (result, buf) = file.read_exact(Vec::with_capacity(5)).await;
        result.unwrap();
        assert_eq!(buf, b"world");

        file.rewind().await.unwrap();
        let (read, buf) = file.read_to_end(b"<".to_vec()).await;
        assert_eq!(read.unwrap(), 11);
        assert_eq!(buf, b"<hello world");
        let (read, _) = file.read(Vec::with_capacity(4)).await;
        assert_eq!(read.unwrap(), 0, "end of file");
        let (result, _) = file.read_exact(Vec::with_capacity(4)).await;
        assert_eq!(result.unwrap_err().kind(), ErrorKind::UnexpectedEof);

        file.seek(SeekFrom::Start(0)).await.unwrap();
        let (written, _) = file.write(b"J".to_vec()).await;
        assert_eq!(written.unwrap(), 1);
        file.set_len(5).await.unwrap();
        assert_eq!(file.metadata().await.unwrap().len(), 5);
        assert_eq!(file.stream_position().await.unwrap(), 1, "set_len leaves the cursor alone");
        file.sync_all().await.unwrap();
        file.sync_data().await.unwrap();
        assert_eq!(fs.read(&path).await.unwrap(), b"Jello");

        // Append writes at the end, wherever the cursor is.
        let mut log = fs.open_with(&path, OpenOptions::new().append(true)).await.unwrap();
        log.seek(SeekFrom::Start(0)).await.unwrap();
        let (result, _) = log.write_all(b"!".to_vec()).await;
        result.unwrap();
        assert_eq!(fs.read(&path).await.unwrap(), b"Jello!");

        // A clone shares the cursor.
        let mut clone = file.try_clone().await.unwrap();
        file.seek(SeekFrom::Start(2)).await.unwrap();
        assert_eq!(clone.stream_position().await.unwrap(), 2);
    }

    async fn open_options<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let path = dir.path("o");
        assert_eq!(fs.open(&path).await.err().unwrap().kind(), ErrorKind::NotFound);
        fs.create_new(&path).await.unwrap();
        assert_eq!(fs.create_new(&path).await.err().unwrap().kind(), ErrorKind::AlreadyExists);

        fs.write(&path, "long contents").await.unwrap();
        fs.create(&path).await.unwrap();
        assert_eq!(fs.metadata(&path).await.unwrap().len(), 0, "create truncates");

        let mut read_only = fs.open(&path).await.unwrap();
        let (written, _) = read_only.write(b"x".to_vec()).await;
        assert!(written.is_err());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let private = dir.path("private");
            fs.open_with(&private, OpenOptions::new().write(true).create(true).mode(0o600)).await.unwrap();
            assert_eq!(std::fs::metadata(&private).unwrap().permissions().mode() & 0o777, 0o600);
        }
    }

    async fn permissions_and_times<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let path = dir.path("t");
        fs.write(&path, "x").await.unwrap();
        let original = std::fs::metadata(&path).unwrap().permissions();
        let mut read_only = original.clone();
        read_only.set_readonly(true);
        fs.set_permissions(&path, read_only).await.unwrap();
        assert!(fs.metadata(&path).await.unwrap().readonly());
        fs.set_permissions(&path, original.clone()).await.unwrap();
        assert!(!fs.metadata(&path).await.unwrap().readonly());

        let file = fs.open_with(&path, OpenOptions::new().write(true)).await.unwrap();
        file.set_permissions(original).await.unwrap();
        let modified = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
        file.set_modified(modified).await.unwrap();
        assert_eq!(file.metadata().await.unwrap().modified().unwrap(), modified);
        let later = modified + Duration::from_secs(60);
        file.set_times(FileTimes::new().set_modified(later)).await.unwrap();
        assert_eq!(fs.metadata(&path).await.unwrap().modified().unwrap(), later);
    }

    async fn advisory_locks<F: GatotkacaFs>(fs: F, dir: Scratch) {
        let path = dir.path("l");
        // Two separate opens, so two separate locks.
        let first = fs.create(&path).await.unwrap();
        let second = fs.open(&path).await.unwrap();

        first.lock().await.unwrap();
        assert!(matches!(second.try_lock_shared().await, Err(TryLockError::WouldBlock)));
        first.unlock().await.unwrap();

        second.lock_shared().await.unwrap();
        first.try_lock_shared().await.unwrap();
        assert!(matches!(second.try_lock().await, Err(TryLockError::WouldBlock)));
        first.unlock().await.unwrap();
        second.unlock().await.unwrap();
        first.try_lock().await.unwrap();
    }

    #[test]
    fn lock_wait_does_not_block_other_tasks() {
        let rt = runtime();
        let handle = rt.handle();
        let fs = TokioFs::new(handle.clone());
        let dir = Scratch::new("lock_wait");
        let path = dir.path("l");
        rt.block_on(async {
            let holder = fs.create(&path).await.unwrap();
            holder.lock().await.unwrap();
            let waiter = fs.open(&path).await.unwrap();
            let waiting = handle.spawn(async move { waiter.lock().await });
            // The waiter is parked on the blocking pool; timers and other tasks still run.
            handle.timer().sleep(Duration::from_millis(50)).await;
            assert!(!GatotkacaJoinHandle::is_finished(&waiting));
            holder.unlock().await.unwrap();
            handle.timer().timeout(Duration::from_secs(5), waiting).await.unwrap().unwrap().unwrap();
        });
    }

    #[test]
    fn read_dir_is_cancel_safe() {
        let rt = runtime();
        let fs = TokioFs::new(rt.handle());
        let dir = Scratch::new("cancel");
        for name in ["a", "b", "c", "d"] {
            std::fs::write(dir.path(name), name).unwrap();
        }
        let count = rt.block_on(async {
            let mut listing = fs.read_dir(&dir.0).await.unwrap();
            // Poll once, which starts the fetch on the blocking pool, then drop the future mid-flight.
            let first = {
                let mut next = std::pin::pin!(listing.next_entry());
                std::future::poll_fn(|cx| std::task::Poll::Ready(next.as_mut().poll(cx))).await
            };
            // Usually still in flight, so the drop cancels it. A fast blocking pool can finish first; the entry is then
            // handed out here, and counts like the rest.
            let mut count = match first {
                std::task::Poll::Ready(entry) => usize::from(entry.unwrap().is_some()),
                std::task::Poll::Pending => 0,
            };
            tokio::time::sleep(Duration::from_millis(50)).await;
            while listing.next_entry().await.unwrap().is_some() {
                count += 1;
            }
            count
        });
        assert_eq!(count, 4, "no entry lost to the cancelled call");
    }

    #[test]
    fn calls_fail_after_shutdown_and_return_no_buffer() {
        let rt = runtime();
        let fs = TokioFs::new(rt.handle());
        let dir = Scratch::new("shutdown");
        let path = dir.path("s");
        std::fs::write(&path, "data").unwrap();
        let file = rt.block_on(fs.open(&path)).unwrap();
        rt.shutdown(Some(Duration::from_secs(1)));

        let other = tokio::runtime::Runtime::new().unwrap();
        assert!(other.block_on(fs.read(&path)).is_err());
        let (result, buf) = other.block_on(file.read_at(Vec::with_capacity(4), 0));
        assert!(result.is_err());
        assert!(buf.is_empty());
    }
}

// Placement: worker indices, `spawn_on` as a hint, `spawn_local_on` exact.
mod placement {
    use super::*;

    #[test]
    fn worker_count_is_positive_and_spawn_on_runs_on_every_index() {
        let rt = runtime();
        let handle = rt.handle();
        let count = handle.worker_count();
        assert!(count >= 1);
        let tasks: Vec<_> = (0..count).map(|i| handle.spawn_on(i, async move { i * 2 })).collect();
        rt.block_on(async {
            for (i, task) in tasks.into_iter().enumerate() {
                assert_eq!(task.await.unwrap(), i * 2);
            }
        });
    }

    #[test]
    #[should_panic(expected = "no worker")]
    fn spawn_on_panics_past_the_last_worker() {
        let rt = runtime();
        let handle = rt.handle();
        drop(handle.spawn_on(handle.worker_count(), async {}));
    }

    #[test]
    #[should_panic(expected = "no worker")]
    fn spawn_local_on_panics_past_the_last_worker() {
        let rt = runtime();
        let handle = rt.handle();
        drop(handle.spawn_local_on(handle.worker_count(), || async {}));
    }

    #[test]
    fn spawn_local_on_runs_on_its_worker() {
        let rt = runtime();
        let handle = rt.handle();
        for i in 0..handle.worker_count() {
            let inner = handle.clone();
            let task = handle.spawn_local_on(i, move || {
                let built = (inner.current_worker(), std::thread::current().id());
                let timer = inner.timer();
                async move {
                    timer.sleep(Duration::from_millis(5)).await;
                    (built, (inner.current_worker(), std::thread::current().id()))
                }
            });
            let ((built_worker, built_thread), (polled_worker, polled_thread)) = rt.block_on(task).unwrap();
            assert_eq!(built_worker, Some(i));
            assert_eq!(polled_worker, Some(i));
            assert_eq!(built_thread, polled_thread);
        }
    }

    #[test]
    fn each_index_is_one_thread_and_indices_differ() {
        let rt = runtime();
        let handle = rt.handle();
        let count = handle.worker_count();
        let thread_of = |i| rt.block_on(handle.spawn_local_on(i, || async { std::thread::current().id() })).unwrap();
        let threads: Vec<_> = (0..count).map(thread_of).collect();
        for (i, thread) in threads.iter().enumerate() {
            for _ in 0..3 {
                assert_eq!(thread_of(i), *thread, "worker {i} moved to another thread");
            }
        }
        let distinct: std::collections::HashSet<_> = threads.iter().collect();
        assert_eq!(distinct.len(), count, "two indices share a thread");
    }

    #[test]
    fn spawn_local_reports_a_valid_worker() {
        let rt = runtime();
        let handle = rt.handle();
        let inner = handle.clone();
        let worker = rt.block_on(handle.spawn_local(move || async move { inner.current_worker() })).unwrap();
        assert!(worker.is_some_and(|i| i < handle.worker_count()));
    }

    #[test]
    fn current_worker_is_none_off_the_workers() {
        let rt = runtime();
        let handle = rt.handle();
        assert_eq!(handle.current_worker(), None, "a host thread is no worker");
        let inner = handle.clone();
        let blocking = rt.block_on(handle.spawn_blocking(move || inner.current_worker())).unwrap();
        assert_eq!(blocking, None, "a blocking-pool thread is no worker");
        let inner = handle.clone();
        let spawned = rt.block_on(handle.spawn(async move { inner.current_worker() })).unwrap();
        assert!(spawned.is_some_and(|i| i < handle.worker_count()));
    }

    #[test]
    fn spawn_on_and_spawn_local_on_after_shutdown_are_cancelled() {
        let rt = runtime();
        let handle = rt.handle();
        rt.shutdown(Some(Duration::from_secs(1)));
        let ran = Arc::new(AtomicBool::new(false));
        let flag = ran.clone();
        let task = handle.spawn_on(0, async move { flag.store(true, Ordering::SeqCst) });
        let flag = ran.clone();
        let local = handle.spawn_local_on(0, move || {
            flag.store(true, Ordering::SeqCst);
            async {}
        });
        let other = tokio::runtime::Runtime::new().unwrap();
        assert!(other.block_on(task).unwrap_err().is_cancelled());
        assert!(other.block_on(local).unwrap_err().is_cancelled());
        assert!(!ran.load(Ordering::SeqCst));
    }
}

// The cooperative budget: `consume_budget` yields once the budget runs out, `unconstrained` lifts it.
mod budget {
    use super::*;

    #[test]
    fn consume_budget_lets_a_task_on_the_same_worker_run() {
        let rt = runtime();
        let handle = rt.handle();
        let inner = handle.clone();
        // Both tasks on one pinned thread: the second can only run if the first yields.
        let task = handle.spawn_local_on(0, move || async move {
            let ran = Arc::new(AtomicBool::new(false));
            let flag = ran.clone();
            let _other = inner.spawn_local_on(0, move || async move { flag.store(true, Ordering::SeqCst) });
            for _ in 0..1_000_000 {
                if ran.load(Ordering::SeqCst) {
                    return true;
                }
                inner.consume_budget().await;
            }
            false
        });
        assert!(rt.block_on(task).unwrap(), "the busy task never yielded");
    }

    #[test]
    fn budget_is_left_outside_a_task_and_at_its_start() {
        let rt = runtime();
        let handle = rt.handle();
        assert!(handle.has_budget_remaining());
        let inner = handle.clone();
        assert!(rt.block_on(handle.spawn(async move { inner.has_budget_remaining() })).unwrap());
    }

    #[test]
    fn unconstrained_never_runs_out() {
        let rt = runtime();
        let handle = rt.handle();
        let inner = handle.clone();
        let task = handle.spawn(async move {
            let work = async {
                for _ in 0..10_000 {
                    inner.consume_budget().await;
                }
                inner.has_budget_remaining()
            };
            inner.unconstrained(work).await
        });
        assert!(rt.block_on(task).unwrap());
    }
}

// Interval resets and the re-armable deadline.
mod deadlines {
    use std::pin::pin;

    use super::*;
    use crate::timers::{DeadlineElapsed, GatotkacaDeadline};

    #[test]
    fn interval_reset_immediately_ticks_at_once() {
        let rt = runtime();
        let mut ticks = rt.handle().timer().interval(Duration::from_secs(5));
        rt.block_on(async {
            GatotkacaInterval::tick(&mut ticks).await;
            GatotkacaInterval::reset_immediately(&mut ticks);
            let start = Instant::now();
            GatotkacaInterval::tick(&mut ticks).await;
            assert!(start.elapsed() < Duration::from_secs(1));
        });
    }

    #[test]
    fn interval_reset_restarts_the_period_from_now() {
        let rt = runtime();
        let mut ticks = rt.handle().timer().interval(Duration::from_millis(200));
        rt.block_on(async {
            let start = Instant::now();
            GatotkacaInterval::tick(&mut ticks).await;
            tokio::time::sleep(Duration::from_millis(150)).await;
            GatotkacaInterval::reset(&mut ticks);
            GatotkacaInterval::tick(&mut ticks).await;
            // One full period after the reset, not the original schedule's 200 ms.
            let elapsed = start.elapsed();
            assert!(elapsed >= Duration::from_millis(350) && elapsed < Duration::from_secs(3), "{elapsed:?}");
        });
    }

    #[test]
    fn interval_reset_after_and_at_move_the_next_tick() {
        let rt = runtime();
        let mut ticks = rt.handle().timer().interval(Duration::from_secs(5));
        rt.block_on(async {
            GatotkacaInterval::tick(&mut ticks).await;
            let start = Instant::now();
            GatotkacaInterval::reset_after(&mut ticks, Duration::from_millis(50));
            GatotkacaInterval::tick(&mut ticks).await;
            let elapsed = start.elapsed();
            assert!(elapsed >= Duration::from_millis(50) && elapsed < Duration::from_secs(2), "{elapsed:?}");

            let start = Instant::now();
            GatotkacaInterval::reset_at(&mut ticks, start + Duration::from_millis(60));
            let scheduled = GatotkacaInterval::tick(&mut ticks).await;
            assert!(start.elapsed() >= Duration::from_millis(60));
            assert!(scheduled >= start + Duration::from_millis(60));
            assert_eq!(GatotkacaInterval::period(&ticks), Duration::from_secs(5), "a reset keeps the period");
        });
    }

    #[test]
    fn deadline_timeout_returns_output_and_disarms() {
        let rt = runtime();
        // Made on the host thread, outside any task, and pinned on the stack: no allocation.
        let mut deadline = pin!(rt.handle().timer().deadline());
        assert!(!deadline.is_armed());
        for round in 0..3 {
            let output = rt.block_on(deadline.as_mut().timeout(Duration::from_secs(5), async move { round }));
            assert_eq!(output, Ok(round));
            assert!(!deadline.is_armed());
        }
    }

    #[test]
    fn deadline_timeout_elapses_when_too_slow() {
        let rt = runtime();
        let timer = rt.handle().timer();
        let mut deadline = pin!(timer.deadline());
        let start = Instant::now();
        let result = rt.block_on(deadline.as_mut().timeout(Duration::from_millis(50), timer.sleep(Duration::from_secs(5))));
        assert!(start.elapsed() >= Duration::from_millis(50));
        let elapsed: DeadlineElapsed = result.unwrap_err();
        assert_eq!(io::Error::from(elapsed).kind(), io::ErrorKind::TimedOut);
        assert!(!deadline.is_armed());
        // Reusable after expiring.
        assert_eq!(rt.block_on(deadline.as_mut().timeout(Duration::from_secs(5), async { 1 })), Ok(1));
    }

    #[test]
    fn rearming_moves_the_expiry() {
        let rt = runtime();
        let mut deadline = pin!(rt.handle().timer().deadline());
        let start = Instant::now();
        deadline.as_mut().arm(Duration::from_millis(50));
        deadline.as_mut().arm_at(start + Duration::from_millis(250));
        rt.block_on(deadline.as_mut().expired());
        assert!(start.elapsed() >= Duration::from_millis(250));
        assert!(deadline.is_armed(), "expiry does not disarm");
        // Stays expired until re-armed.
        rt.block_on(deadline.as_mut().expired());
        deadline.as_mut().arm(Duration::from_millis(50));
        let again = Instant::now();
        rt.block_on(deadline.as_mut().expired());
        assert!(again.elapsed() >= Duration::from_millis(50));
    }

    #[test]
    fn a_disarmed_deadline_never_expires() {
        let rt = runtime();
        let timer = rt.handle().timer();
        let mut deadline = pin!(timer.deadline());
        deadline.as_mut().arm(Duration::from_millis(20));
        deadline.as_mut().disarm();
        assert!(rt.block_on(timer.timeout(Duration::from_millis(200), deadline.as_mut().expired())).is_err());
    }

    #[test]
    fn dropping_a_timeout_disarms() {
        let rt = runtime();
        let mut deadline = pin!(rt.handle().timer().deadline());
        drop(deadline.as_mut().timeout(Duration::from_secs(5), async {}));
        assert!(!deadline.is_armed());
    }

    #[test]
    fn deadline_timeout_is_send_and_spawnable() {
        let rt = runtime();
        let handle = rt.handle();
        let timer = handle.timer();
        let task = handle.spawn(async move {
            let deadline = pin!(timer.deadline());
            deadline.timeout(Duration::from_secs(5), async { 3 }).await
        });
        assert_eq!(rt.block_on(task).unwrap(), Ok(3));
    }
}

// TCP, UDP, resolution and TLS through the facade, on the tokio reference.
mod network {
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::pin::Pin;

    use super::fs_impl::TokioFs;
    use super::net_impl::TokioNet;
    use super::*;
    use crate::fs::GatotkacaFs;
    use crate::net::{
        GatotkacaAsyncRead, GatotkacaAsyncWrite, GatotkacaDatagramSocket, GatotkacaListener, GatotkacaNet, GatotkacaStream,
        GatotkacaStreamRead, GatotkacaStreamWrite, GatotkacaTcpStream, ListenOptions,
    };

    fn any_port() -> SocketAddr {
        "127.0.0.1:0".parse().unwrap()
    }

    /// The tokio reference net, bound to a fresh runtime.
    fn setup() -> (GatotkacaRuntime<TokioRuntime>, TokioNet) {
        let rt = runtime();
        let net = TokioNet::new(&rt.handle());
        (rt, net)
    }

    /// A connected `(client, server)` pair.
    async fn pair<N: GatotkacaNet>(net: &N) -> (N::TcpStream, N::TcpStream) {
        let listener = net.bind_tcp(any_port(), ListenOptions::new()).await.unwrap();
        let client = net.connect_tcp(listener.local_addr().unwrap()).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        assert_eq!(peer, client.local_addr().unwrap());
        (client, server)
    }

    /// Everything until end of stream, through owned reads.
    async fn read_all<S: GatotkacaStreamRead>(stream: &mut S) -> Vec<u8> {
        let mut all = Vec::new();
        loop {
            all.reserve(64 * 1024);
            let (read, back) = stream.read(all).await;
            all = back;
            if read.unwrap() == 0 {
                return all;
            }
        }
    }

    /// `len` bytes of a pattern that shows misplaced ranges.
    fn pattern(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    /// A file of `contents` under the temp dir, removed on drop.
    struct TempFile(PathBuf);

    impl TempFile {
        fn new(name: &str, contents: &[u8]) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let unique = NEXT.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!("gatotkaca-net-{}-{name}-{unique}", std::process::id()));
            std::fs::write(&path, contents).unwrap();
            Self(path)
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    async fn owned_round_trip<N: GatotkacaNet>(net: N) {
        let (mut client, mut server) = pair(&net).await;
        assert_eq!(client.peer_addr().unwrap(), server.local_addr().unwrap());
        assert!(!client.is_kernel_tls(), "a plain TCP stream is no TLS session");

        let (written, back) = client.write_all(b"ping".to_vec()).await;
        written.unwrap();
        assert_eq!(back, b"ping", "the buffer comes back");

        // Reads append after existing contents.
        let mut buf = Vec::with_capacity(16);
        buf.extend_from_slice(b">");
        let mut total = 0;
        while total < 4 {
            let (read, back) = server.read(buf).await;
            buf = back;
            total += read.unwrap();
        }
        assert_eq!(buf, b">ping");

        // No spare capacity reads nothing, at once, with no data waiting.
        let (read, _) = client.read(Vec::new()).await;
        assert_eq!(read.unwrap(), 0);

        let (written, _) = server.write(b"pong".to_vec()).await;
        assert!(written.unwrap() > 0);
        server.flush().await.unwrap();
        server.shutdown().await.unwrap();
        assert_eq!(read_all(&mut client).await, b"pong", "shutdown ends the stream");
    }

    #[test]
    fn owned_buffers_round_trip() {
        let (rt, net) = setup();
        rt.block_on(owned_round_trip(net));
    }

    /// One task writes 4 MiB through `poll_write` while another echoes through split halves: more than the socket buffers
    /// hold, so it only finishes if reading and writing run at once.
    async fn split_echo<S: GatotkacaStream, H: GatotkacaRuntimeHandle>(client: S, server: S, handle: H) {
        let (mut server_read, mut server_write) = server.into_split();
        let echo = handle.spawn(async move {
            let mut buf = Vec::with_capacity(32 * 1024);
            loop {
                buf.clear();
                let (read, back) = server_read.read(buf).await;
                buf = back;
                if read.unwrap() == 0 {
                    break;
                }
                let (written, back) = server_write.write_all(buf).await;
                buf = back;
                written.unwrap();
            }
            server_write.shutdown().await.unwrap();
        });

        let sent = pattern(4 * 1024 * 1024);
        let (mut client_read, mut client_write) = client.into_split();
        let data = sent.clone();
        let writer = handle.spawn(async move {
            for chunk in data.chunks(10_000) {
                let mut chunk = chunk;
                while !chunk.is_empty() {
                    let written = std::future::poll_fn(|cx| Pin::new(&mut client_write).poll_write(cx, chunk)).await.unwrap();
                    chunk = &chunk[written..];
                }
            }
            std::future::poll_fn(|cx| Pin::new(&mut client_write).poll_shutdown(cx)).await.unwrap();
        });

        let mut received = Vec::with_capacity(sent.len());
        let mut chunk = vec![0u8; 16 * 1024];
        loop {
            let read = std::future::poll_fn(|cx| Pin::new(&mut client_read).poll_read(cx, &mut chunk)).await.unwrap();
            if read == 0 {
                break;
            }
            received.extend_from_slice(&chunk[..read]);
        }
        writer.await.unwrap();
        echo.await.unwrap();
        assert!(received == sent, "the echo differs");
    }

    #[test]
    fn split_halves_read_and_write_at_once() {
        let (rt, net) = setup();
        rt.block_on(async {
            let (client, server) = pair(&net).await;
            split_echo(client, server, rt.handle()).await;
        });
    }

    /// `write_bytes`, `write_bytes_vectored` and `send_file` from `client`, read to the end on `server`: every byte arrives, in
    /// order, on any stream family.
    async fn zero_copy_exchange<S: GatotkacaStream>(mut client: S, mut server: S, file: &S::File, contents: &[u8]) {
        let payload = Bytes::from(pattern(1024 * 1024));
        // A header and a body, with empty buffers around them, and more buffers than one vectored call takes.
        let mut parts = vec![Bytes::new(), Bytes::from_static(b"HTTP/1.1 200 OK\r\n\r\n"), Bytes::new()];
        parts.extend((0..40u8).map(|i| Bytes::from(vec![i; 1000 + usize::from(i)])));
        parts.push(Bytes::new());
        let reader = async move { read_all(&mut server).await };
        let writer = async {
            let (written, back) = client.write_bytes(payload.clone()).await;
            written.unwrap();
            assert_eq!(back.len(), payload.len(), "the buffer comes back whole");
            let (written, back) = client.write_bytes_vectored(parts.clone()).await;
            written.unwrap();
            assert_eq!(back.len(), parts.len(), "the buffers come back");
            client.send_file(file, 1000, 150_000).await.unwrap();
            client.send_file(file, 0, 0).await.unwrap();
            client.shutdown().await.unwrap();
        };
        let (received, ()) = tokio::join!(reader, writer);
        let mut expected = payload.to_vec();
        parts.iter().for_each(|part| expected.extend_from_slice(part));
        expected.extend_from_slice(&contents[1000..151_000]);
        assert!(received == expected, "zero-copy writes sent other bytes");
    }

    async fn zero_copy_writes<N: GatotkacaNet, F: GatotkacaFs<File = N::File>>(net: N, fs: F) {
        let contents = pattern(200_000);
        let file_on_disk = TempFile::new("send-file", &contents);
        let file = fs.open(&file_on_disk.0).await.unwrap();
        let (client, server) = pair(&net).await;
        zero_copy_exchange(client, server, &file, &contents).await;

        // A range past the end of the file fails rather than hanging; one past `u64::MAX` is refused before any I/O.
        let (mut client, _server) = pair(&net).await;
        let error = client.send_file(&file, 150_000, 100_000).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        let error = client.send_file(&file, u64::MAX, 1).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn write_bytes_and_send_file_deliver_every_byte() {
        let (rt, net) = setup();
        let fs = TokioFs::new(rt.handle());
        rt.block_on(zero_copy_writes(net, fs));
    }

    /// A sink that takes at most 7 bytes per call, across slices in order, and is interrupted every fifth call: drives every
    /// path of the default partial-write handling.
    #[derive(Default)]
    struct Trickle {
        got: Vec<u8>,
        calls: usize,
    }

    impl Trickle {
        fn take(&mut self, bufs: &[&[u8]]) -> std::task::Poll<io::Result<usize>> {
            self.calls += 1;
            // A write loop that stops making progress fails here instead of hanging the test.
            assert!(self.calls < 10_000, "runaway write loop");
            if self.calls.is_multiple_of(5) {
                return std::task::Poll::Ready(Err(io::ErrorKind::Interrupted.into()));
            }
            let mut room = 7;
            for buf in bufs {
                let n = buf.len().min(room);
                self.got.extend_from_slice(&buf[..n]);
                room -= n;
            }
            std::task::Poll::Ready(Ok(7 - room))
        }
    }

    impl GatotkacaAsyncWrite for Trickle {
        fn poll_write(self: Pin<&mut Self>, _: &mut std::task::Context<'_>, buf: &[u8]) -> std::task::Poll<io::Result<usize>> {
            self.get_mut().take(&[buf])
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bufs: &[std::io::IoSlice<'_>],
        ) -> std::task::Poll<io::Result<usize>> {
            let slices: Vec<&[u8]> = bufs.iter().map(|slice| &**slice).collect();
            self.get_mut().take(&slices)
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    impl GatotkacaStreamWrite for Trickle {
        type File = super::fs_impl::TokioFile;
    }

    #[test]
    fn default_writes_survive_partial_and_interrupted_writes() {
        let rt = runtime();
        let mut sink = Trickle::default();
        // Empty buffers first, between and last; more buffers than one call takes (32); lengths that are not multiples of 7.
        let mut parts = vec![Bytes::new(), Bytes::new()];
        parts.extend((0..50u8).map(|i| Bytes::from(vec![i; usize::from(i % 4) * 3])));
        parts.push(Bytes::new());
        let (written, back) = rt.block_on(sink.write_bytes_vectored(parts.clone()));
        written.unwrap();
        assert_eq!(back, parts);
        let (written, _) = rt.block_on(sink.write_all(b"tail".to_vec()));
        written.unwrap();
        let mut expected: Vec<u8> = parts.concat();
        expected.extend_from_slice(b"tail");
        assert_eq!(sink.got, expected);
    }

    /// A datagram socket that records what it sends, implementing only the required methods.
    #[derive(Default)]
    struct Recorder(std::sync::Mutex<Vec<(Vec<u8>, Option<SocketAddr>)>>);

    impl GatotkacaDatagramSocket for Recorder {
        type Addr = SocketAddr;

        fn local_addr(&self) -> io::Result<SocketAddr> {
            Err(io::ErrorKind::Unsupported.into())
        }

        fn peer_addr(&self) -> io::Result<SocketAddr> {
            Err(io::ErrorKind::NotConnected.into())
        }

        async fn connect<'a>(&'a self, _: &'a SocketAddr) -> io::Result<()> {
            Ok(())
        }

        async fn send_to<'a>(&'a self, buf: Vec<u8>, addr: &'a SocketAddr) -> (io::Result<usize>, Vec<u8>) {
            self.0.lock().unwrap().push((buf.clone(), Some(*addr)));
            (Ok(buf.len()), buf)
        }

        async fn recv_from(&self, buf: Vec<u8>) -> (io::Result<(usize, SocketAddr)>, Vec<u8>) {
            (Err(io::ErrorKind::Unsupported.into()), buf)
        }

        async fn send(&self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
            self.0.lock().unwrap().push((buf.clone(), None));
            (Ok(buf.len()), buf)
        }

        async fn recv(&self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
            (Err(io::ErrorKind::Unsupported.into()), buf)
        }
    }

    #[test]
    fn default_datagram_byte_sends_go_through_the_owned_sends() {
        let rt = runtime();
        let socket = Recorder::default();
        let to: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let (sent, back) = rt.block_on(socket.send_bytes_to(Bytes::from_static(b"to"), &to));
        assert_eq!((sent.unwrap(), &back[..]), (2, &b"to"[..]));
        let (sent, back) = rt.block_on(socket.send_bytes(Bytes::from_static(b"peer")));
        assert_eq!((sent.unwrap(), &back[..]), (4, &b"peer"[..]));
        assert_eq!(*socket.0.lock().unwrap(), [(b"to".to_vec(), Some(to)), (b"peer".to_vec(), None)]);
    }

    #[test]
    fn nodelay_round_trips() {
        let (rt, net) = setup();
        rt.block_on(async {
            let (client, _server) = pair(&net).await;
            client.set_nodelay(true).unwrap();
            assert!(client.nodelay().unwrap());
            client.set_nodelay(false).unwrap();
            assert!(!client.nodelay().unwrap());
        });
    }

    #[cfg(unix)]
    #[test]
    fn reuse_port_gives_every_worker_its_own_listener() {
        let (rt, net) = setup();
        let handle = rt.handle();
        let per_core = ListenOptions::new().reuse_port(true);
        let first = rt.block_on(net.bind_tcp(any_port(), per_core)).unwrap();
        let addr = first.local_addr().unwrap();

        let listeners: Vec<_> = (0..handle.worker_count())
            .map(|i| {
                let net = net.clone();
                handle.spawn_on(i, async move { net.bind_tcp(addr, per_core).await })
            })
            .collect();
        rt.block_on(async {
            for listener in listeners {
                assert_eq!(listener.await.unwrap().unwrap().local_addr().unwrap(), addr);
            }
            let error = net.bind_tcp(addr, ListenOptions::new()).await.unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::AddrInUse, "without reuse_port the port is taken");
        });
    }

    #[test]
    fn accept_is_cancel_safe() {
        let (rt, net) = setup();
        let timer = rt.handle().timer();
        rt.block_on(async {
            let listener = net.bind_tcp(any_port(), ListenOptions::new().backlog(16)).await.unwrap();
            assert!(timer.timeout(Duration::from_millis(50), listener.accept()).await.is_err());
            let client = net.connect_tcp(listener.local_addr().unwrap()).await.unwrap();
            let (_server, peer) = listener.accept().await.unwrap();
            assert_eq!(peer, client.local_addr().unwrap());
        });
    }

    #[test]
    fn connect_to_a_closed_port_is_refused() {
        let (rt, net) = setup();
        rt.block_on(async {
            let listener = net.bind_tcp(any_port(), ListenOptions::new()).await.unwrap();
            let addr = listener.local_addr().unwrap();
            drop(listener);
            assert_eq!(net.connect_tcp(addr).await.unwrap_err().kind(), io::ErrorKind::ConnectionRefused);
        });
    }

    #[test]
    fn sockets_work_from_another_runtime_thread() {
        let (rt, net) = setup();
        // A thread inside a different runtime: the sockets still register with the reference runtime's reactor.
        let other = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        other.block_on(owned_round_trip(net));
        drop(rt);
    }

    async fn udp_exchange<N: GatotkacaNet>(net: N) {
        {
            let a = net.bind_udp(any_port()).await.unwrap();
            let b = net.bind_udp(any_port()).await.unwrap();
            let (a_addr, b_addr) = (a.local_addr().unwrap(), b.local_addr().unwrap());
            assert_eq!(a.peer_addr().unwrap_err().kind(), io::ErrorKind::NotConnected);

            let (sent, back) = a.send_to(b"one".to_vec(), &b_addr).await;
            assert_eq!((sent.unwrap(), back.as_slice()), (3, &b"one"[..]));
            let (received, buf) = b.recv_from(Vec::with_capacity(64)).await;
            assert_eq!(received.unwrap(), (3, a_addr));
            assert_eq!(buf, b"one");

            let (sent, back) = a.send_bytes_to(Bytes::from_static(b"zero copy"), &b_addr).await;
            assert_eq!((sent.unwrap(), &back[..]), (9, &b"zero copy"[..]));
            // A datagram longer than the spare capacity is cut short.
            let (received, buf) = b.recv_from(Vec::with_capacity(4)).await;
            assert_eq!(received.unwrap().0, 4);
            assert_eq!(buf, b"zero");

            // With no spare capacity the datagram is received and dropped whole; the next one arrives intact.
            for message in [&b"dropped"[..], b"kept"] {
                let (sent, _) = a.send_to(message.to_vec(), &b_addr).await;
                sent.unwrap();
            }
            let (received, buf) = b.recv_from(Vec::new()).await;
            assert_eq!((received.unwrap(), buf.len()), ((0, a_addr), 0));
            let (received, buf) = b.recv_from(Vec::with_capacity(64)).await;
            assert_eq!(received.unwrap().0, 4);
            assert_eq!(buf, b"kept");

            a.connect(&b_addr).await.unwrap();
            b.connect(&a_addr).await.unwrap();
            assert_eq!(a.peer_addr().unwrap(), b_addr);
            let (sent, _) = b.send(b"two".to_vec()).await;
            sent.unwrap();
            let (received, buf) = a.recv(Vec::with_capacity(64)).await;
            assert_eq!(received.unwrap(), 3);
            assert_eq!(buf, b"two");
            let (sent, back) = a.send_bytes(Bytes::from_static(b"connected")).await;
            assert_eq!((sent.unwrap(), &back[..]), (9, &b"connected"[..]));
            let (received, buf) = b.recv(Vec::with_capacity(64)).await;
            assert_eq!((received.unwrap(), buf.as_slice()), (9, &b"connected"[..]));
        }
    }

    #[test]
    fn udp_sends_and_receives() {
        let (rt, net) = setup();
        rt.block_on(udp_exchange(net));
    }

    #[test]
    fn resolve_finds_addresses() {
        let (rt, net) = setup();
        rt.block_on(async {
            let literal = net.resolve("127.0.0.1", 5).await.unwrap();
            assert_eq!(literal, vec!["127.0.0.1:5".parse::<SocketAddr>().unwrap()]);
            let local = net.resolve("localhost", 80).await.unwrap();
            assert!(local.iter().all(|addr| addr.ip().is_loopback() && addr.port() == 80) && !local.is_empty());
            assert!(net.resolve("no-such-host.invalid", 80).await.is_err());
        });
    }

    /// Accepts one connection on any listener and echoes it until end of stream: the same code for TCP and Unix.
    async fn echo_one<L: GatotkacaListener>(listener: &L) -> L::Addr {
        let (mut stream, peer) = listener.accept().await.unwrap();
        let mut buf = Vec::with_capacity(4096);
        loop {
            buf.clear();
            let (read, back) = stream.read(buf).await;
            buf = back;
            if read.unwrap() == 0 {
                break;
            }
            let (written, back) = stream.write_all(buf).await;
            buf = back;
            written.unwrap();
        }
        stream.shutdown().await.unwrap();
        peer
    }

    /// Sends `message` on `client`, closes its write side, and returns everything echoed back.
    async fn echo_through<S: GatotkacaStream>(mut client: S, message: &[u8]) -> Vec<u8> {
        let (written, _) = client.write_all(message.to_vec()).await;
        written.unwrap();
        client.shutdown().await.unwrap();
        read_all(&mut client).await
    }

    async fn tcp_accept_loop<N: GatotkacaNet>(net: N) {
        let listener = net.bind_tcp(any_port(), ListenOptions::new()).await.unwrap();
        let client = net.connect_tcp(listener.local_addr().unwrap()).await.unwrap();
        let client_addr = client.local_addr().unwrap();
        let (peer, echoed) = tokio::join!(echo_one(&listener), echo_through(client, b"tcp"));
        assert_eq!((peer, echoed.as_slice()), (client_addr, &b"tcp"[..]));
    }

    #[test]
    fn one_accept_loop_serves_tcp() {
        let (rt, net) = setup();
        rt.block_on(tcp_accept_loop(net));
    }

    #[cfg(unix)]
    mod unix {
        use std::os::unix::fs::FileTypeExt;

        use std::future::Future;

        use super::*;
        use crate::net::{GatotkacaUnixStream, UnixSocketAddr};

        /// A fresh directory for socket files, removed on drop. Short, as socket paths are limited to about 100 bytes.
        struct SocketDir(PathBuf);

        impl SocketDir {
            fn new(name: &str) -> Self {
                static NEXT: AtomicUsize = AtomicUsize::new(0);
                let unique = NEXT.fetch_add(1, Ordering::SeqCst);
                let dir = std::env::temp_dir().join(format!("gk-{}-{name}-{unique}", std::process::id()));
                std::fs::create_dir_all(&dir).unwrap();
                Self(dir)
            }

            fn addr(&self, name: &str) -> UnixSocketAddr {
                UnixSocketAddr::from_pathname(self.0.join(name)).unwrap()
            }
        }

        impl Drop for SocketDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        /// A Linux abstract name no other test or process uses.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        fn abstract_addr(name: &str) -> UnixSocketAddr {
            use std::os::linux::net::SocketAddrExt;
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let unique = NEXT.fetch_add(1, Ordering::SeqCst);
            UnixSocketAddr::from_abstract_name(format!("gatotkaca-{}-{name}-{unique}", std::process::id())).unwrap()
        }

        /// Runs `check` with the reference net on a fresh runtime. The checks are generic over `GatotkacaNet`, so only the
        /// facade's methods are in reach: tokio's own inherent methods of the same names cannot stand in for them.
        fn on_net<C, Fut>(check: C)
        where
            C: FnOnce(TokioNet, TokioFs) -> Fut,
            Fut: Future<Output = ()>,
        {
            let (rt, net) = setup();
            let fs = TokioFs::new(rt.handle());
            rt.block_on(check(net, fs));
        }

        async fn paths<N: GatotkacaNet>(net: N) {
            let dir = SocketDir::new("path");
            let addr = dir.addr("echo.sock");
            let listener = net.bind_unix(&addr).await.unwrap();
            assert_eq!(listener.local_addr().unwrap().as_pathname(), addr.as_pathname());
            assert!(std::fs::metadata(addr.as_pathname().unwrap()).unwrap().file_type().is_socket());
            let client = net.connect_unix(&addr).await.unwrap();
            assert!(client.local_addr().unwrap().is_unnamed(), "a client that did not bind is unnamed");
            assert_eq!(client.peer_addr().unwrap().as_pathname(), addr.as_pathname());
            let (peer, echoed) = tokio::join!(echo_one(&listener), echo_through(client, b"unix"));
            assert!(peer.is_unnamed());
            assert_eq!(echoed, b"unix");

            // As with std: the file stays after the listener, and binding over it is refused.
            drop(listener);
            assert!(matches!(net.bind_unix(&addr).await, Err(error) if error.kind() == io::ErrorKind::AddrInUse));
        }

        #[test]
        fn one_accept_loop_serves_unix_paths() {
            on_net(|net, _| paths(net));
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        async fn abstract_names<N: GatotkacaNet>(net: N) {
            use std::os::linux::net::SocketAddrExt;
            let addr = abstract_addr("stream");
            let listener = net.bind_unix(&addr).await.unwrap();
            assert_eq!(listener.local_addr().unwrap().as_abstract_name(), addr.as_abstract_name());
            let client = net.connect_unix(&addr).await.unwrap();
            let (_, echoed) = tokio::join!(echo_one(&listener), echo_through(client, b"abstract"));
            assert_eq!(echoed, b"abstract");
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        #[test]
        fn abstract_names_need_no_file() {
            on_net(|net, _| abstract_names(net));
        }

        async fn bad_addresses<N: GatotkacaNet>(net: N) {
            let dir = SocketDir::new("bad");
            let missing = net.connect_unix(&dir.addr("missing.sock")).await;
            assert!(matches!(missing, Err(error) if error.kind() == io::ErrorKind::NotFound));
            let unnamed = net.unbound_unix_datagram().unwrap().local_addr().unwrap();
            assert!(unnamed.is_unnamed());
            assert!(matches!(net.bind_unix(&unnamed).await, Err(error) if error.kind() == io::ErrorKind::InvalidInput));
            assert!(matches!(net.bind_unix_datagram(&unnamed).await, Err(error) if error.kind() == io::ErrorKind::InvalidInput));
        }

        #[test]
        fn bad_addresses_are_errors() {
            on_net(|net, _| bad_addresses(net));
        }

        async fn credentials<N: GatotkacaNet>(net: N) {
            let (client, server) = net.unix_stream_pair().unwrap();
            let cred = server.peer_cred().unwrap();
            // SAFETY: `getuid` and `getgid` only read the calling process's ids; they cannot fail.
            let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
            assert_eq!((cred.uid, cred.gid), (uid, gid));
            #[cfg(any(target_os = "linux", target_os = "android"))]
            assert_eq!(cred.pid, Some(std::process::id() as i32));
            assert_eq!(client.peer_cred().unwrap(), cred);
            assert!(!client.is_kernel_tls());
        }

        #[test]
        fn peer_credentials_are_this_process() {
            on_net(|net, _| credentials(net));
        }

        #[test]
        fn split_pair_reads_and_writes_at_once() {
            let (rt, net) = setup();
            let (client, server) = GatotkacaNet::unix_stream_pair(&net).unwrap();
            rt.block_on(split_echo(client, server, rt.handle()));
        }

        async fn zero_copy_unix<N: GatotkacaNet, F: GatotkacaFs<File = N::File>>(net: N, fs: F) {
            let contents = pattern(200_000);
            let file_on_disk = TempFile::new("unix-send-file", &contents);
            let file = fs.open(&file_on_disk.0).await.unwrap();
            let (client, server) = net.unix_stream_pair().unwrap();
            zero_copy_exchange(client, server, &file, &contents).await;
        }

        #[test]
        fn zero_copy_calls_deliver_every_byte_over_unix() {
            on_net(zero_copy_unix);
        }

        async fn datagram_paths<N: GatotkacaNet>(net: N) {
            let dir = SocketDir::new("dgram");
            let (a_addr, b_addr) = (dir.addr("a.sock"), dir.addr("b.sock"));
            let a = net.bind_unix_datagram(&a_addr).await.unwrap();
            let b = net.bind_unix_datagram(&b_addr).await.unwrap();
            assert_eq!(a.peer_addr().unwrap_err().kind(), io::ErrorKind::NotConnected);

            let (sent, back) = a.send_to(b"one".to_vec(), &b_addr).await;
            assert_eq!((sent.unwrap(), back.as_slice()), (3, &b"one"[..]));
            let (received, buf) = b.recv_from(Vec::with_capacity(64)).await;
            let (read, from) = received.unwrap();
            assert_eq!((read, buf.as_slice()), (3, &b"one"[..]));
            assert_eq!(from.as_pathname(), a_addr.as_pathname(), "the sender's path, so b can reply");

            // Reply to the address just received, borrowed.
            let (sent, back) = b.send_bytes_to(Bytes::from_static(b"reply"), &from).await;
            assert_eq!((sent.unwrap(), &back[..]), (5, &b"reply"[..]));
            // Truncated to the spare capacity; with none, dropped whole, and the next arrives intact.
            let (received, buf) = a.recv_from(Vec::with_capacity(2)).await;
            assert_eq!((received.unwrap().0, buf.as_slice()), (2, &b"re"[..]));
            for message in [&b"dropped"[..], b"kept"] {
                let (sent, _) = b.send_to(message.to_vec(), &a_addr).await;
                sent.unwrap();
            }
            let (received, buf) = a.recv_from(Vec::new()).await;
            assert_eq!((received.unwrap().0, buf.len()), (0, 0));
            let (received, buf) = a.recv(Vec::with_capacity(64)).await;
            assert_eq!((received.unwrap(), buf.as_slice()), (4, &b"kept"[..]));

            // An unbound sender is unnamed, and a connected one uses `send`.
            let anonymous = net.unbound_unix_datagram().unwrap();
            anonymous.connect(&b_addr).await.unwrap();
            assert_eq!(anonymous.peer_addr().unwrap().as_pathname(), b_addr.as_pathname());
            let (sent, _) = anonymous.send(b"anon".to_vec()).await;
            sent.unwrap();
            let (received, _) = b.recv_from(Vec::with_capacity(64)).await;
            assert!(received.unwrap().1.is_unnamed());
            let (sent, back) = anonymous.send_bytes(Bytes::from_static(b"anon bytes")).await;
            assert_eq!((sent.unwrap(), &back[..]), (10, &b"anon bytes"[..]));
            let (received, buf) = b.recv_from(Vec::with_capacity(64)).await;
            assert_eq!((received.unwrap().0, buf.as_slice()), (10, &b"anon bytes"[..]));
        }

        #[test]
        fn unix_datagrams_on_paths() {
            on_net(|net, _| datagram_paths(net));
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        async fn datagram_abstract<N: GatotkacaNet>(net: N) {
            use std::os::linux::net::SocketAddrExt;
            let (a_addr, b_addr) = (abstract_addr("dgram-a"), abstract_addr("dgram-b"));
            let a = net.bind_unix_datagram(&a_addr).await.unwrap();
            let b = net.bind_unix_datagram(&b_addr).await.unwrap();
            let (sent, _) = a.send_to(b"abstract".to_vec(), &b_addr).await;
            sent.unwrap();
            let (received, buf) = b.recv_from(Vec::with_capacity(64)).await;
            let (_, from) = received.unwrap();
            assert_eq!((buf.as_slice(), from.as_abstract_name()), (&b"abstract"[..], a_addr.as_abstract_name()));
            a.connect(&b_addr).await.unwrap();
            let (sent, _) = a.send(b"connected".to_vec()).await;
            sent.unwrap();
            let (received, buf) = b.recv(Vec::with_capacity(64)).await;
            assert_eq!((received.unwrap(), buf.as_slice()), (9, &b"connected"[..]));
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        #[test]
        fn unix_datagrams_on_abstract_names() {
            on_net(|net, _| datagram_abstract(net));
        }

        async fn datagram_pair<N: GatotkacaNet>(net: N) {
            let (a, b) = net.unix_datagram_pair().unwrap();
            let (sent, _) = a.send(b"ping".to_vec()).await;
            sent.unwrap();
            let (received, buf) = b.recv(Vec::with_capacity(16)).await;
            assert_eq!((received.unwrap(), buf.as_slice()), (4, &b"ping"[..]));
        }

        #[test]
        fn unix_datagram_pair_is_connected() {
            on_net(|net, _| datagram_pair(net));
        }
    }

    #[cfg(unix)]
    mod tls {
        use std::sync::Arc;

        use tokio_rustls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
        use tokio_rustls::rustls::{self, ClientConfig, RootCertStore, ServerConfig};
        use tokio_rustls::{TlsAcceptor, TlsConnector};

        use super::*;

        /// A server acceptor and a client connector that trusts it, for `localhost`.
        fn tls_pair() -> (TlsAcceptor, TlsConnector) {
            let issued = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
            let cert = issued.cert.der().clone();
            let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(issued.signing_key.serialize_der()));
            // ring builds without the C toolchain aws-lc needs; its missing post-quantum groups do not matter to a test.
            #[allow(deprecated)]
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let server = ServerConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![cert.clone()], key)
                .unwrap();
            let mut roots = RootCertStore::empty();
            roots.add(cert).unwrap();
            let client = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
            (TlsAcceptor::from(Arc::new(server)), TlsConnector::from(Arc::new(client)))
        }

        #[test]
        fn accept_tls_serves_owned_io_split_and_send_file() {
            let (rt, net) = setup();
            let handle = rt.handle();
            let (acceptor, connector) = tls_pair();
            let contents = pattern(100_000);
            let file_on_disk = TempFile::new("tls-send-file", &contents);
            rt.block_on(async {
                let listener = net.bind_tcp(any_port(), ListenOptions::new()).await.unwrap();
                let addr = listener.local_addr().unwrap();
                let server_net = net.clone();
                let path = file_on_disk.0.clone();
                let server_handle = handle.clone();
                let server = handle.spawn(async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    let tls = server_net.accept_tls(&acceptor, stream).await.unwrap();
                    assert!(!tls.is_kernel_tls(), "the tokio reference runs TLS in user space");
                    let (mut read, mut write) = tls.into_split();
                    let (received, buf) = read.read(Vec::with_capacity(64)).await;
                    assert_eq!(received.unwrap(), 4);
                    let (written, _) = write.write_all(buf).await;
                    written.unwrap();
                    let file = TokioFs::new(server_handle).open(&path).await.unwrap();
                    write.send_file(&file, 10, 50_000).await.unwrap();
                    write.shutdown().await.unwrap();
                });

                {
                    // The client is plain tokio-rustls; its extension traits stay in this block, clear of the facade's methods.
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
                    let mut client = connector.connect(ServerName::try_from("localhost").unwrap(), tcp).await.unwrap();
                    client.write_all(b"ping").await.unwrap();
                    let mut echoed = [0u8; 4];
                    client.read_exact(&mut echoed).await.unwrap();
                    assert_eq!(&echoed, b"ping");
                    let mut rest = Vec::new();
                    client.read_to_end(&mut rest).await.unwrap();
                    assert!(rest == contents[10..50_010], "send_file over TLS sent other bytes");
                }
                server.await.unwrap();
            });
        }

        #[test]
        fn a_failed_handshake_is_an_error() {
            let (rt, net) = setup();
            let (acceptor, _) = tls_pair();
            rt.block_on(async {
                let (mut client, server) = pair(&net).await;
                let (written, _) = client.write_all(b"GET / HTTP/1.1\r\n\r\n".to_vec()).await;
                written.unwrap();
                let error = net.accept_tls(&acceptor, server).await.unwrap_err();
                assert!(error.stream.is_none(), "the handshake began, so the socket is gone");
                // The cause is the source, not repeated in the message, so an error chain prints it once.
                assert_eq!(error.to_string(), "TLS accept failed");
                let cause = std::error::Error::source(&error).unwrap().to_string();
                assert_eq!(io::Error::from(error).to_string(), cause, "the conversion keeps the cause");
            });
        }
    }
}
