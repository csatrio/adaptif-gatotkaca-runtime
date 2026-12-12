# adaptif-gatotkaca-runtime: guide for agents

This crate is a **uniform facade over execution models** for the adaptif-gatotkaca engine. It holds only traits, a few types,
and one macro. Crates built on it (Python, Node.js and SQLite bindings, servers, telemetry) call the facade and never name an
executor. An **implementation** crate plugs a real executor in behind it: tokio, a plain thread pool, a thread-per-core runtime.

This guide is for agents working on this crate or writing an implementation of it. The doc comments on each trait are the
source of truth; this file is the map.

## Ground rules

- **Interface only.** No executor in `[dependencies]`, and no implementation ships in this crate, not even behind a feature.
  The dependencies are `bytes`, whose `Bytes` is the shared buffer of the zero-copy calls (re-exported as `crate::bytes`), and
  `adaptif-gatotkaca-threadpool` with `default-features = false`, for the `BlockingExecutor` trait that `blocking_pool` names.
  The pool itself is never compiled here. tokio and tokio-util are dev-dependencies, used to prove the traits fit a real executor.
- **No `dyn`.** Every trait is generic, with associated types and `impl Future` returns. Calls go straight to the executor. Do
  not add object-safe variants, boxing, or `Box<dyn Future>`.
- **`std` types and `bytes::Bytes` only** in public signatures (`Future`, `Duration`, `Instant`, `io::Result`, `RawFd` /
  `RawSocket`, `Bytes`). No executor types.
- **`unsafe` is documented.** Lints deny `unsafe_op_in_unsafe_fn`, undocumented `unsafe` blocks and `unsafe fn` without a
  `# Safety` section. Every `unsafe` block carries a `// SAFETY:` comment.
- **Every public item has a doc comment** (`missing_docs` warns). Docs say what an implementation must guarantee.
- MSRV 1.89, edition 2024, 140-column rustfmt.

## Layout

| Path | Contents |
|---|---|
| `src/lib.rs` | Crate docs, module list and the `bytes` re-export. Keep it thin. |
| `src/runtime.rs` | `OwnedRuntime`, `GatotkacaRuntime<R>`, `ShutdownResult`, `GatotkacaRuntimeHandle` (with `blocking_pool`), `GatotkacaJoinHandle` |
| `src/timers.rs` | `GatotkacaTimer`, `GatotkacaInterval`, `GatotkacaTimerTask`, `GatotkacaDeadline`, `DeadlineTimeout`, `DeadlineElapsed` |
| `src/cancellation.rs` | `GatotkacaCancellationToken` |
| `src/signals.rs` | `Signal`, `GatotkacaSignals`, `GatotkacaSignalListener` |
| `src/readiness.rs` | `RawSource`, `GatotkacaReadiness`, `GatotkacaRegistration` (the level contract is in its module docs) |
| `src/task_local.rs` | `GatotkacaTaskLocal` |
| `src/fs.rs` | `GatotkacaFs`, `GatotkacaFile`, `GatotkacaReadDir`, `GatotkacaDirEntry`, `OpenOptions` (buffer and cancellation contract in its module docs) |
| `src/net.rs` | `GatotkacaNet`, `GatotkacaListener`, `GatotkacaStreamRead`, `GatotkacaStreamWrite`, `GatotkacaStream`, `GatotkacaTcpStream`, `GatotkacaUnixStream`, `GatotkacaDatagramSocket`, `ListenOptions`, `TlsAcceptError`, `UnixSocketAddr`, `UnixCredentials` (two I/O styles and the zero-copy rule in its module docs) |
| `src/io.rs` | `GatotkacaAsyncRead`, `GatotkacaAsyncWrite`: tokio-style poll traits over `&mut [u8]` |
| `src/macros.rs` | `declare_runtime!`, the typed process-wide singleton |
| `src/tests/tokio_impl.rs` | **Reference implementation** of every trait on tokio. Read it first when implementing. |
| `src/tests/fs_impl.rs` | **Reference `fs` implementation**: `std::fs` through an `Offload` strategy, on tokio's blocking pool (`TokioFs`) or inline (`InlineFs`) |
| `src/tests/net_impl.rs` | **Reference `net` implementation**: `TokioNet` over tokio sockets; TLS through tokio-rustls (unix) |
| `src/tests.rs` | Behaviour tests against the reference implementation |

## How the pieces connect

```text
OwnedRuntime ──handle()──▶ GatotkacaRuntimeHandle ──spawn()──────────▶ JoinHandle<T>: GatotkacaJoinHandle
   │                          ├─spawn_local(make)──▶ JoinHandle<T> (future built and polled on one pinned thread)
   │                          ├─spawn_on(i) / spawn_local_on(i)──▶ JoinHandle<T> (placement: hint / exact)
   │                          ├─worker_count / current_worker / yield_now / consume_budget / unconstrained
   │                          ├─timer()──────▶ GatotkacaTimer ──run_after / run_every──▶ TimerTask
   │                          │                                ──interval()───────────▶ Interval
   │                          │                                ──deadline()───────────▶ Deadline ──timeout()──▶ DeadlineTimeout
   │                          ├─signals()────▶ GatotkacaSignals ──listen()─────────────▶ Listener
   │                          ├─readiness()──▶ GatotkacaReadiness ──register(raw)──────▶ Registration: readable / writable / clear_*
   │                          └─shutdown_token()──▶ GatotkacaCancellationToken
   └─ wrapped by GatotkacaRuntime<R>, made global by declare_runtime!(R)

GatotkacaTaskLocal stands alone: keys are statics the implementation declares.
GatotkacaFs stands alone too: chosen separately from the handle, so any runtime can pair with any filesystem.
   GatotkacaFs ──open / create / open_with──▶ File: positional (&self) + cursor (&mut self) + read_bytes_at / write_bytes_at
               ├─read_dir──▶ ReadDir ──next_entry──▶ DirEntry
               └─read / write / copy / rename / remove_* / create_dir* / metadata / … (all of std::fs)
GatotkacaNet stands alone the same way, paired with one fs through its `File` type.
   GatotkacaNet ──bind_tcp──▶ TcpListener ──accept──▶ TcpStream: poll + owned I/O, write_bytes(_vectored), send_file, into_split
                ├─connect_tcp──▶ TcpStream ──accept_tls(acceptor)──▶ TlsStream (kernel TLS where possible)
                ├─bind_udp──▶ UdpSocket: send_to / recv_from / send / recv / send_bytes_to / send_bytes
                ├─bind_unix──▶ UnixListener ──accept──▶ UnixStream: as TcpStream, plus peer_cred   (unix only)
                ├─connect_unix / unix_stream_pair──▶ UnixStream
                ├─bind_unix_datagram / unbound_unix_datagram / unix_datagram_pair──▶ UnixDatagram
Listeners of every family are GatotkacaListener and datagram sockets GatotkacaDatagramSocket; only `Addr` differs.
                └─resolve
Zero-copy buffers are bytes::Bytes everywhere, so a file read goes to a socket send as is.
```

Execution flow, the same on every executor:

1. `rt::install(MyRuntime::create())` at startup. `create()` returns a running runtime with no configuration; implementations
   offer their own constructors for settings.
2. Host threads (`main`, Python, Node, plain threads) enter through `rt::get().block_on(..)`.
3. Inside, work fans out through the handle: `spawn`, `spawn_local`, `spawn_blocking`, timers, signals. Blocking work inside a task uses
   `block_in_place`.
4. `rt::get().shutdown(timeout)`: graceful, then forced.

## Implementing the interface

Define these types, usually in your own crate:

| You write | Implements | tokio reference uses |
|---|---|---|
| runtime | `OwnedRuntime` | `TokioRuntime` (runtime in an `RwLock<Option<_>>`, so `shutdown(&self)` can take it) |
| handle | `GatotkacaRuntimeHandle` and usually `GatotkacaTimer` | `TokioHandle` (handle plus shared shutdown state) |
| blocking pool | `BlockingExecutor` (from `adaptif-gatotkaca-threadpool`), the `BlockingPool` type | `TokioBlockingPool`: `spawn_blocking` behind the trait; `is_shutdown` from the handle's shared state |
| join handle | `GatotkacaJoinHandle` + `Future<Output = Result<T, JoinError>>` | `tokio::task::JoinHandle<T>` |
| join error | `std::error::Error + Send + Sync` | `tokio::task::JoinError` |
| sleep, timeout, elapsed | futures and error | `tokio::time::{Sleep, Timeout, error::Elapsed}` |
| interval | `GatotkacaInterval` | `tokio::time::Interval` |
| timer task | `GatotkacaTimerTask` | `TokioTimerTask` (aborts on drop) |
| cancellation token | `GatotkacaCancellationToken` | `tokio_util::sync::CancellationToken` |
| signals, listener | `GatotkacaSignals`, `GatotkacaSignalListener` | `TokioSignals`, `TokioSignalListener` |
| task-local key | `GatotkacaTaskLocal` | `tokio::task::LocalKey<T>` |
| readiness, registration | `GatotkacaReadiness`, `GatotkacaRegistration` | `TokioReadiness`, `TokioRegistration` (`AsyncFd` over a borrowed fd, unix only) |
| deadline | `GatotkacaDeadline` (pinned) | `TokioDeadline` (a `Sleep` held inline and pin-projected, reset on arm) |
| unconstrained future | `Future` (`GatotkacaRuntimeHandle::Unconstrained<F>`) | `tokio::task::coop::Unconstrained<F>` |
| filesystem (optional, standalone) | `GatotkacaFs`, `GatotkacaFile`, `GatotkacaReadDir`, `GatotkacaDirEntry` | `StdFs<X>`, `StdFile<X>`, … in `fs_impl.rs` |
| networking (optional, standalone) | `GatotkacaNet`, `GatotkacaListener`, `GatotkacaStream*`, `GatotkacaTcpStream`, `GatotkacaUnixStream`, `GatotkacaDatagramSocket` | `TokioNet` in `net_impl.rs`; tokio's own socket types (TCP, UDP, Unix) implement the traits |

### Behaviour every implementation must provide

Consumers rely on these, so every executor has to behave the same way. The tests in `src/tests.rs` check each one.

**Runtime**
- `block_on` is for callers outside the runtime. On a runtime worker it should panic instead of deadlocking.
- `handle()` is a cheap clone and works from any thread.
- `shutdown(timeout)` runs in this order: refuse new work; cancel the root shutdown token; wait up to `timeout` (`None` means
  forever) for all spawned work, including timer tasks; abort the rest. It returns `Clean`, `TimedOut`, or `AlreadyShutDown`
  on later calls. Started blocking work cannot be aborted.
- After shutdown begins, `spawn` and `spawn_blocking` return join handles that resolve to a cancellation error. The work never
  runs.

**Blocking pool**
- `blocking_pool()` is the runtime's blocking work as `BlockingExecutor`. Its `spawn` is `spawn_blocking`: tracked by shutdown,
  refused after shutdown begins. `spawn_mandatory` may run work still queued at shutdown, where the implementation can promise it.
  `is_my_pool` is `false` on every handle; `is_shutdown` follows the runtime.

**Handle and join handles**
- A panic in spawned work becomes a `JoinError`. The runtime keeps running.
- Dropping a join handle **detaches** the task. `abort()` cancels it, and the handle then resolves to a cancellation error.
- `spawn_local(make)` takes a `Send` factory and works from any thread. The handle forwards `make` to a thread it chooses;
  `make` builds the future there, and the future is polled and dropped only on that thread. Join handle, panic, abort and
  shutdown rules are those of `spawn`; after shutdown begins `make` never runs. The reference wraps tokio-util
  `LocalPoolHandle::spawn_pinned_by_idx` (pool started on first use) and returns tokio-util's join handle: one task per local
  spawn. A tracker token taken at spawn makes shutdown wait for it; shutdown aborts the rest through stored abort handles,
  since `shutdown_background` does not reach the pool's runtimes.
- `block_in_place` frees the worker if it can, or runs the work in place. It never panics, including inside a local task.
- `shutdown_token()` returns a **child** of the root token, so cancelling it never shuts the runtime down.

**Placement and budget**
- `worker_count()` is at least 1 and fixed; `spawn_on` / `spawn_local_on` panic for `i >= worker_count()`.
- `spawn_local_on(i, make)` is **exact**: `make` runs on worker `i`, and the future is polled and dropped only there. Each index
  is one thread, and different indices are different threads. The reference passes the index to tokio-util
  `spawn_pinned_by_idx`, with one pool thread per worker; its `spawn_local` picks an index round robin.
- `spawn_on(i, future)` is a **hint**: thread-per-core executors run the future on worker `i`; tokio runs it anywhere.
- `current_worker()` is `Some(i)` inside `spawn_local_on(i)` work, `None` on host and blocking-pool threads.
- `consume_budget` yields once the task's budget is used up, so a busy loop lets other tasks on its worker run;
  `unconstrained` lifts the budget; `has_budget_remaining` is `true` where there is no budget.

**Timers**
- `timer()`, `sleep`, `timeout` and `interval` work when called from any thread, not only inside a task. tokio does this by
  entering the handle's context in each constructor.
- An interval's first tick is immediate. Missed ticks are **skipped**, never burst.
- `run_after` and `run_every` spawn through the handle, so shutdown tracks them. `run_every` first fires after one period. A
  panicking callback ends that timer only.
- Dropping a timer task **cancels** it. `detach()` lets it run on.
- `reset_immediately` / `reset_after` / `reset_at` move only the next tick; the period stays.
- A deadline starts disarmed and is **pinned** (`self: Pin<&mut Self>`), like tokio's `Sleep` and monoio's `Deadline`, so
  no implementation boxes it; callers pin it once with `std::pin::pin!`. Disarming should be a store. `poll_expired` is
  `Pending` while disarmed, `Ready` once the armed expiry has
  passed and on every poll after until re-armed or disarmed; expiry does not disarm. `timeout(after, f)` arms, polls `f`
  first, and disarms when it resolves or is dropped. `DeadlineTimeout` lives in the facade, so it is `Send` whenever `f` is.

**Cancellation**
- Clones share state. Cancelling a parent cancels its children, but not the reverse. `cancelled()` owns its token (`'static`)
  and completes at once if the token is already cancelled.

**Signals**
- Install a handler only on first `listen` or `ctrl_c`, so Python and Node keep their own Ctrl-C handling.
- An unsupported signal returns `io::ErrorKind::Unsupported`. `Hangup` is Unix only.
- Deliveries between `recv` calls may merge into one. `recv` returns `None` once no more can arrive.

**Readiness** (full contract: `src/readiness.rs` module docs)
- `register` is `unsafe`: the caller keeps the raw fd / socket open, as the same object, until the registration is dropped.
  The registration borrows it; dropping the registration deregisters it and closes nothing.
- **Level semantics.** A wait keeps resolving at once until the caller, after a `WouldBlock`, calls `clear_readable` /
  `clear_writable`. Waiting never consumes readiness.
- **Clearing never loses a wake-up.** If the object is ready at the OS level when `clear_*` runs, or becomes ready later, the
  next wait resolves. Over an edge-triggered poller (tokio, mio) check the level when clearing: the reference takes tokio's
  ready guard first, then a zero-timeout `poll(2)`, and clears only if the fd is not ready.
- An object already ready at registration wakes the first wait. End of file, hang-up and errors count as ready.
- `register` works from any thread and fails once shutdown has begun. One live registration per source; one waiter per
  direction.
- Windows: mio cannot register foreign sockets, so a Windows implementation needs its own poller (for example a `WSAPoll`
  thread over the registered sockets, woken by a socket pair when the set changes). The reference returns `Unsupported`.

**Filesystem** (full contract: `src/fs.rs` module docs)
- Mirrors `std::fs` one for one, returning std's own types; error kinds are the OS's, as std reports them.
- **Owned buffers.** Reads and writes take a `Vec<u8>` and return it with the result, on success and on error. Reads fill
  spare capacity (`capacity - len`) after the existing contents; no spare capacity reads `Ok(0)`. Writes write `buf[..]`.
  Only if the call cannot run at all (runtime gone) may the buffer come back empty.
- Futures are `Send` and lazy. Dropping one does not undo a started operation; a cancelled cursor call leaves the cursor
  unspecified. `next_entry` is cancel-safe: the reference parks fetched entries in a queue so a dropped call loses none.
- Positional calls (`&self`) ignore the cursor and may run concurrently; whether they move it is platform-defined (Windows
  does). Cursor calls (`&mut self`) behave like `Read` / `Write` / `Seek` on a `File`. An implementation with no OS cursor
  (io_uring) keeps its own. `try_clone` shares cursor and lock.
- Blocking calls (`lock`, large reads) must not stall other tasks unless the implementation is explicitly inline.

**Shared bytes**
- The zero-copy calls take and return `bytes::Bytes`. Memory of the implementation's own (a registered buffer that returns
  to its pool on drop) becomes a `Bytes` through `Bytes::from_owner`; the owner must be `Send`. Code in this crate names it
  `crate::bytes::Bytes`, the re-export.

**Networking** (full contract: `src/net.rs` module docs)
- Standalone like `fs`; built by the implementation's constructor (the reference takes the runtime handle). Every method
  works from any thread: the reference runs connect and resolve as runtime tasks and enters the handle for bind.
- Streams implement the poll traits; owned-buffer and zero-copy methods have defaults over them. Datagram sockets'
  `send_bytes_to` / `send_bytes` default to copying into the owned sends. Owned reads fill spare
  capacity, and no spare capacity returns `Ok(0)` at once. Writes write `buf[..]`. The buffer comes back on success and on error.
- **Override the owned `read`.** The default zeroes the spare capacity per call (`poll_read` takes `&mut [u8]`). The
  reference reads into uninitialised memory with tokio's `read_buf`; a completion-based implementation submits the buffer
  (monoio: `buf.slice_mut(len..)`, since its `Vec` reads start at index 0).
- `write_bytes_vectored` writes all buffers in order; the default needs no allocation per call. The trickle-sink test drives
  its partial and `Interrupted` paths.
- **Zero copy is an optimisation.** `write_bytes`, `send_file`, `send_bytes_to` / `send_bytes`, `read_bytes_at` / `write_bytes_at` give the
  same results everywhere; tokio copies. An implementation that hands pages to the kernel keeps its own clone until the
  zero-copy notification. `send_file` takes the paired `File` type (`GatotkacaNet::File`), so an implementation uses its own
  file handle with no `dup`; a file shorter than the range is `UnexpectedEof`, an overflowing range `InvalidInput`.
- `accept_tls` runs the handshake; kernel TLS where possible, user-space TLS otherwise, the same stream type either way
  (`GatotkacaStream::is_kernel_tls` tells; it defaults to `false`). `TlsAcceptError::stream` is the untouched socket only if
  nothing was read or written.
- `accept` is cancel-safe. `ListenOptions::reuse_port` is unix only (`Unsupported` elsewhere). `bind_tcp` sets
  `SO_REUSEADDR` on unix, as std does.
- Datagram sockets (UDP, Unix) take `&self` and borrow addresses. A datagram longer than the spare capacity is truncated;
  with no spare capacity it is dropped whole.
  Receives fill uninitialised spare capacity (the reference uses `recv_buf*`).

**Unix-domain sockets** (unix targets only; full contract: `src/net.rs`)
- Addresses are std's `UnixSocketAddr`: a path, an abstract name (Linux) or unnamed. tokio's address wraps it, so its
  conversion is a move; monoio's holds a `sockaddr_un` inline, so convert with `UnixSocketAddr::from_pathname` /
  `from_abstract_name` (no allocation) and, for unnamed peers (most accepted clients), clone one cached unnamed address
  instead of making it each time.
- `bind_unix` and `bind_unix_datagram` reject an unnamed address with `InvalidInput` (Linux would autobind). A path that
  exists is `AddrInUse`; dropping the socket leaves the file, as std does. Pairs and unbound sockets never wait, so those
  constructors are not `async`.
- Datagram `send_to` and `connect` take paths and abstract names. tokio's calls take paths only, so the reference uses std's
  `send_to_addr` / `connect_addr` on a borrowed std view of the descriptor inside `async_io`; monoio's `send_to` also takes a
  path only, and needs a `sockaddr_un` variant for abstract destinations.
- `peer_cred` is the kernel's record of the peer at connect: uid, gid and, where the platform has it, pid.
- No zero copy on Unix sockets in Linux: `write_bytes` sends from the shared buffer with one kernel copy. `send_file` splices
  where the implementation has a splice sink for Unix streams (monoio has one for TCP only today) and copies otherwise.
- Tests call the facade through generic functions (`N: GatotkacaNet`): tokio's inherent methods share names with the
  traits' and would otherwise be picked silently.

**Task-locals**
- Interface only: the implementation chooses how keys are declared and stored. `with` panics outside a scope, and `try_with`
  returns `None` there.

### Thread-per-core executors

The traits require `Send + Sync`. A thread-per-core executor may satisfy them with `unsafe impl Send`/`Sync` only under the
contract in README.md, "Implementing for a thread-per-core runtime". In short: handles forward work to the thread that owns
it; thread-bound futures are polled only on that thread; wakers are thread-safe; drop is safe anywhere; and `block_on`
serves foreign threads.

## Changing this crate

- Add behaviour by extending a trait, with associated types and no boxing. Then update `src/tests/tokio_impl.rs` and add a test
  to `src/tests.rs` that pins down the behaviour.
- Timing tests run against real time. Leave wide margins (periods of 50 ms or more) so they pass on a loaded CI machine.
- Record public API changes under `## [Unreleased]` in `CHANGELOG.md` (Keep a Changelog format).
- Before finishing:

```sh
cargo fmt --all
cargo clippy --all-targets -- -D warnings
cargo test
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
# Pure Rust, so plain cross checks work (needs `rustup target add x86_64-pc-windows-msvc`):
cargo clippy --target x86_64-pc-windows-msvc --all-targets -- -D warnings
```
