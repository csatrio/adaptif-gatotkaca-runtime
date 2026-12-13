# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0] - 2026-12-13

The runtime handle hands out the thread pool interface (`blocking_pool`), and the filesystem stat calls return an
associated `Metadata` type instead of std's, so completion-based implementations can stat with their own calls. Breaking for
implementors: see Changed.

### Added

- `GatotkacaRuntimeHandle::blocking_pool()`, with the associated type `BlockingPool`: the runtime's blocking pool as
  `adaptif_gatotkaca_threadpool::BlockingExecutor`. Code written against the thread pool interface runs its blocking work on the
  runtime. An implementation shares its own pool (monoio's `GkThreadPool`) or adapts its `spawn_blocking` (tokio). `is_shutdown`
  follows the runtime's shutdown, and `spawn` is refused after shutdown as `spawn_blocking` is.
- `adaptif-gatotkaca-threadpool` is a dependency with `default-features = false`: the trait only, no pool.

### Changed

- Breaking for implementors: `GatotkacaRuntimeHandle` has the new associated type `BlockingPool` and the method `blocking_pool`.
  Every handle implements them (see Added).
- Breaking for implementors and callers: the stat calls return an associated `Metadata` type instead of std's. `GatotkacaFs`,
  `GatotkacaFile` and `GatotkacaDirEntry` each have `type Metadata: GatotkacaMetadata`. The new trait `GatotkacaMetadata`
  has `len`, `is_dir`, `is_file`, `is_symlink`, `readonly`, `modified`, `accessed` and `created`. std's `Metadata` implements
  it. `permissions()` is no longer on the metadata: use `readonly()`, or a directory entry's `file_type()`. Completion-based
  implementations can now stat with their own calls (io_uring `statx`) without converting to std's type.

## [0.5.0] - 2026-12-06

Unix-domain sockets complete `net` (TCP, UDP and Unix on one set of traits), the zero-copy calls use `bytes::Bytes` directly,
and every trait was checked against the monoio-gatotkaca-zc engine and tokio to remove what the facade itself cost them.
Breaking for implementors and callers: see Changed and Removed.

### Added

- `bytes` is a dependency, re-exported as `adaptif_gatotkaca_runtime::bytes`: `bytes::Bytes` is the shared buffer of every
  zero-copy call. Callers get the whole `bytes` API (`split_to`, `Buf`, `BytesMut::freeze`) on what the facade returns,
  and an implementation wraps memory of its own (a registered buffer) with `Bytes::from_owner`.
- `GatotkacaDatagramSocket::send_bytes`: the connected-socket counterpart of `send_bytes_to`.
- Defaults for `GatotkacaDatagramSocket::send_bytes_to` and `send_bytes` (copy into the owned sends), as streams have for
  `write_bytes`; and for `GatotkacaInterval::reset`, `reset_immediately` and `reset_after`, over `reset_at`.

- Unix-domain sockets in `net` (unix targets), completing TCP, UDP and Unix:
  - `GatotkacaNet::bind_unix`, `connect_unix`, `unix_stream_pair`, `bind_unix_datagram`, `unbound_unix_datagram` and
    `unix_datagram_pair`, with the associated types `UnixListener`, `UnixStream` and `UnixDatagram`.
  - Addresses are std's `std::os::unix::net::SocketAddr`, re-exported as `UnixSocketAddr`: paths and, on Linux, abstract
    names, in one type that tokio wraps at no cost and monoio converts with one fixed-size copy.
  - `GatotkacaUnixStream`: local and peer addresses, and `peer_cred` returning `UnixCredentials` (uid, gid, pid).
  - Streams get everything TCP streams have (poll and owned I/O, `write_bytes(_vectored)`, `send_file`, `into_split`).
    Linux has no zero copy on Unix sockets, so the zero-copy calls send from the shared buffer with one kernel copy.
- Reference: tokio's Unix types. Unix datagram `send_to` and `connect` use std's address-based calls on a borrowed view of
  the descriptor inside tokio's `async_io`, so abstract names work with no extra syscall.

- `GatotkacaStreamWrite::write_bytes_vectored(Vec<Bytes>)`: header and body in one send (`writev`, a `SEND_ZC` chain). The
  default writes up to 32 slices per `poll_write_vectored` from a stack array, with no allocation per call.
- `GatotkacaNet::File` and `GatotkacaStreamWrite::File`: the file type `send_file` sends from, paired with the `fs`
  implementation.

### Changed

- The zero-copy calls take and return `bytes::Bytes`: `read_bytes_at`, `write_bytes_at`, `write_bytes`,
  `write_bytes_vectored`, `send_bytes_to`. The associated `Bytes` types of `GatotkacaFile`, `GatotkacaNet`,
  `GatotkacaStreamWrite` and `GatotkacaDatagramSocket` are gone, and with them every `Bytes = Self::Bytes` bound.
- `GatotkacaFs::write` takes `impl Into<Bytes>` instead of `impl AsRef<[u8]> + Send + 'static`: `Vec<u8>`, `String`,
  `&'static [u8]` and `&'static str` convert with no copy, and a completion-based implementation submits the buffer as is
  instead of copying it into one it owns. A byte-string literal is passed as a slice (`&b"..."[..]`).

- `GatotkacaTcpListener` is now `GatotkacaListener`, with an associated `Addr` (`SocketAddr` for TCP, `UnixSocketAddr` for
  Unix): one accept loop serves both. Its `Stream` is any `GatotkacaStream`.
- `GatotkacaUdpSocket` is now `GatotkacaDatagramSocket`, with an associated `Addr`; `connect`, `send_to` and `send_bytes_to`
  borrow the address (`&Self::Addr`), so replying to one peer many times copies nothing.

- `GatotkacaDeadline` is pinned, like tokio's `Sleep` and monoio's `Deadline` underneath it: every method takes
  `self: Pin<&mut Self>` (`is_armed` takes `&self`), and the `Unpin` and `Sync` bounds are gone. Neither engine has to box
  the timer any more; pin it once with `std::pin::pin!`. `DeadlineTimeout` holds a `Pin<&mut D>`.
- `send_file` takes `&Self::File` instead of any `GatotkacaFile`. Splice needs the engine's own file handle, which outlives a
  dropped transfer; with a foreign file type, monoio had to `dup` and close the descriptor on every transfer.
- `send_file` returns `InvalidInput` when `offset + len` overflows (it panicked in debug builds); so does
  `GatotkacaFile::read_bytes_at`, whose default now also never returns more than `len` bytes.
- `GatotkacaNet::accept_ktls` is now `accept_tls`, and `KtlsAcceptError` is `TlsAcceptError`: the handshake gives kernel TLS
  where it can and user-space TLS otherwise (always, on tokio), so the old names promised what they did not deliver.
- `TlsAcceptError` displays as "TLS accept failed" only; the cause stays its `source`, so an error chain prints it once.
- `is_kernel_tls` is a provided method of `GatotkacaStream` (default `false`); `TlsStream` is a plain `GatotkacaStream`.
- `yield_now` moved from `GatotkacaTimer` to `GatotkacaRuntimeHandle`, next to the other scheduler calls (`consume_budget`,
  `unconstrained`).
- The tokio reference runs each local task as one task on the pool (tokio-util's), not two: a tracker token taken at spawn
  makes shutdown wait for it, and stored abort handles let shutdown abort it.
- UDP receives with no spare capacity receive and drop the whole datagram, following the truncation rule (it was
  unspecified).
- The tokio reference reads into the uninitialised spare capacity (`read_buf`, `recv_buf*`), with no zeroing, and holds
  its deadline's `Sleep` inline instead of in a `Box`.

### Removed

- `GatotkacaTlsStream`: folded into `GatotkacaStream::is_kernel_tls`.
- `GatotkacaFile::as_fd`: `send_file` takes the paired file type now, and nothing else in the facade used it.
- `GatotkacaBytes`: the facade uses `bytes::Bytes` directly, and the `bytes` path is now the crate itself, re-exported. The trait cost every
  implementation a newtype (the orphan rule kept it from implementing the trait for `bytes::Bytes`), and gave nothing a
  `Bytes` cannot do: the trait required `Send`, so pooled memory had to be shareable anyway, which `Bytes::from_owner` covers.

## [0.4.0] - 2026-12-06

Tagged in the repository but not published to crates.io; 0.5.0 replaces it.

Brings the facade up to what the thread-per-core monoio engine (monoio-gatotkaca-zc and its tokio shim) offers, while tokio
still implements every part. Breaking for implementors: `GatotkacaRuntimeHandle`, `GatotkacaTimer`, `GatotkacaInterval` and
`GatotkacaFile` have new required items. Code that only calls the facade is unaffected. `net`, `io` and `bytes` are new.

### Added

- `bytes` module: `GatotkacaBytes`, the read-only interface of `bytes::Bytes` as a trait (`copy_from_slice`, `slice`,
  `split_to`, `split_off`, `truncate`, plus `Deref<Target = [u8]>`, `From<Vec<u8>>`, `From<&'static [u8]>`). The crate keeps
  no dependencies; implementations pick the type (`bytes::Bytes`, or their own over registered buffers).
- `io` module: poll-based `GatotkacaAsyncRead` and `GatotkacaAsyncWrite` in the shape of tokio's traits, reading into
  `&mut [u8]` (std has no stable `ReadBuf`).
- `net` module, standalone like `fs`:
  - `GatotkacaNet`: `bind_tcp` (with `ListenOptions`: `reuse_port` for one listener per worker, `backlog`), `connect_tcp`,
    `bind_udp`, `resolve`, and `accept_ktls` (server TLS through an implementation-built `TlsAcceptor`; kernel TLS where
    possible, user-space TLS otherwise, the same stream type either way; `KtlsAcceptError` hands back an untouched socket).
  - Streams: `GatotkacaStreamRead` / `GatotkacaStreamWrite` combine the poll traits with owned-buffer `read`, `write`,
    `write_all`, `flush`, `shutdown`, and zero-copy `write_bytes` (`SEND_ZC`) and `send_file` (splice; through kTLS the
    kernel encrypts from the page cache). All have defaults over the poll methods, which copy. `GatotkacaStream` adds
    `into_split`; `GatotkacaTcpStream` adds addresses and `TCP_NODELAY`; `GatotkacaTlsStream` adds `is_kernel_tls`.
  - `GatotkacaTcpListener` (cancel-safe `accept`) and `GatotkacaUdpSocket` (owned `send_to`, `recv_from`, `send`, `recv`,
    `connect`, and zero-copy `send_bytes_to`).
  - Zero copy is an optimisation, never a contract: every implementation gives the same results, copying where the
    platform cannot do better, so callers never branch.
- `GatotkacaRuntimeHandle`:
  - Placement: `worker_count`, `current_worker`, `spawn_on(i, future)` (a hint on executors without placement, exact on
    thread-per-core ones) and `spawn_local_on(i, make)` (always exact). Both panic for `i >= worker_count()`.
  - Cooperative budget: `consume_budget`, `has_budget_remaining`, and `unconstrained` with the associated type
    `Unconstrained<F>`.
- `GatotkacaTimer::deadline` and `GatotkacaDeadline`: one re-armable timer per connection (`arm`, `arm_at`, `disarm`,
  `is_armed`, `poll_expired`, `expired`), with `timeout` returning the facade's `DeadlineTimeout` future (`Send` when the
  wrapped future is; disarms when done or dropped) and `DeadlineElapsed` (converts to `io::ErrorKind::TimedOut`).
- `GatotkacaInterval::reset_immediately`, `reset_after` and `reset_at`.
- `GatotkacaFile`: associated type `Bytes`, zero-copy positional `read_bytes_at` (may read into a registered buffer) and
  `write_bytes_at`, both with copying defaults, and `as_fd` (unix, default `None`) so a socket's `send_file` can splice.
- Reference implementations in the tests: `TokioNet` (tokio sockets; TLS through tokio-rustls on unix), placement over
  tokio-util `LocalPoolHandle::spawn_pinned_by_idx` with one pool thread per worker, the budget through `tokio::task::coop`,
  and `TokioDeadline` over one reset `Sleep`. New dev-dependencies: `bytes`; on unix `tokio-rustls` and `rcgen` (ring).

### Changed

- The tokio reference's `spawn_local` picks pool threads round robin (was least-burdened), so every local task knows its
  worker index. Its local pool now has one thread per runtime worker (was 2).

### Fixed

- `read_dir_is_cancel_safe` no longer fails when the blocking pool finishes the first fetch before it is dropped.

## [0.3.0] - 2026-11-26

Breaking for implementors: `GatotkacaRuntimeHandle` has a new required method, `spawn_local`. Code that only calls the facade
is unaffected. The `fs` module is new and standalone, so it breaks nothing.

### Added

- `fs` module: the operations of `std::fs`, made asynchronous, so the filesystem can be std on a blocking pool, tokio,
  monoio / io_uring or inline std without changing callers. Standalone: chosen separately from the runtime handle.
  - `GatotkacaFs`: every `std::fs` free function (`read`, `read_to_string`, `write`, `copy`, `rename`, `hard_link`,
    `remove_file`, `create_dir`, `create_dir_all`, `remove_dir`, `remove_dir_all`, `read_dir`, `metadata`,
    `symlink_metadata`, `set_permissions`, `canonicalize`, `read_link`, `exists`), plus `open_with`, `open`, `create` and
    `create_new`.
  - `GatotkacaFile`: positional I/O (`read_at`, `read_exact_at`, `write_at`, `write_all_at`, on `&self`) and cursor I/O
    (`read`, `read_exact`, `read_to_end`, `write`, `write_all`, `flush`, `seek`, `stream_position`, `rewind`), plus
    `sync_all`, `sync_data`, `set_len`, `metadata`, `set_permissions`, `set_times`, `set_modified`, `try_clone` and advisory
    locks (`lock`, `lock_shared`, `try_lock`, `try_lock_shared`, `unlock`).
  - `GatotkacaReadDir` (cancel-safe `next_entry`) and `GatotkacaDirEntry`.
  - `OpenOptions`: a plain `Copy` value mirroring `std::fs::OpenOptions` (`mode` and `custom_flags` on unix), with `to_std`.
  - Buffers are owned: reads and writes take a `Vec<u8>` and return it with the result, so completion-based implementations
    are sound. Reads fill spare capacity; writes write `buf[..]`. Results use std's `Metadata`, `Permissions`, `FileType`,
    `FileTimes`, `SeekFrom` and `TryLockError`.
- Reference `fs` implementation on `std::fs` through an offload strategy: the tokio reference's blocking pool, and inline on
  the polling thread. Both run the same tests.

- `GatotkacaRuntimeHandle::spawn_local(make)`: runs a future that is not `Send`, pinned to one thread. `make` is a `Send`
  factory that the handle forwards to a thread the implementation chooses; it builds the future there, and the future is polled
  and dropped only on that thread. Callable from any thread. Returns the usual `JoinHandle`. Panics, abort, detach-on-drop and
  shutdown (refused after it begins, waited on, then aborted) behave as for `spawn`.
- Reference implementation on tokio-util `LocalPoolHandle::spawn_pinned`, wrapped in a task tracked by the runtime, with
  tests.

### Changed

- `block_in_place` must not panic. An implementation that cannot free the worker, such as a local worker, runs the work in
  place. The tokio reference now does so on non-multi-thread runtimes.

## [0.2.0] - 2026-11-26

Breaking for implementors: `GatotkacaRuntimeHandle` has a new associated type and method. Code that only calls the facade is
unaffected.

### Added

- `readiness` module: wait until a raw OS object may be read or written, through the runtime's own poller.
  - `RawSource`: `RawFd` on unix, `RawSocket` on Windows (uninhabited elsewhere).
  - `GatotkacaReadiness`: `unsafe fn register(&self, RawSource)`. The registration borrows the object, which must stay open
    until the registration is dropped; dropping it deregisters and closes nothing. Fails once shutdown has begun.
  - `GatotkacaRegistration`: `readable`, `writable`, `clear_readable` and `clear_writable`, with level semantics: a wait
    resolves at once until the caller, having seen `WouldBlock`, clears it, and clearing never loses a wake-up (an
    implementation over an edge-triggered poller checks the level when clearing). An object ready at registration wakes the
    first wait; end of file, hang-up and errors count as ready.
- `GatotkacaRuntimeHandle::Readiness` and `GatotkacaRuntimeHandle::readiness()`.
- Reference implementation on tokio `AsyncFd` (unix) in the tests, with tests for pipes and socket pairs. Windows
  implementations need their own poller (for example a `WSAPoll` thread); the reference returns `Unsupported` there.

### Changed

- Lints deny `unsafe_op_in_unsafe_fn`, undocumented `unsafe` blocks and `unsafe fn` without a `# Safety` section.

## [0.1.0] - 2026-11-24

### Added

- Interface-only facade over execution models. All traits are generic, with no boxing or dynamic dispatch, and the crate has
  no executor dependency.
- `runtime` module:
  - `OwnedRuntime`: `create`, `block_on`, `handle`, and a graceful-then-forced `shutdown` returning `ShutdownResult`.
  - `GatotkacaRuntime<R>`: a thin wrapper around a concrete runtime.
  - `GatotkacaRuntimeHandle`: `spawn`, `spawn_blocking`, `block_in_place`, `timer`, `signals` and `shutdown_token`.
  - `GatotkacaJoinHandle`: `abort` and `is_finished`. Dropping a join handle detaches its task.
- `declare_runtime!` macro: a typed process-wide singleton with `install`, `get` and `try_get`.
- `timers` module:
  - `GatotkacaTimer`: `sleep`, `sleep_until`, `yield_now`, `timeout`, `interval`, `run_after` and `run_every`.
  - `GatotkacaInterval`: `tick`, `reset` and `period`. Missed ticks are skipped.
  - `GatotkacaTimerTask`: `cancel`, `is_finished` and `detach`. Dropping a timer task cancels it, and a panicking callback
    stops only its own timer.
- `cancellation` module: `GatotkacaCancellationToken`, with child tokens.
- `signals` module: `Signal` (`Interrupt`, `Terminate`, `Hangup`), `GatotkacaSignals` and `GatotkacaSignalListener`. Handlers
  are installed only on first use.
- `task_local` module: `GatotkacaTaskLocal`, an interface only; implementations choose how keys are stored.
- A documented safety contract for thread-per-core runtimes that meet the `Send + Sync` bounds with `unsafe impl`.

[Unreleased]: https://github.com/csatrio/adaptif-gatotkaca-runtime/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/csatrio/adaptif-gatotkaca-runtime/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/csatrio/adaptif-gatotkaca-runtime/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/csatrio/adaptif-gatotkaca-runtime/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/csatrio/adaptif-gatotkaca-runtime/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/csatrio/adaptif-gatotkaca-runtime/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/csatrio/adaptif-gatotkaca-runtime/releases/tag/v0.1.0
