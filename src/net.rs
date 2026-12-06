//! Networking traits: TCP, UDP and Unix-domain sockets, kernel TLS, and zero-copy sends, over whichever implementation runs
//! underneath.
//!
//! Like [`fs`](crate::fs), networking is **standalone**: a [`GatotkacaNet`] is chosen separately from the runtime handle.
//! An implementation is built by its own constructor, typically from the runtime it registers sockets with, and every method
//! works from any thread. Typical implementations:
//!
//! - **Readiness-based** (tokio, mio, epoll): non-blocking syscalls into the caller's memory, waiting on the reactor after
//!   `WouldBlock`.
//! - **Completion-based** (monoio, io_uring): each operation is submitted to the kernel with an owned buffer.
//!
//! # One shape for every socket family
//!
//! A listener is a [`GatotkacaListener`] and a datagram socket a [`GatotkacaDatagramSocket`], whatever the family; only the
//! address type differs ([`SocketAddr`] for TCP and UDP, [`UnixSocketAddr`] for Unix sockets). An accept loop or a datagram
//! server written once serves both. Streams of every family are [`GatotkacaStream`]s, with [`GatotkacaTcpStream`] and
//! [`GatotkacaUnixStream`] adding what is specific to each.
//!
//! Unix-domain sockets exist on unix targets only, so their items are compiled there only.
//!
//! # Two ways to do stream I/O
//!
//! A stream ([`GatotkacaStream`]) offers both:
//!
//! - **Poll-based, borrowed buffers**: [`GatotkacaAsyncRead`] and [`GatotkacaAsyncWrite`], in the shape of tokio's traits,
//!   for code that only has `poll_*` hooks.
//! - **Owned buffers**: [`read`](GatotkacaStreamRead::read), [`write`](GatotkacaStreamWrite::write),
//!   [`write_all`](GatotkacaStreamWrite::write_all) and the zero-copy methods below take the buffer by value and hand it
//!   back, as in [`fs`](crate::fs): reads fill spare capacity, writes write `buf[..]`, and the buffer comes back on success
//!   and on error. These have defaults built on the poll methods; a completion-based implementation overrides them to submit
//!   the buffer to the kernel.
//!
//! Do not mix the two on one direction of a stream while an operation is unfinished: a dropped owned write may still be in
//! flight, and bytes written next may land before it. Cancelling an owned operation (dropping its future) leaves the stream at
//! an unknown point of that direction: close it.
//!
//! # Zero copy is an optimisation, never a contract
//!
//! [`write_bytes`](GatotkacaStreamWrite::write_bytes), [`send_file`](GatotkacaStreamWrite::send_file),
//! [`send_bytes_to`](GatotkacaDatagramSocket::send_bytes_to) and the file side's
//! [`read_bytes_at`](crate::fs::GatotkacaFile::read_bytes_at) behave the same on every implementation. Where the platform
//! allows, the kernel reads the caller's pages directly (`SEND_ZC`, `SENDMSG_ZC`, splice, registered buffers); elsewhere the
//! implementation copies, as the defaults do. Callers never branch on which happened.
//!
//! # Example
//!
//! ```
//! use std::io;
//! use std::net::SocketAddr;
//!
//! use adaptif_gatotkaca_runtime::net::{GatotkacaListener, GatotkacaNet, GatotkacaStreamRead, GatotkacaStreamWrite, ListenOptions};
//!
//! // Any listener: TCP or Unix.
//! async fn echo_once<L: GatotkacaListener>(listener: &L) -> io::Result<()> {
//!     let (mut stream, _peer) = listener.accept().await?;
//!     let (read, buf) = stream.read(Vec::with_capacity(4096)).await;
//!     read?;
//!     stream.write_all(buf).await.0
//! }
//!
//! async fn serve<N: GatotkacaNet>(net: &N, addr: SocketAddr) -> io::Result<()> {
//!     echo_once(&net.bind_tcp(addr, ListenOptions::new()).await?).await
//! }
//! ```

use std::fmt;
use std::future::Future;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;

use crate::bytes::GatotkacaBytes;
use crate::fs::GatotkacaFile;
pub use crate::io::{GatotkacaAsyncRead, GatotkacaAsyncWrite};

/// The address of a Unix-domain socket: a filesystem path, an abstract name (Linux), or unnamed. std's own type, so it costs
/// nothing to hand to std or tokio, and it is built with [`from_pathname`](UnixSocketAddr::from_pathname) or, on Linux,
/// `std::os::linux::net::SocketAddrExt::from_abstract_name`.
#[cfg(unix)]
pub use std::os::unix::net::SocketAddr as UnixSocketAddr;

/// TCP, UDP and Unix-domain sockets, name resolution and kernel TLS on one implementation.
///
/// Cheap to clone; clones share whatever state the implementation keeps. Every method works from any thread. Sockets it hands
/// out stay usable after the value that made them is dropped.
pub trait GatotkacaNet: Clone + Send + Sync + 'static {
    /// The shared byte buffer of the zero-copy methods. See [`bytes`](crate::bytes).
    type Bytes: GatotkacaBytes;

    /// The file type [`send_file`](GatotkacaStreamWrite::send_file) sends from: the [`fs`](crate::fs) implementation this
    /// one is paired with. Naming it lets an implementation reach its own file's descriptor directly (splice holds the
    /// engine's own handle), instead of duplicating a foreign one on every transfer. It shares [`Bytes`](Self::Bytes), so a
    /// file's [`read_bytes_at`](GatotkacaFile::read_bytes_at) goes straight to a socket's
    /// [`write_bytes`](GatotkacaStreamWrite::write_bytes) with no bound to spell out.
    type File: GatotkacaFile<Bytes = Self::Bytes>;

    /// A listening TCP socket.
    type TcpListener: GatotkacaListener<Stream = Self::TcpStream, Addr = SocketAddr>;

    /// A connected TCP socket.
    type TcpStream: GatotkacaTcpStream<Bytes = Self::Bytes, File = Self::File>;

    /// A UDP socket.
    type UdpSocket: GatotkacaDatagramSocket<Bytes = Self::Bytes, Addr = SocketAddr>;

    /// A listening Unix-domain stream socket.
    #[cfg(unix)]
    type UnixListener: GatotkacaListener<Stream = Self::UnixStream, Addr = UnixSocketAddr>;

    /// A connected Unix-domain stream socket.
    #[cfg(unix)]
    type UnixStream: GatotkacaUnixStream<Bytes = Self::Bytes, File = Self::File>;

    /// A Unix-domain datagram socket.
    #[cfg(unix)]
    type UnixDatagram: GatotkacaDatagramSocket<Bytes = Self::Bytes, Addr = UnixSocketAddr>;

    /// The server TLS configuration [`accept_tls`](Self::accept_tls) runs. Built by the implementation's own constructors
    /// (for example from a rustls `ServerConfig`); this crate never looks inside it.
    type TlsAcceptor: Clone + Send + Sync + 'static;

    /// A server TLS stream, from [`accept_tls`](Self::accept_tls).
    type TlsStream: GatotkacaStream<Bytes = Self::Bytes, File = Self::File>;

    /// Binds a TCP listener to `addr`. Port `0` picks a free port; [`local_addr`](GatotkacaListener::local_addr) tells
    /// which.
    ///
    /// On unix the address is reusable while old connections linger (`SO_REUSEADDR`), as `std::net::TcpListener::bind` sets
    /// it. See [`ListenOptions`] for `SO_REUSEPORT` and the backlog.
    ///
    /// # Errors
    ///
    /// The OS error (`AddrInUse`, `AddrNotAvailable`, `PermissionDenied`), or `Unsupported` for an option the platform lacks.
    fn bind_tcp(&self, addr: SocketAddr, options: ListenOptions) -> impl Future<Output = io::Result<Self::TcpListener>> + Send;

    /// Connects to `addr`.
    ///
    /// # Errors
    ///
    /// The OS error (`ConnectionRefused`, `TimedOut`, `NetworkUnreachable`).
    fn connect_tcp(&self, addr: SocketAddr) -> impl Future<Output = io::Result<Self::TcpStream>> + Send;

    /// Binds a UDP socket to `addr`. Port `0` picks a free port.
    fn bind_udp(&self, addr: SocketAddr) -> impl Future<Output = io::Result<Self::UdpSocket>> + Send;

    /// Resolves `host` (a name or an address literal) to socket addresses with `port`, like
    /// [`std::net::ToSocketAddrs`] for `(host, port)`. Resolution blocks in the OS, so implementations run it where it does
    /// not stall other tasks.
    ///
    /// # Errors
    ///
    /// The resolver's error; an unknown name is an error, not an empty list.
    fn resolve(&self, host: &str, port: u16) -> impl Future<Output = io::Result<Vec<SocketAddr>>> + Send;

    /// Binds a Unix-domain stream listener to `addr`: a path, or on Linux an abstract name. The backlog is the
    /// implementation's default.
    ///
    /// As with std, a path that already exists fails with `AddrInUse` (remove a stale socket file first), and dropping the
    /// listener leaves the file in place. An abstract name needs no cleanup and vanishes with its last socket.
    ///
    /// # Errors
    ///
    /// The OS error (`AddrInUse`, `NotFound` for a missing directory, `PermissionDenied`), or `InvalidInput` for an unnamed
    /// address.
    #[cfg(unix)]
    fn bind_unix(&self, addr: &UnixSocketAddr) -> impl Future<Output = io::Result<Self::UnixListener>> + Send;

    /// Connects to the Unix-domain stream listener at `addr`.
    ///
    /// # Errors
    ///
    /// The OS error (`NotFound` for no socket at a path, `ConnectionRefused` for no listener on it).
    #[cfg(unix)]
    fn connect_unix(&self, addr: &UnixSocketAddr) -> impl Future<Output = io::Result<Self::UnixStream>> + Send;

    /// A pair of connected, unnamed Unix-domain stream sockets (`socketpair(2)`), for talking to a child process or between
    /// parts of one. Never waits, so it is not `async`.
    #[cfg(unix)]
    fn unix_stream_pair(&self) -> io::Result<(Self::UnixStream, Self::UnixStream)>;

    /// Binds a Unix-domain datagram socket to `addr`: a path, or on Linux an abstract name. A path that already exists fails
    /// with `AddrInUse`, as for [`bind_unix`](Self::bind_unix).
    #[cfg(unix)]
    fn bind_unix_datagram(&self, addr: &UnixSocketAddr) -> impl Future<Output = io::Result<Self::UnixDatagram>> + Send;

    /// An unnamed Unix-domain datagram socket: it can send, and receive replies only once
    /// [`connect`](GatotkacaDatagramSocket::connect)ed (an unnamed socket cannot be sent to). Never waits.
    #[cfg(unix)]
    fn unbound_unix_datagram(&self) -> io::Result<Self::UnixDatagram>;

    /// A pair of connected, unnamed Unix-domain datagram sockets (`socketpair(2)`). Never waits.
    #[cfg(unix)]
    fn unix_datagram_pair(&self) -> io::Result<(Self::UnixDatagram, Self::UnixDatagram)>;

    /// Runs the server TLS handshake on `stream` with `acceptor`, and returns the encrypted stream.
    ///
    /// Where it can, the implementation then moves the record layer into the kernel (kTLS): reads and writes become plain
    /// socket calls, and [`send_file`](GatotkacaStreamWrite::send_file) lets the kernel encrypt straight from the page cache.
    /// Otherwise it runs TLS in user space. Both give the same stream type and the same behaviour;
    /// [`is_kernel_tls`](GatotkacaStream::is_kernel_tls) says which happened.
    ///
    /// # Errors
    ///
    /// A [`TlsAcceptError`] with the cause: the handshake failed, the peer left, or the acceptor cannot serve this stream. Its
    /// [`stream`](TlsAcceptError::stream) is the socket, untouched, when nothing was read from or written to it (so the
    /// caller can still use it otherwise), and `None` once the handshake began.
    fn accept_tls(
        &self,
        acceptor: &Self::TlsAcceptor,
        stream: Self::TcpStream,
    ) -> impl Future<Output = Result<Self::TlsStream, TlsAcceptError<Self::TcpStream>>> + Send;
}

/// How [`GatotkacaNet::bind_tcp`] sets up a listener. A plain value, like [`OpenOptions`](crate::fs::OpenOptions).
///
/// ```
/// use adaptif_gatotkaca_runtime::net::ListenOptions;
///
/// // One listener per worker on the same port, the kernel spreading connections between them.
/// let per_core = ListenOptions::new().reuse_port(true).backlog(4096);
/// assert!(per_core.reuse_port);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ListenOptions {
    /// Let several sockets bind the same address and port (`SO_REUSEPORT`); the kernel spreads new connections over them.
    /// With [`spawn_on`](crate::runtime::GatotkacaRuntimeHandle::spawn_on) on every worker, this gives each worker its own
    /// listener, which a thread-per-core runtime needs. Unix only: elsewhere `bind_tcp` fails with `Unsupported`.
    pub reuse_port: bool,
    /// The length of the queue of connections not yet accepted. `None` uses the implementation's default (1024 in the
    /// reference). The OS may cap it.
    pub backlog: Option<u32>,
}

impl ListenOptions {
    /// The defaults: no `SO_REUSEPORT`, the implementation's backlog.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets [`reuse_port`](Self::reuse_port).
    pub fn reuse_port(mut self, reuse_port: bool) -> Self {
        self.reuse_port = reuse_port;
        self
    }

    /// Sets [`backlog`](Self::backlog).
    pub fn backlog(mut self, backlog: u32) -> Self {
        self.backlog = Some(backlog);
        self
    }
}

/// A listening stream socket of any family: TCP from [`GatotkacaNet::bind_tcp`], Unix from [`GatotkacaNet::bind_unix`].
/// Dropping it closes the socket.
pub trait GatotkacaListener: Send + Sync + 'static {
    /// The connected stream [`accept`](Self::accept) hands out.
    type Stream: GatotkacaStream;

    /// The address type of the family: [`SocketAddr`] or [`UnixSocketAddr`].
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;

    /// Waits for the next connection, returning it and the peer's address (for a Unix socket usually unnamed: clients rarely
    /// bind). Several tasks may accept on one listener at once; each connection goes to one of them.
    ///
    /// Cancel-safe: dropping the future before it resolves loses no connection.
    fn accept(&self) -> impl Future<Output = io::Result<(Self::Stream, Self::Addr)>> + Send + '_;

    /// The address the listener is bound to.
    fn local_addr(&self) -> io::Result<Self::Addr>;
}

/// The read direction of a stream: poll-based reads plus owned-buffer reads.
pub trait GatotkacaStreamRead: GatotkacaAsyncRead + Send + Sync + Unpin + 'static {
    /// Reads into `buf`'s spare capacity, returning the count read; `0` at end of stream. Reserve capacity first: no spare
    /// capacity reads nothing and returns `Ok(0)` at once, which looks like end of stream. The buffer comes back on success and on
    /// error.
    ///
    /// The default zeroes the spare capacity, then calls [`poll_read`](GatotkacaAsyncRead::poll_read) on it. That zeroing is a
    /// `memset` of the whole spare capacity per call: implementations override this to read into the uninitialised spare
    /// capacity directly (a completion-based one by submitting the buffer, a readiness-based one with its executor's own
    /// uninitialised-buffer read, as the tokio reference does with `read_buf`).
    fn read(&mut self, mut buf: Vec<u8>) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send {
        async move {
            let start = buf.len();
            if start == buf.capacity() {
                // Some streams wait for readiness even for an empty read; the contract says this returns at once.
                return (Ok(0), buf);
            }
            buf.resize(buf.capacity(), 0);
            let result = std::future::poll_fn(|cx| Pin::new(&mut *self).poll_read(cx, &mut buf[start..])).await;
            buf.truncate(start + result.as_ref().copied().unwrap_or(0));
            (result, buf)
        }
    }
}

/// The write direction of a stream: poll-based writes plus owned-buffer and zero-copy writes.
pub trait GatotkacaStreamWrite: GatotkacaAsyncWrite + Send + Sync + Unpin + 'static {
    /// The shared byte buffer [`write_bytes`](Self::write_bytes) takes.
    type Bytes: GatotkacaBytes;

    /// The file type [`send_file`](Self::send_file) sends from. See [`GatotkacaNet::File`].
    type File: GatotkacaFile<Bytes = Self::Bytes>;

    /// Writes from `buf[..]`, returning the count written. The buffer comes back on success and on error.
    ///
    /// The default calls [`poll_write`](GatotkacaAsyncWrite::poll_write).
    fn write(&mut self, buf: Vec<u8>) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send {
        async move {
            let result = std::future::poll_fn(|cx| Pin::new(&mut *self).poll_write(cx, &buf)).await;
            (result, buf)
        }
    }

    /// Writes all of `buf`. A sink that accepts no more is `WriteZero`. The buffer comes back on success and on error.
    fn write_all(&mut self, buf: Vec<u8>) -> impl Future<Output = (io::Result<()>, Vec<u8>)> + Send {
        async move {
            let result = poll_write_all(self, &buf).await;
            (result, buf)
        }
    }

    /// Writes all of `buf`, letting the kernel read its pages directly where it can (`SEND_ZC`, or a registered buffer the
    /// bytes already live in). The buffer comes back once the call is done with it; an implementation that still needs the
    /// pages after that (until the kernel's zero-copy notification) keeps its own clone, so the caller may drop or reuse it at
    /// once. Small writes may be copied even where zero copy is available.
    ///
    /// The default copies, through [`poll_write`](GatotkacaAsyncWrite::poll_write).
    fn write_bytes(&mut self, buf: Self::Bytes) -> impl Future<Output = (io::Result<()>, Self::Bytes)> + Send {
        async move {
            let result = poll_write_all(self, &buf).await;
            (result, buf)
        }
    }

    /// Writes all of `bufs`, in order, as few sends as the implementation can (one `writev`, a chain of `SEND_ZC`s), letting
    /// the kernel read the pages directly where it can. For a header and a body, this saves a send and a copy. The buffers
    /// come back on success and on error.
    ///
    /// The default writes up to 32 buffers per [`poll_write_vectored`](GatotkacaAsyncWrite::poll_write_vectored), which
    /// copies on executors without zero copy and writes one buffer at a time on a sink that is not vectored.
    fn write_bytes_vectored(&mut self, bufs: Vec<Self::Bytes>) -> impl Future<Output = (io::Result<()>, Vec<Self::Bytes>)> + Send {
        async move {
            let result = poll_write_all_vectored(self, &bufs).await;
            (result, bufs)
        }
    }

    /// Sends `len` bytes of `file`, from `offset`, without the payload passing through user space where the implementation can
    /// (splice from the page cache; with [kernel TLS](GatotkacaNet::accept_tls) the kernel encrypts it on the way).
    ///
    /// Finish earlier writes first: the file's bytes follow what the stream already sent. `len == 0` sends nothing. The file's
    /// cursor is neither used nor moved. The file is the paired [`File`](Self::File) type, so an implementation reaches its
    /// descriptor with no extra syscall.
    ///
    /// The default reads the file in chunks of up to 64 KiB with [`read_at`](GatotkacaFile::read_at) and writes each with
    /// [`write_all`](Self::write_all).
    ///
    /// # Errors
    ///
    /// `InvalidInput` if `offset + len` overflows a `u64`; `UnexpectedEof` if the file ends before `offset + len` (it was
    /// truncated); otherwise the file's or the stream's error (`BrokenPipe` once the peer closed). After an error, or if the
    /// future is dropped, the stream's output stops at an unknown point: close it.
    fn send_file<'a>(&'a mut self, file: &'a Self::File, offset: u64, len: u64) -> impl Future<Output = io::Result<()>> + Send + 'a {
        async move {
            const CHUNK: u64 = 64 * 1024;
            if offset.checked_add(len).is_none() {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "offset + len overflows"));
            }
            let mut buf = Vec::new();
            let mut sent = 0;
            while sent < len {
                buf.clear();
                // At most `CHUNK`, so the cast cannot truncate.
                buf.reserve((len - sent).min(CHUNK) as usize);
                let (read, back) = file.read_at(buf, offset + sent).await;
                buf = back;
                match read? {
                    0 => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "file ended before the range was sent")),
                    read => {
                        // The buffer may hold more than asked (capacity from an earlier, larger chunk): send only the range.
                        let take = (read as u64).min(len - sent);
                        buf.truncate(take as usize);
                        let (written, back) = self.write_all(buf).await;
                        buf = back;
                        written?;
                        sent += take;
                    }
                }
            }
            Ok(())
        }
    }

    /// Pushes out anything the stream buffers. See [`poll_flush`](GatotkacaAsyncWrite::poll_flush).
    fn flush(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_flush(cx))
    }

    /// Flushes, then closes the write direction. See [`poll_shutdown`](GatotkacaAsyncWrite::poll_shutdown).
    fn shutdown(&mut self) -> impl Future<Output = io::Result<()>> + Send {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_shutdown(cx))
    }
}

/// Writes all of `buf` through `poll_write`.
async fn poll_write_all<W: GatotkacaAsyncWrite + Unpin + ?Sized>(writer: &mut W, mut buf: &[u8]) -> io::Result<()> {
    while !buf.is_empty() {
        match std::future::poll_fn(|cx| Pin::new(&mut *writer).poll_write(cx, buf)).await {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "failed to write whole buffer")),
            Ok(written) => buf = &buf[written..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Writes all of `bufs` through `poll_write_vectored`, up to 32 slices per call, from a stack array.
async fn poll_write_all_vectored<W, B>(writer: &mut W, bufs: &[B]) -> io::Result<()>
where
    W: GatotkacaAsyncWrite + Unpin + ?Sized,
    B: AsRef<[u8]>,
{
    const MAX_SLICES: usize = 32;
    // The first buffer not yet fully written, and how much of it is.
    let (mut first, mut skip) = (0, 0);
    while first < bufs.len() {
        let mut slices = [IoSlice::new(&[]); MAX_SLICES];
        let mut count = 0;
        for (i, buf) in bufs[first..].iter().take(MAX_SLICES).enumerate() {
            slices[i] = IoSlice::new(if i == 0 { &buf.as_ref()[skip..] } else { buf.as_ref() });
            count = i + 1;
        }
        if slices[..count].iter().all(|slice| slice.is_empty()) {
            // Only empty buffers left in this window: nothing to send for them.
            first += count;
            skip = 0;
            continue;
        }
        let mut written = match std::future::poll_fn(|cx| Pin::new(&mut *writer).poll_write_vectored(cx, &slices[..count])).await {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "failed to write whole buffer")),
            Ok(written) => written,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        // Advance past what was written. Bounded by `bufs`, so a sink that reports more than it was given cannot panic here.
        while written > 0 && first < bufs.len() {
            let left = bufs[first].as_ref().len() - skip;
            if written < left {
                skip += written;
                written = 0;
            } else {
                written -= left;
                first += 1;
                skip = 0;
            }
        }
        while first < bufs.len() && bufs[first].as_ref().len() == skip {
            first += 1;
            skip = 0;
        }
    }
    Ok(())
}

/// A full-duplex byte stream: a TCP or Unix-domain connection, or a TLS session over TCP. Dropping it closes the connection.
pub trait GatotkacaStream: GatotkacaStreamRead + GatotkacaStreamWrite {
    /// The read half from [`into_split`](Self::into_split).
    type ReadHalf: GatotkacaStreamRead;

    /// The write half from [`into_split`](Self::into_split).
    type WriteHalf: GatotkacaStreamWrite<Bytes = Self::Bytes, File = Self::File>;

    /// Splits the stream so one task can read while another writes. The connection closes once both halves are dropped.
    fn into_split(self) -> (Self::ReadHalf, Self::WriteHalf);

    /// Whether a TLS session's record layer runs in the kernel (kTLS) rather than in user space. Behaviour is the same either
    /// way; kernel TLS saves the copies and lets [`send_file`](GatotkacaStreamWrite::send_file) splice. The default is
    /// `false`, right for every stream that is not a TLS session from [`accept_tls`](GatotkacaNet::accept_tls).
    fn is_kernel_tls(&self) -> bool {
        false
    }
}

/// A connected TCP socket, from [`GatotkacaNet::connect_tcp`] or a TCP listener's [`accept`](GatotkacaListener::accept).
pub trait GatotkacaTcpStream: GatotkacaStream {
    /// The local address.
    fn local_addr(&self) -> io::Result<SocketAddr>;

    /// The peer's address.
    fn peer_addr(&self) -> io::Result<SocketAddr>;

    /// Sets `TCP_NODELAY`: send small writes at once instead of coalescing them (Nagle's algorithm).
    fn set_nodelay(&self, nodelay: bool) -> io::Result<()>;

    /// Whether `TCP_NODELAY` is set.
    fn nodelay(&self) -> io::Result<bool>;
}

/// A connected Unix-domain stream socket, from [`GatotkacaNet::connect_unix`], [`GatotkacaNet::unix_stream_pair`] or a Unix
/// listener's [`accept`](GatotkacaListener::accept).
///
/// Zero copy follows the kernel: Linux has no `MSG_ZEROCOPY` for Unix sockets, so [`write_bytes`](GatotkacaStreamWrite::write_bytes)
/// writes from the shared buffer with one kernel copy (still no user-space copy), while
/// [`send_file`](GatotkacaStreamWrite::send_file) can splice where the implementation supports it.
#[cfg(unix)]
pub trait GatotkacaUnixStream: GatotkacaStream {
    /// The local address; unnamed for a client or a pair.
    fn local_addr(&self) -> io::Result<UnixSocketAddr>;

    /// The peer's address; unnamed for a client that did not bind, or a pair.
    fn peer_addr(&self) -> io::Result<UnixSocketAddr>;

    /// The peer process's credentials, as the kernel recorded them at `connect` (`SO_PEERCRED`, `getpeereid`). The way to
    /// authenticate a local client without a password.
    fn peer_cred(&self) -> io::Result<UnixCredentials>;
}

/// The credentials of a Unix-domain socket's peer, from [`GatotkacaUnixStream::peer_cred`].
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct UnixCredentials {
    /// The peer's effective user id.
    pub uid: u32,
    /// The peer's effective group id.
    pub gid: u32,
    /// The peer's process id, where the platform reports it (Linux, Android, macOS, the BSDs with `LOCAL_PEERPID`); `None`
    /// elsewhere.
    pub pid: Option<i32>,
}

#[cfg(unix)]
impl UnixCredentials {
    /// Credentials with these ids, for implementations to return.
    pub fn new(uid: u32, gid: u32, pid: Option<i32>) -> Self {
        Self { uid, gid, pid }
    }
}

/// Why [`GatotkacaNet::accept_tls`] failed, and the socket back when it is untouched.
pub struct TlsAcceptError<S> {
    /// What went wrong.
    pub error: io::Error,
    /// The socket, when nothing was read from or written to it; `None` once the handshake began (the socket is then closed).
    pub stream: Option<S>,
}

impl<S> fmt::Debug for TlsAcceptError<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TlsAcceptError").field("error", &self.error).field("stream_returned", &self.stream.is_some()).finish()
    }
}

impl<S> fmt::Display for TlsAcceptError<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The cause is `source`; repeating it here would print it twice in an error chain.
        f.write_str("TLS accept failed")
    }
}

impl<S> std::error::Error for TlsAcceptError<S> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl<S> From<TlsAcceptError<S>> for io::Error {
    fn from(error: TlsAcceptError<S>) -> Self {
        error.error
    }
}

/// A datagram socket of any family: UDP from [`GatotkacaNet::bind_udp`], Unix from [`GatotkacaNet::bind_unix_datagram`] and
/// friends. Every method takes `&self`, so tasks can share one socket. Dropping it closes the socket.
///
/// Buffers are owned, as for streams: receives fill spare capacity (a datagram longer than that is truncated, its rest
/// lost; with no spare capacity the whole datagram is received and dropped), sends send `buf[..]` as one datagram, and the
/// buffer comes back on success and on error. Implementations receive into the uninitialised spare capacity; nothing is
/// zeroed first. Addresses are borrowed, so replying to one peer many times copies nothing.
pub trait GatotkacaDatagramSocket: Send + Sync + 'static {
    /// The shared byte buffer the zero-copy sends take.
    type Bytes: GatotkacaBytes;

    /// The address type of the family: [`SocketAddr`] or [`UnixSocketAddr`].
    type Addr: Clone + fmt::Debug + Send + Sync + 'static;

    /// The local address; unnamed for an unbound Unix socket.
    fn local_addr(&self) -> io::Result<Self::Addr>;

    /// The address set by [`connect`](Self::connect).
    ///
    /// # Errors
    ///
    /// `NotConnected` if the socket is not connected.
    fn peer_addr(&self) -> io::Result<Self::Addr>;

    /// Sets the default destination for [`send`](Self::send), and receives only from it.
    fn connect<'a>(&'a self, addr: &'a Self::Addr) -> impl Future<Output = io::Result<()>> + Send + 'a;

    /// Sends `buf` to `addr` as one datagram, returning the count sent.
    fn send_to<'a>(&'a self, buf: Vec<u8>, addr: &'a Self::Addr) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send + 'a;

    /// Receives one datagram into `buf`'s spare capacity, returning its length and sender (unnamed for an unbound Unix
    /// sender).
    fn recv_from(&self, buf: Vec<u8>) -> impl Future<Output = (io::Result<(usize, Self::Addr)>, Vec<u8>)> + Send + '_;

    /// Sends `buf` to the connected peer.
    fn send(&self, buf: Vec<u8>) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send + '_;

    /// Receives one datagram from the connected peer into `buf`'s spare capacity.
    fn recv(&self, buf: Vec<u8>) -> impl Future<Output = (io::Result<usize>, Vec<u8>)> + Send + '_;

    /// Sends `buf` to `addr` as one datagram, letting the kernel read its pages directly where it can (`SENDMSG_ZC` on UDP;
    /// Unix sockets have no zero copy, and send from the shared buffer with one kernel copy). Behaves as
    /// [`send_to`](Self::send_to) otherwise; the implementation keeps its own clone while the kernel needs the pages.
    fn send_bytes_to<'a>(
        &'a self,
        buf: Self::Bytes,
        addr: &'a Self::Addr,
    ) -> impl Future<Output = (io::Result<usize>, Self::Bytes)> + Send + 'a;
}
