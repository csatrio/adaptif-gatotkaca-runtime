//! A tokio implementation of the `net` traits, to prove they map onto a readiness-based executor.
//!
//! Streams implement the poll methods through tokio's `AsyncRead` / `AsyncWrite`, and override the owned `read` to read into
//! the uninitialised spare capacity (`read_buf`), so no read pays for zeroing it. Writes keep the defaults: tokio has neither
//! `SEND_ZC` nor splice, so `write_bytes`, `write_bytes_vectored` and `send_file` copy, which the contract allows. TLS is tokio-rustls in
//! user space (unix only, where the test crypto builds); elsewhere `accept_tls` is `Unsupported` and hands the stream back.
//!
//! Unix-domain sockets are tokio's. tokio's address-based datagram calls take only paths, so `send_to` and `connect` on a Unix
//! datagram socket go through std's `send_to_addr` / `connect_addr` on a borrowed view of the same descriptor, which handles
//! abstract names too, inside tokio's `async_io` readiness loop: no extra syscall, no copy of the address.

use std::future::Future;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpSocket, TcpStream, UdpSocket};
use tokio::runtime::Handle;

use super::fs_impl::TokioFile;
use super::tokio_impl::TokioHandle;
use crate::bytes::Bytes;
use crate::net::{
    GatotkacaAsyncRead, GatotkacaAsyncWrite, GatotkacaDatagramSocket, GatotkacaListener, GatotkacaNet, GatotkacaStream,
    GatotkacaStreamRead, GatotkacaStreamWrite, GatotkacaTcpStream, ListenOptions, TlsAcceptError,
};
#[cfg(unix)]
use crate::net::{GatotkacaUnixStream, UnixCredentials, UnixSocketAddr};

/// Sockets on the tokio reference runtime's reactor.
#[derive(Clone)]
pub struct TokioNet {
    handle: Handle,
}

impl TokioNet {
    /// Networking that registers its sockets with `runtime`.
    pub fn new(runtime: &TokioHandle) -> Self {
        Self { handle: runtime.tokio().clone() }
    }

    /// Runs `work` as a task on the runtime when first polled. tokio's connect and lookup find the reactor through the
    /// polling thread's context; running them as tasks lets them be awaited from any thread.
    fn run<T: Send + 'static>(
        &self,
        work: impl Future<Output = io::Result<T>> + Send + 'static,
    ) -> impl Future<Output = io::Result<T>> + Send + 'static {
        let handle = self.handle.clone();
        async move { handle.spawn(work).await.map_err(io::Error::other)? }
    }
}

#[cfg(unix)]
type Tls = tokio_rustls::server::TlsStream<TcpStream>;

/// No TLS acceptor exists where the reference has no TLS.
#[cfg(not(unix))]
#[derive(Clone)]
pub enum NoTls {}

impl GatotkacaNet for TokioNet {
    type File = TokioFile;
    type TcpListener = TcpListener;
    type TcpStream = TcpStream;
    type UdpSocket = UdpSocket;
    #[cfg(unix)]
    type UnixListener = tokio::net::UnixListener;
    #[cfg(unix)]
    type UnixStream = tokio::net::UnixStream;
    #[cfg(unix)]
    type UnixDatagram = tokio::net::UnixDatagram;
    #[cfg(unix)]
    type TlsAcceptor = tokio_rustls::TlsAcceptor;
    #[cfg(unix)]
    type TlsStream = Tls;
    #[cfg(not(unix))]
    type TlsAcceptor = NoTls;
    #[cfg(not(unix))]
    type TlsStream = TcpStream;

    fn bind_tcp(&self, addr: SocketAddr, options: ListenOptions) -> impl Future<Output = io::Result<TcpListener>> + Send {
        let handle = self.handle.clone();
        async move {
            let socket = if addr.is_ipv4() { TcpSocket::new_v4() } else { TcpSocket::new_v6() }?;
            #[cfg(unix)]
            {
                // What `std::net::TcpListener::bind` sets on unix.
                socket.set_reuseaddr(true)?;
                socket.set_reuseport(options.reuse_port)?;
            }
            #[cfg(not(unix))]
            if options.reuse_port {
                return Err(io::Error::new(io::ErrorKind::Unsupported, "SO_REUSEPORT is unix only"));
            }
            socket.bind(addr)?;
            // `listen` registers with the reactor of the current context.
            let _ctx = handle.enter();
            socket.listen(options.backlog.unwrap_or(1024))
        }
    }

    fn connect_tcp(&self, addr: SocketAddr) -> impl Future<Output = io::Result<TcpStream>> + Send {
        self.run(TcpStream::connect(addr))
    }

    fn bind_udp(&self, addr: SocketAddr) -> impl Future<Output = io::Result<UdpSocket>> + Send {
        let handle = self.handle.clone();
        async move {
            let socket = std::net::UdpSocket::bind(addr)?;
            socket.set_nonblocking(true)?;
            let _ctx = handle.enter();
            UdpSocket::from_std(socket)
        }
    }

    fn resolve(&self, host: &str, port: u16) -> impl Future<Output = io::Result<Vec<SocketAddr>>> + Send {
        let host = host.to_owned();
        self.run(async move { Ok(tokio::net::lookup_host((host.as_str(), port)).await?.collect()) })
    }

    #[cfg(unix)]
    fn bind_unix(&self, addr: &UnixSocketAddr) -> impl Future<Output = io::Result<tokio::net::UnixListener>> + Send {
        let handle = self.handle.clone();
        async move {
            reject_unnamed(addr)?;
            // `bind_addr` registers with the reactor of the current context.
            let _ctx = handle.enter();
            tokio::net::UnixListener::bind_addr(&addr.clone().into())
        }
    }

    #[cfg(unix)]
    fn connect_unix(&self, addr: &UnixSocketAddr) -> impl Future<Output = io::Result<tokio::net::UnixStream>> + Send {
        let addr = tokio::net::unix::SocketAddr::from(addr.clone());
        self.run(async move { tokio::net::UnixStream::connect_addr(&addr).await })
    }

    #[cfg(unix)]
    fn unix_stream_pair(&self) -> io::Result<(tokio::net::UnixStream, tokio::net::UnixStream)> {
        let _ctx = self.handle.enter();
        tokio::net::UnixStream::pair()
    }

    #[cfg(unix)]
    fn bind_unix_datagram(&self, addr: &UnixSocketAddr) -> impl Future<Output = io::Result<tokio::net::UnixDatagram>> + Send {
        let handle = self.handle.clone();
        async move {
            reject_unnamed(addr)?;
            // std binds paths and abstract names alike; tokio's `bind` takes paths only.
            let socket = std::os::unix::net::UnixDatagram::bind_addr(addr)?;
            socket.set_nonblocking(true)?;
            let _ctx = handle.enter();
            tokio::net::UnixDatagram::from_std(socket)
        }
    }

    #[cfg(unix)]
    fn unbound_unix_datagram(&self) -> io::Result<tokio::net::UnixDatagram> {
        let _ctx = self.handle.enter();
        tokio::net::UnixDatagram::unbound()
    }

    #[cfg(unix)]
    fn unix_datagram_pair(&self) -> io::Result<(tokio::net::UnixDatagram, tokio::net::UnixDatagram)> {
        let _ctx = self.handle.enter();
        tokio::net::UnixDatagram::pair()
    }

    #[cfg(unix)]
    fn accept_tls(
        &self,
        acceptor: &tokio_rustls::TlsAcceptor,
        stream: TcpStream,
    ) -> impl Future<Output = Result<Tls, TlsAcceptError<TcpStream>>> + Send {
        // tokio-rustls consumes the stream, so a failure never hands it back.
        let accept = acceptor.accept(stream);
        async move { accept.await.map_err(|error| TlsAcceptError { error, stream: None }) }
    }

    #[cfg(not(unix))]
    fn accept_tls(
        &self,
        acceptor: &NoTls,
        _stream: TcpStream,
    ) -> impl Future<Output = Result<TcpStream, TlsAcceptError<TcpStream>>> + Send {
        match *acceptor {}
        #[allow(unreachable_code)]
        std::future::pending()
    }
}

impl GatotkacaListener for TcpListener {
    type Stream = TcpStream;
    type Addr = SocketAddr;

    fn accept(&self) -> impl Future<Output = io::Result<(TcpStream, SocketAddr)>> + Send + '_ {
        // tokio's accept is cancel-safe.
        TcpListener::accept(self)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        TcpListener::local_addr(self)
    }
}

fn poll_read_tokio<T: AsyncRead>(io: Pin<&mut T>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
    let mut read = ReadBuf::new(buf);
    ready!(io.poll_read(cx, &mut read))?;
    Poll::Ready(Ok(read.filled().len()))
}

/// The read traits through tokio's `AsyncRead`, keeping the owned-buffer default.
macro_rules! tokio_read {
    ($($io:ty),* $(,)?) => {$(
        impl GatotkacaAsyncRead for $io {
            fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
                poll_read_tokio(self, cx, buf)
            }
        }

        impl GatotkacaStreamRead for $io {
            async fn read(&mut self, mut buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
                // `read_buf` fills the uninitialised spare capacity, but would grow a full `Vec`: no spare reads nothing.
                if buf.len() == buf.capacity() {
                    return (Ok(0), buf);
                }
                let result = tokio::io::AsyncReadExt::read_buf(self, &mut buf).await;
                (result, buf)
            }
        }
    )*};
}

/// The write traits through tokio's `AsyncWrite`, keeping the owned-buffer and zero-copy defaults (which copy).
macro_rules! tokio_write {
    ($($io:ty),* $(,)?) => {$(
        impl GatotkacaAsyncWrite for $io {
            fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
                AsyncWrite::poll_write(self, cx, buf)
            }

            fn poll_write_vectored(self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
                AsyncWrite::poll_write_vectored(self, cx, bufs)
            }

            fn is_write_vectored(&self) -> bool {
                AsyncWrite::is_write_vectored(self)
            }

            fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                AsyncWrite::poll_flush(self, cx)
            }

            fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                AsyncWrite::poll_shutdown(self, cx)
            }
        }

        impl GatotkacaStreamWrite for $io {
                    type File = TokioFile;
        }
    )*};
}

tokio_read!(TcpStream, OwnedReadHalf);
tokio_write!(TcpStream, OwnedWriteHalf);
#[cfg(unix)]
tokio_read!(tokio::net::UnixStream, tokio::net::unix::OwnedReadHalf);
#[cfg(unix)]
tokio_write!(tokio::net::UnixStream, tokio::net::unix::OwnedWriteHalf);
#[cfg(unix)]
tokio_read!(Tls, tokio::io::ReadHalf<Tls>);
#[cfg(unix)]
tokio_write!(Tls, tokio::io::WriteHalf<Tls>);

impl GatotkacaStream for TcpStream {
    type ReadHalf = OwnedReadHalf;
    type WriteHalf = OwnedWriteHalf;

    fn into_split(self) -> (OwnedReadHalf, OwnedWriteHalf) {
        TcpStream::into_split(self)
    }
}

impl GatotkacaTcpStream for TcpStream {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        TcpStream::local_addr(self)
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        TcpStream::peer_addr(self)
    }

    fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        TcpStream::set_nodelay(self, nodelay)
    }

    fn nodelay(&self) -> io::Result<bool> {
        TcpStream::nodelay(self)
    }
}

#[cfg(unix)]
impl GatotkacaStream for Tls {
    type ReadHalf = tokio::io::ReadHalf<Tls>;
    type WriteHalf = tokio::io::WriteHalf<Tls>;

    fn into_split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        tokio::io::split(self)
    }
}

impl GatotkacaDatagramSocket for UdpSocket {
    type Addr = SocketAddr;

    fn local_addr(&self) -> io::Result<SocketAddr> {
        UdpSocket::local_addr(self)
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        UdpSocket::peer_addr(self)
    }

    fn connect<'a>(&'a self, addr: &'a SocketAddr) -> impl Future<Output = io::Result<()>> + Send + 'a {
        UdpSocket::connect(self, *addr)
    }

    async fn send_to<'a>(&'a self, buf: Vec<u8>, addr: &'a SocketAddr) -> (io::Result<usize>, Vec<u8>) {
        (UdpSocket::send_to(self, &buf, *addr).await, buf)
    }

    // The receives fill the uninitialised spare capacity through `recv_buf*`, which would grow a full `Vec` instead; with no
    // spare capacity they receive into an empty slice, which drops the datagram whole, as the truncation rule says.
    async fn recv_from(&self, mut buf: Vec<u8>) -> (io::Result<(usize, SocketAddr)>, Vec<u8>) {
        let result = if buf.len() == buf.capacity() {
            UdpSocket::recv_from(self, &mut []).await
        } else {
            UdpSocket::recv_buf_from(self, &mut buf).await
        };
        (result, buf)
    }

    async fn send(&self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
        (UdpSocket::send(self, &buf).await, buf)
    }

    async fn recv(&self, mut buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
        let result =
            if buf.len() == buf.capacity() { UdpSocket::recv(self, &mut []).await } else { UdpSocket::recv_buf(self, &mut buf).await };
        (result, buf)
    }

    async fn send_bytes_to<'a>(&'a self, buf: Bytes, addr: &'a SocketAddr) -> (io::Result<usize>, Bytes) {
        // No `SENDMSG_ZC` in tokio: an ordinary send from the shared buffer.
        (UdpSocket::send_to(self, &buf, *addr).await, buf)
    }

    async fn send_bytes(&self, buf: Bytes) -> (io::Result<usize>, Bytes) {
        (UdpSocket::send(self, &buf).await, buf)
    }
}

/// `bind_unix` and `bind_unix_datagram` take a path or an abstract name; an unnamed address would autobind on Linux.
#[cfg(unix)]
fn reject_unnamed(addr: &UnixSocketAddr) -> io::Result<()> {
    if addr.is_unnamed() { Err(io::Error::new(io::ErrorKind::InvalidInput, "cannot bind to an unnamed address")) } else { Ok(()) }
}

#[cfg(unix)]
impl GatotkacaListener for tokio::net::UnixListener {
    type Stream = tokio::net::UnixStream;
    type Addr = UnixSocketAddr;

    async fn accept(&self) -> io::Result<(tokio::net::UnixStream, UnixSocketAddr)> {
        // tokio's accept is cancel-safe, and its address wraps std's, so the conversion is a move.
        let (stream, addr) = tokio::net::UnixListener::accept(self).await?;
        Ok((stream, addr.into()))
    }

    fn local_addr(&self) -> io::Result<UnixSocketAddr> {
        tokio::net::UnixListener::local_addr(self).map(Into::into)
    }
}

#[cfg(unix)]
impl GatotkacaStream for tokio::net::UnixStream {
    type ReadHalf = tokio::net::unix::OwnedReadHalf;
    type WriteHalf = tokio::net::unix::OwnedWriteHalf;

    fn into_split(self) -> (Self::ReadHalf, Self::WriteHalf) {
        tokio::net::UnixStream::into_split(self)
    }
}

#[cfg(unix)]
impl GatotkacaUnixStream for tokio::net::UnixStream {
    fn local_addr(&self) -> io::Result<UnixSocketAddr> {
        tokio::net::UnixStream::local_addr(self).map(Into::into)
    }

    fn peer_addr(&self) -> io::Result<UnixSocketAddr> {
        tokio::net::UnixStream::peer_addr(self).map(Into::into)
    }

    fn peer_cred(&self) -> io::Result<UnixCredentials> {
        let cred = tokio::net::UnixStream::peer_cred(self)?;
        Ok(UnixCredentials::new(cred.uid(), cred.gid(), cred.pid()))
    }
}

/// Runs `call` on a std view of `socket`'s descriptor, for the address-based calls tokio offers only for paths.
#[cfg(unix)]
fn with_std<R>(socket: &tokio::net::UnixDatagram, call: impl FnOnce(&std::os::unix::net::UnixDatagram) -> R) -> R {
    use std::os::fd::{AsRawFd, FromRawFd};
    // SAFETY: the descriptor is open and owned by `socket`, which outlives this call through the borrow. `ManuallyDrop` keeps
    // the std view from closing it, and the view is used only for `send_to_addr` / `connect_addr`, which neither close it nor
    // change its blocking mode (tokio set it non-blocking, so a full buffer is `WouldBlock`, which `async_io` waits out).
    let view = std::mem::ManuallyDrop::new(unsafe { std::os::unix::net::UnixDatagram::from_raw_fd(socket.as_raw_fd()) });
    call(&view)
}

#[cfg(unix)]
impl GatotkacaDatagramSocket for tokio::net::UnixDatagram {
    type Addr = UnixSocketAddr;

    fn local_addr(&self) -> io::Result<UnixSocketAddr> {
        tokio::net::UnixDatagram::local_addr(self).map(Into::into)
    }

    fn peer_addr(&self) -> io::Result<UnixSocketAddr> {
        tokio::net::UnixDatagram::peer_addr(self).map(Into::into)
    }

    fn connect<'a>(&'a self, addr: &'a UnixSocketAddr) -> impl Future<Output = io::Result<()>> + Send + 'a {
        // Connecting a datagram socket never waits.
        std::future::ready(with_std(self, |socket| socket.connect_addr(addr)))
    }

    async fn send_to<'a>(&'a self, buf: Vec<u8>, addr: &'a UnixSocketAddr) -> (io::Result<usize>, Vec<u8>) {
        let result = self.async_io(tokio::io::Interest::WRITABLE, || with_std(self, |socket| socket.send_to_addr(&buf, addr))).await;
        (result, buf)
    }

    async fn recv_from(&self, mut buf: Vec<u8>) -> (io::Result<(usize, UnixSocketAddr)>, Vec<u8>) {
        // As for UDP: uninitialised spare capacity, and no spare capacity drops the datagram whole.
        let result = if buf.len() == buf.capacity() {
            tokio::net::UnixDatagram::recv_from(self, &mut []).await
        } else {
            tokio::net::UnixDatagram::recv_buf_from(self, &mut buf).await
        };
        (result.map(|(read, addr)| (read, addr.into())), buf)
    }

    async fn send(&self, buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
        (tokio::net::UnixDatagram::send(self, &buf).await, buf)
    }

    async fn recv(&self, mut buf: Vec<u8>) -> (io::Result<usize>, Vec<u8>) {
        let result = if buf.len() == buf.capacity() {
            tokio::net::UnixDatagram::recv(self, &mut []).await
        } else {
            tokio::net::UnixDatagram::recv_buf(self, &mut buf).await
        };
        (result, buf)
    }

    async fn send_bytes_to<'a>(&'a self, buf: Bytes, addr: &'a UnixSocketAddr) -> (io::Result<usize>, Bytes) {
        // Unix sockets have no zero copy: one kernel copy from the shared buffer.
        let result = self.async_io(tokio::io::Interest::WRITABLE, || with_std(self, |socket| socket.send_to_addr(&buf, addr))).await;
        (result, buf)
    }

    async fn send_bytes(&self, buf: Bytes) -> (io::Result<usize>, Bytes) {
        (tokio::net::UnixDatagram::send(self, &buf).await, buf)
    }
}
