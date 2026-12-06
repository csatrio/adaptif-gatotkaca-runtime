//! A tokio implementation of the `net` traits, to prove they map onto a readiness-based executor.
//!
//! Streams implement the poll methods through tokio's `AsyncRead` / `AsyncWrite`, and override the owned `read` to read into
//! the uninitialised spare capacity (`read_buf`), so no read pays for zeroing it. Writes keep the defaults: tokio has neither
//! `SEND_ZC` nor splice, so `write_bytes`, `write_bytes_vectored` and `send_file` copy, which the contract allows. TLS is tokio-rustls in
//! user space (unix only, where the test crypto builds); elsewhere `accept_tls` is `Unsupported` and hands the stream back.

use std::future::Future;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpSocket, TcpStream, UdpSocket};
use tokio::runtime::Handle;

use super::fs_impl::TokioFile;
use super::tokio_impl::TokioHandle;
use crate::net::{
    GatotkacaAsyncRead, GatotkacaAsyncWrite, GatotkacaNet, GatotkacaStream, GatotkacaStreamRead, GatotkacaStreamWrite,
    GatotkacaTcpListener, GatotkacaTcpStream, GatotkacaUdpSocket, ListenOptions, TlsAcceptError,
};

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
    type Bytes = Bytes;
    type File = TokioFile;
    type TcpListener = TcpListener;
    type TcpStream = TcpStream;
    type UdpSocket = UdpSocket;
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

impl GatotkacaTcpListener for TcpListener {
    type Stream = TcpStream;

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
            type Bytes = Bytes;
            type File = TokioFile;
        }
    )*};
}

tokio_read!(TcpStream, OwnedReadHalf);
tokio_write!(TcpStream, OwnedWriteHalf);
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

impl GatotkacaUdpSocket for UdpSocket {
    type Bytes = Bytes;

    fn local_addr(&self) -> io::Result<SocketAddr> {
        UdpSocket::local_addr(self)
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        UdpSocket::peer_addr(self)
    }

    fn connect(&self, addr: SocketAddr) -> impl Future<Output = io::Result<()>> + Send + '_ {
        UdpSocket::connect(self, addr)
    }

    async fn send_to(&self, buf: Vec<u8>, addr: SocketAddr) -> (io::Result<usize>, Vec<u8>) {
        (UdpSocket::send_to(self, &buf, addr).await, buf)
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

    async fn send_bytes_to(&self, buf: Bytes, addr: SocketAddr) -> (io::Result<usize>, Bytes) {
        // No `SENDMSG_ZC` in tokio: an ordinary send from the shared buffer.
        (UdpSocket::send_to(self, &buf, addr).await, buf)
    }
}
