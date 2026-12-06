//! Poll-based byte streams, in the shape of tokio's `AsyncRead` and `AsyncWrite`.
//!
//! These are the borrowed-buffer half of stream I/O: code that only has `poll_*` hooks (protocol stacks, adapters to other
//! ecosystems) reads into and writes from the caller's memory. The owned-buffer half, which completion-based executors need
//! for zero-copy, is on the [`net`](crate::net) stream traits, and is built on these by default.
//!
//! Reads fill a `&mut [u8]` instead of tokio's `ReadBuf`, as `futures-io` does: std has no stable type for a partly
//! initialised buffer, and a plain slice is what every executor and adapter can provide.

use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};

/// Reads bytes from a source, waking the task when more may be available.
pub trait GatotkacaAsyncRead {
    /// Reads into `buf`, returning the count read.
    ///
    /// - `Ready(Ok(n))` with `n > 0`: `buf[..n]` holds new bytes.
    /// - `Ready(Ok(0))`: end of stream.
    /// - `Pending`: nothing available; the task is woken when there may be.
    /// - `Ready(Err(e))`: an I/O error. `WouldBlock` is never returned; it becomes `Pending`.
    ///
    /// Do not poll with an empty `buf` to probe the stream: a source may return `Ok(0)`, or wait for readiness first.
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>>;
}

/// Writes bytes to a sink, waking the task when it may accept more.
pub trait GatotkacaAsyncWrite {
    /// Writes from `buf`, returning the count written, which may be less than `buf.len()`. `Ready(Ok(0))` with a non-empty
    /// `buf` means the sink accepts no more bytes. `Pending` means nothing was written; the task is woken when it may be.
    ///
    /// A caller that got `Pending` retries with the same bytes first. An implementation that submits the write to the kernel
    /// before it completes (io_uring) relies on this, as tokio-style writers already do.
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>>;

    /// Writes from several buffers in order, as one write where the sink supports it. The default writes the first non-empty
    /// buffer.
    fn poll_write_vectored(self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let buf = bufs.iter().find(|buf| !buf.is_empty()).map_or(&[][..], |buf| &**buf);
        self.poll_write(cx, buf)
    }

    /// Whether [`poll_write_vectored`](Self::poll_write_vectored) writes more than one buffer at a time. Callers use it to
    /// decide whether to gather small writes into one buffer first. The default is `false`.
    fn is_write_vectored(&self) -> bool {
        false
    }

    /// Pushes out anything the sink buffers. Completes once everything written so far has been handed to the OS.
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

    /// Flushes, then closes the write direction (a TCP FIN, a TLS close-notify). Reading may continue. Writing afterwards
    /// fails.
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>>;
}
