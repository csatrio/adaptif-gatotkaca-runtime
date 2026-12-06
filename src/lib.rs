//! Runtime abstraction for the adaptif-gatotkaca engine.
//!
//! A uniform facade over execution models. Crates written against these traits run unchanged on tokio, a thread pool, a
//! thread-per-core executor or anything else an implementation plugs in. Only the interface lives here; implementations live
//! in their own crates. See the README for the contract thread-per-core implementations must keep.

pub mod cancellation;
pub mod fs;
pub mod io;
mod macros;
pub mod net;
pub mod readiness;
pub mod runtime;
pub mod signals;
pub mod task_local;
pub mod timers;

/// The `bytes` crate, whose [`Bytes`](bytes::Bytes) is the shared buffer of every zero-copy call
/// ([`read_bytes_at`](fs::GatotkacaFile::read_bytes_at), [`write_bytes`](net::GatotkacaStreamWrite::write_bytes),
/// [`send_bytes_to`](net::GatotkacaDatagramSocket::send_bytes_to)). Re-exported so implementations and callers use the
/// facade's version.
///
/// A completion-based implementation keeps a clone while the kernel reads the pages, and can hand out memory of its own
/// (a registered buffer that returns to its pool on drop) through `Bytes::from_owner`.
pub use bytes;

#[cfg(test)]
mod tests;
