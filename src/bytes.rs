//! Shared immutable byte buffers: the interface of [`bytes::Bytes`](https://docs.rs/bytes), as a trait.
//!
//! Zero-copy I/O ([`fs`](crate::fs) reads into registered buffers, [`net`](crate::net) sends that the kernel reads after the
//! call returns) needs a buffer that is cheap to clone and slice and that stays put while the kernel holds it. The crate has no
//! dependencies, so it names that buffer through [`GatotkacaBytes`] instead of depending on the `bytes` crate. An
//! implementation picks the concrete type: usually `bytes::Bytes`, or its own type over a registered buffer pool.
//!
//! Two implementations that should exchange buffers (a file read handed to a socket send) must use the same type. Generic code
//! says so with an equality bound, `N: GatotkacaNet<Bytes = <F::File as GatotkacaFile>::Bytes>`.

use std::fmt::Debug;
use std::ops::{Deref, RangeBounds};

/// A cheaply cloneable, sliceable, immutable run of bytes. Mirrors the read-only part of `bytes::Bytes`.
///
/// Every clone and slice views the same memory, which stays valid and unchanged while any of them lives. That is what lets an
/// implementation hand the memory to the kernel and keep a clone until the kernel is done.
pub trait GatotkacaBytes:
    Clone + Debug + Default + Send + Sync + Unpin + 'static + Deref<Target = [u8]> + AsRef<[u8]> + From<Vec<u8>> + From<&'static [u8]>
{
    /// Copies `data` into a new buffer.
    fn copy_from_slice(data: &[u8]) -> Self;

    /// A view of `range` of this buffer, sharing its memory.
    ///
    /// # Panics
    ///
    /// Panics if `range` is out of bounds or decreasing.
    fn slice(&self, range: impl RangeBounds<usize>) -> Self;

    /// Splits off and returns `[0, at)`, leaving `[at, len)` in `self`. Shares memory; copies nothing.
    ///
    /// # Panics
    ///
    /// Panics if `at > len`.
    fn split_to(&mut self, at: usize) -> Self;

    /// Splits off and returns `[at, len)`, leaving `[0, at)` in `self`. Shares memory; copies nothing.
    ///
    /// # Panics
    ///
    /// Panics if `at > len`.
    fn split_off(&mut self, at: usize) -> Self;

    /// Shortens the view to `len` bytes. Does nothing if it is already that short.
    fn truncate(&mut self, len: usize);
}
