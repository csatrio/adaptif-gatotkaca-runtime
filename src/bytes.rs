//! Shared immutable byte buffers: the interface of [`bytes::Bytes`](https://docs.rs/bytes), as a trait.
//!
//! Zero-copy I/O ([`fs`](crate::fs) reads into registered buffers, [`net`](crate::net) sends that the kernel reads after the
//! call returns) needs a buffer that is cheap to clone and slice and that stays put while the kernel holds it. The crate has no
//! dependencies, so it names that buffer through [`GatotkacaBytes`] instead of depending on the `bytes` crate. An
//! implementation picks the concrete type: usually `bytes::Bytes`, or its own type over a registered buffer pool.
//!
//! A file read handed to a socket send must use one buffer type on both sides. The traits enforce it: a
//! [`GatotkacaNet`](crate::net::GatotkacaNet) names its paired file type, whose `Bytes` is the net's own, so generic code needs
//! only `F: GatotkacaFs<File = N::File>`.

use std::fmt::Debug;
use std::ops::{Deref, RangeBounds};

/// A cheaply cloneable, sliceable, immutable run of bytes. Mirrors the part of `bytes::Bytes` the facade needs: build one
/// (`From<Vec<u8>>`, `From<&'static [u8]>`, [`copy_from_slice`](Self::copy_from_slice), `Default` for empty), read it
/// (`Deref<Target = [u8]>`), share it (`Clone`) and take a part of it ([`slice`](Self::slice)). Code that needs more of
/// `bytes::Bytes` names that type through the implementation.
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
}
