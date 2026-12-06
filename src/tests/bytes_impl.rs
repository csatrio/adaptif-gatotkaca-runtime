//! [`GatotkacaBytes`] for `bytes::Bytes`, the buffer every reference implementation uses. The trait mirrors it, so each method
//! forwards.

use std::ops::RangeBounds;

use bytes::Bytes;

use crate::bytes::GatotkacaBytes;

impl GatotkacaBytes for Bytes {
    fn copy_from_slice(data: &[u8]) -> Self {
        Bytes::copy_from_slice(data)
    }

    fn slice(&self, range: impl RangeBounds<usize>) -> Self {
        Bytes::slice(self, range)
    }

    fn split_to(&mut self, at: usize) -> Self {
        Bytes::split_to(self, at)
    }

    fn split_off(&mut self, at: usize) -> Self {
        Bytes::split_off(self, at)
    }

    fn truncate(&mut self, len: usize) {
        Bytes::truncate(self, len);
    }
}
