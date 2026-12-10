//! Device pointers are staged into CPU-accessible memory before crossing IPC or transport,
//! alongside `dma-buf` synchronization and bounded lazy-unpinning registration caching.

pub const MIN_SLOT: usize = 256 * 1024;
pub const MAX_SLOT: usize = 1024 * 1024;
pub const STAGING_SLOTS: usize = 8;

pub mod cache;
pub mod dmabuf;

#[cfg(any(feature = "cuda", feature = "rocm"))]
mod runtime;
#[cfg(any(feature = "cuda", feature = "rocm"))]
pub use runtime::{Runtime, Staging};

#[cfg(feature = "uma")]
pub mod uma;
#[cfg(feature = "ze")]
pub mod ze;
