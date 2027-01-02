//! Client SDK for tagged messaging and one-sided RDMA over USB4.
//!
//! Start `usb4-rdmad` on each host (`-n 1` on the peer), then connect
//! with [`Context::open_default`]. Query capabilities and live telemetry with
//! [`Context::query_device`] and [`Context::stats`]. See the
//! [two-host setup guide] for link provisioning. Use a [`ProtectionDomain`]
//! to allocate or register memory (including Linux `dma-buf` descriptors via
//! [`ProtectionDomain::reg_mr_dmabuf`] and [`OwnedMr::is_dmabuf_synced`]),
//! establish [`QueuePair`]s, and poll the [`CompletionQueue`] before reusing
//! memory for posted work.
//!
//! ```no_run
//! use usb4_rdma::{AccessFlags, Context, Result};
//!
//! fn main() -> Result<()> {
//!     let context = Context::open_default()?;
//!     let domain = context.alloc_pd();
//!     let memory = domain.alloc_mr(4096, AccessFlags::LOCAL_WRITE)?;
//!     memory.write_bytes(0, b"hello from USB4 RDMA")?;
//!     println!("registered {} bytes on node {}", memory.len(), context.stats()?.node);
//!     Ok(())
//! }
//! ```
//!
//! [two-host setup guide]: https://github.com/han-minhee/usb4-rdma/blob/main/docs/QUICKSTART.md

#![forbid(unsafe_code)]

#[doc(inline)]
pub use usb4_rdma_core::{
    AccessFlags, BorrowedMr, ChecksumMode, CompletionQueue, ConnectionRequest, Context, DeviceAttr,
    EndpointHandle, Error, FabricStats, LinkGeneration, LinkStats, Listener, MrRef, NodeId,
    OwnedMr, ProtectionDomain, QueuePair, RdmaTransport, RdmaTransportDescriptor, Result,
    RoutingPolicy, TransportKind, WcOpcode, WcStatus, WorkCompletion, default_socket_path,
};

#[cfg(any(
    feature = "gpu-cuda",
    feature = "gpu-rocm",
    feature = "gpu-ze",
    feature = "gpu-uma"
))]
pub use usb4_gpu_staging as gpu_staging;
