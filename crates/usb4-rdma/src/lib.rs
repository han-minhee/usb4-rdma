//! Client SDK for tagged messaging and one-sided RDMA over USB4.
//!
//! Start `usb4-rdma-ctl serve` on each host and set `USB4_RDMA_SOCKET` to the
//! local daemon's Unix socket. The [two-host setup guide] covers provisioning
//! the fabric. Use [a protection domain](ProtectionDomain) to register memory
//! and establish [queue pairs](QueuePair). Poll the associated
//! [completion queue](CompletionQueue) before reusing memory for posted work.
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
    AccessFlags, BorrowedMr, CompletionQueue, ConnectionRequest, Context, DeviceAttr,
    EndpointHandle, Error, FabricStats, Listener, MrRef, NodeId, OwnedMr, ProtectionDomain,
    QueuePair, Result, WcOpcode, WcStatus, WorkCompletion,
};
