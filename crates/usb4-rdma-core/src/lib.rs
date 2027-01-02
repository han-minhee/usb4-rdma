//! Virtual queue pairs, protected memory, and multi-rail progress over USB4 streams.

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!("usb4-rdma requires Linux or macOS host interfaces");

pub mod config;
pub mod discovery;
pub(crate) mod fast_hash;
pub mod pool;
pub mod rdma;

pub use usb4_proto::{Error, NodeId, Result, protocol, reassembly};
pub use usb4_stream_hal::TransportKind;
pub use usb4_stream_hal::transport::{LinkGeneration, RdmaTransport, RdmaTransportDescriptor};

mod context;
mod fabric;
pub mod host_memory;
pub mod ipc;
pub mod mr;
mod mr_table;
pub mod oob;
mod qp;
mod service;
pub mod tagged;

pub use config::RoutingPolicy;
pub use context::{
    CompletionQueue, Context, FabricStats, LinkStats, ProtectionDomain, default_socket_path,
};
pub use fabric::{
    ChecksumMode, Fabric, LinkFailure, LinkFailureCause, Route, Routes, USB4_MAX_ROUTERS,
};
pub use mr::{BorrowedMr, MrRef, OwnedMr};
pub use mr_table::DEFAULT_MAX_MR_BYTES;
pub use oob::{OobConfig, OobDevice, TunDevice};
pub use qp::{ConnectionRequest, Listener, QueuePair};
pub use rdma::{AccessFlags, DeviceAttr, EndpointHandle, WcOpcode, WcStatus, WorkCompletion};
pub use service::Service;
