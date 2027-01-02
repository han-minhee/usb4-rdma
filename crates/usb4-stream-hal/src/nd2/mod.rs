//! Pure-Rust integration for Microsoft `windows-usb4-rdma` (`v0.1.1`, `ndprov.dll` NDv2 COM SPI).
//!
//! Zero C/C++ build dependencies: loads `ndprov.dll` at runtime via `libloading` and invokes
//! `IND2Provider` / `IND2Adapter` / `IND2CompletionQueue` / `IND2MemoryRegion` / `IND2QueuePair`
//! through exact `#[repr(C)]` COM vtables matching `ndspi.h` and `ndprov.h`.
//!
//! Key `v0.1.1` provider invariants (verified against `microsoft/windows-usb4-rdma`):
//! - `DllGetClassObject` checks `IID_IND2Provider` directly (no `IClassFactory` indirection).
//! - Data path is strictly two-sided `Send`/`Receive` (`Read`/`Write`/`Bind`/`Invalidate` return
//!   `ND_NOT_SUPPORTED`).
//! - Buffers and MR registrations must be 4 KiB page-aligned (`RDMA_PAGE_SIZE`), MR length must be
//!   a multiple of 4 KiB, and `nSge <= 1`.
//! - Multi-cable topologies require distinct `/30` IPv4 subnets (default `169.254.0.0/16` overlaps
//!   across adapters and breaks `NdResolveAddress`).

pub mod discovery;
pub mod ffi;
#[cfg(test)]
mod tests;
pub mod transport;

pub use discovery::{
    Nd2AddressAnalysis, Nd2ProbeReport, Nd2SubnetInfo, analyze_addresses, probe_nd2,
};
pub use ffi::{
    CLSID_ND_USB4_PROVIDER, Guid, IID_IND2_ADAPTER, IID_IND2_COMPLETION_QUEUE, IID_IND2_CONNECTOR,
    IID_IND2_LISTENER, IID_IND2_MEMORY_REGION, IID_IND2_MEMORY_WINDOW, IID_IND2_OVERLAPPED,
    IID_IND2_PROVIDER, IID_IND2_QUEUE_PAIR, IID_IND2_SHARED_RECEIVE_QUEUE, IID_IUNKNOWN,
    ND_BUFFER_OVERFLOW, ND_CONNECTION_ABORTED, ND_CONNECTION_ACTIVE, ND_CONNECTION_INVALID,
    ND_CONNECTION_REFUSED, ND_CQ_NOTIFY_ANY, ND_CQ_NOTIFY_ERRORS, ND_CQ_NOTIFY_SOLICITED,
    ND_DEVICE_BUSY, ND_DEVICE_NOT_READY, ND_DEVICE_REMOVED, ND_HOST_UNREACHABLE,
    ND_INVALID_ADDRESS, ND_INVALID_BUFFER_SIZE, ND_INVALID_DEVICE_REQUEST, ND_INVALID_DEVICE_STATE,
    ND_INVALID_HANDLE, ND_INVALID_PARAMETER, ND_IO_TIMEOUT, ND_MR_FLAG_ALLOW_LOCAL_WRITE,
    ND_NETWORK_UNREACHABLE, ND_NO_MEMORY, ND_NO_MORE_ENTRIES, ND_NOT_SUPPORTED,
    ND_OP_FLAG_SEND_AND_SOLICIT_EVENT, ND_OP_FLAG_SILENT_SUCCESS, ND_PENDING, ND_REMOTE_ERROR,
    ND_SUCCESS, ND_TIMEOUT, ND_UNSUCCESSFUL, NDPROV_CM_VERSION, NDPROV_MAX_PRIVATE_DATA,
    NDPROV_MAX_QUEUE_DEPTH, Nd2AdapterInfo, Nd2RequestType, Nd2Result, Nd2Sge, RDMA_PAGE_SIZE,
    candidate_ndprov_paths, hr_is_ok, hr_name,
};
pub use transport::{Nd2Config, Nd2FrameHeader, Nd2Link, Nd2RingLayout};

/// Default installation path for `ndprov.dll` from `microsoft/windows-usb4-rdma` release zips.
pub const DEFAULT_NDPROV_PATH: &str = r"C:\Tools\windows-usb4-rdma\ndprov.dll";

/// Environment variable overriding the `ndprov.dll` path (checked first).
pub const ENV_NDPROV_PATH: &str = "USB4_NDPROV_PATH";

/// Secondary environment variable overriding the `ndprov.dll` path (Dubu alias).
pub const ENV_DUBU_NDPROV_PATH: &str = "DUBU_NDPROV_PATH";

/// Default TCP/NDv2 rendezvous port used by `usb4-rdma` for `nd2://` endpoints.
pub const DEFAULT_ND2_PORT: u16 = 19400;
