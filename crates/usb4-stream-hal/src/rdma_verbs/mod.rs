//! Native RDMA Verbs (`libibverbs` / macOS `/usr/lib/librdma.dylib`) transport.
//!
//! Loads the system RDMA verbs library dynamically at runtime via `libloading`
//! so builds succeed cleanly without C header/linker dependencies on either
//! macOS (Apple Silicon Thunderbolt RDMA, macOS 26.2+) or Linux (`libibverbs.so.1`).
//!
//! Uses a fixed 2-MR ring design (`64` TX slots + `128` RX slots of `65_664` bytes)
//! to guarantee zero per-packet heap allocation while staying well below Apple's
//! early-driver memory-region ceiling.

use std::{
    ffi::{c_char, c_int, c_uint, c_void},
    sync::Arc,
};
use usb4_proto::{Error, Result};
use verbs_ffi::*;

mod discovery;
pub mod verbs_ffi;
use discovery::*;
mod endpoint;
use endpoint::*;
#[cfg(test)]
mod tests;
mod transport;

pub use discovery::RdmaDeviceInfo;
pub use discovery::RdmaDiscoveryReport;
pub use discovery::discover_rdma_devices;
pub use endpoint::RdmaPendingEndpoint;
pub use endpoint::RdmaQpMetadata;
pub use transport::RdmaVerbsLink;

pub const TX_SLOTS: usize = 64;

pub const RX_SLOTS: usize = 128;

pub const SLOT_BYTES: usize = 65_664; // 64-byte aligned, >= MAX_FRAME (65640)

const CQ_DEPTH: c_int = 256;

type FnGetDeviceList = unsafe extern "C" fn(*mut c_int) -> *mut *mut IbvDevice;

type FnFreeDeviceList = unsafe extern "C" fn(*mut *mut IbvDevice);

type FnGetDeviceName = unsafe extern "C" fn(*mut IbvDevice) -> *const c_char;

type FnGetDeviceGuid = unsafe extern "C" fn(*mut IbvDevice) -> u64;

type FnOpenDevice = unsafe extern "C" fn(*mut IbvDevice) -> *mut IbvContext;

type FnCloseDevice = unsafe extern "C" fn(*mut IbvContext) -> c_int;

type FnQueryPort = unsafe extern "C" fn(*mut IbvContext, u8, *mut IbvPortAttr) -> c_int;

type FnQueryGid = unsafe extern "C" fn(*mut IbvContext, u8, c_int, *mut IbvGid) -> c_int;

type FnAllocPd = unsafe extern "C" fn(*mut IbvContext) -> *mut IbvPd;

type FnDeallocPd = unsafe extern "C" fn(*mut IbvPd) -> c_int;

type FnRegMr = unsafe extern "C" fn(*mut IbvPd, *mut c_void, usize, c_int) -> *mut IbvMr;

type FnDeregMr = unsafe extern "C" fn(*mut IbvMr) -> c_int;

type FnCreateCompChannel = unsafe extern "C" fn(*mut IbvContext) -> *mut IbvCompChannel;

type FnDestroyCompChannel = unsafe extern "C" fn(*mut IbvCompChannel) -> c_int;

type FnCreateCq = unsafe extern "C" fn(
    *mut IbvContext,
    c_int,
    *mut c_void,
    *mut IbvCompChannel,
    c_int,
) -> *mut IbvCq;

type FnDestroyCq = unsafe extern "C" fn(*mut IbvCq) -> c_int;

type FnGetCqEvent =
    unsafe extern "C" fn(*mut IbvCompChannel, *mut *mut IbvCq, *mut *mut c_void) -> c_int;

type FnAckCqEvents = unsafe extern "C" fn(*mut IbvCq, c_uint);

type FnCreateQp = unsafe extern "C" fn(*mut IbvPd, *mut IbvQpInitAttr) -> *mut IbvQp;

type FnModifyQp = unsafe extern "C" fn(*mut IbvQp, *mut IbvQpAttr, c_int) -> c_int;

type FnDestroyQp = unsafe extern "C" fn(*mut IbvQp) -> c_int;

struct VerbsApi {
    _lib: libloading::Library,
    get_device_list: FnGetDeviceList,
    free_device_list: FnFreeDeviceList,
    get_device_name: FnGetDeviceName,
    get_device_guid: FnGetDeviceGuid,
    open_device: FnOpenDevice,
    close_device: FnCloseDevice,
    query_port_compat: FnQueryPort,
    query_gid: FnQueryGid,
    alloc_pd: FnAllocPd,
    dealloc_pd: FnDeallocPd,
    reg_mr: FnRegMr,
    dereg_mr: FnDeregMr,
    create_comp_channel: Option<FnCreateCompChannel>,
    destroy_comp_channel: Option<FnDestroyCompChannel>,
    create_cq: FnCreateCq,
    destroy_cq: FnDestroyCq,
    get_cq_event: Option<FnGetCqEvent>,
    ack_cq_events: Option<FnAckCqEvents>,
    create_qp: FnCreateQp,
    modify_qp: FnModifyQp,
    destroy_qp: FnDestroyQp,
}

unsafe fn load_sym<T: Copy>(lib: &libloading::Library, name: &[u8]) -> Result<T> {
    // SAFETY: caller provides the exact C symbol name and matching function signature `T`.
    let sym = unsafe { lib.get::<T>(name) }.map_err(|e| {
        Error::Config(format!(
            "missing RDMA verbs symbol {}: {e}",
            String::from_utf8_lossy(name)
        ))
    })?;
    Ok(*sym)
}

impl VerbsApi {
    fn load() -> Result<Arc<Self>> {
        let candidates: &[&str] = if cfg!(target_os = "macos") {
            &["/usr/lib/librdma.dylib", "/usr/lib/rdma/libibverbs.dylib"]
        } else {
            &["libibverbs.so.1", "libibverbs.so"]
        };
        let mut last_err = None;
        let mut lib = None;
        for path in candidates {
            // SAFETY: loading system RDMA verbs shared library from standard paths.
            match unsafe { libloading::Library::new(*path) } {
                Ok(l) => {
                    lib = Some(l);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let lib = lib.ok_or_else(|| {
            Error::Config(format!(
                "unable to load RDMA verbs library: {}",
                last_err.map_or_else(|| "not found".into(), |e| e.to_string())
            ))
        })?;
        // SAFETY: every symbol signature below matches `<infiniband/verbs.h>`.
        unsafe {
            Ok(Arc::new(Self {
                get_device_list: load_sym(&lib, b"ibv_get_device_list\0")?,
                free_device_list: load_sym(&lib, b"ibv_free_device_list\0")?,
                get_device_name: load_sym(&lib, b"ibv_get_device_name\0")?,
                get_device_guid: load_sym(&lib, b"ibv_get_device_guid\0")?,
                open_device: load_sym(&lib, b"ibv_open_device\0")?,
                close_device: load_sym(&lib, b"ibv_close_device\0")?,
                query_port_compat: load_sym(&lib, b"ibv_query_port\0")?,
                query_gid: load_sym(&lib, b"ibv_query_gid\0")?,
                alloc_pd: load_sym(&lib, b"ibv_alloc_pd\0")?,
                dealloc_pd: load_sym(&lib, b"ibv_dealloc_pd\0")?,
                reg_mr: load_sym(&lib, b"ibv_reg_mr\0")?,
                dereg_mr: load_sym(&lib, b"ibv_dereg_mr\0")?,
                create_comp_channel: lib
                    .get::<FnCreateCompChannel>(b"ibv_create_comp_channel\0")
                    .ok()
                    .map(|s| *s),
                destroy_comp_channel: lib
                    .get::<FnDestroyCompChannel>(b"ibv_destroy_comp_channel\0")
                    .ok()
                    .map(|s| *s),
                create_cq: load_sym(&lib, b"ibv_create_cq\0")?,
                destroy_cq: load_sym(&lib, b"ibv_destroy_cq\0")?,
                get_cq_event: lib
                    .get::<FnGetCqEvent>(b"ibv_get_cq_event\0")
                    .ok()
                    .map(|s| *s),
                ack_cq_events: lib
                    .get::<FnAckCqEvents>(b"ibv_ack_cq_events\0")
                    .ok()
                    .map(|s| *s),
                create_qp: load_sym(&lib, b"ibv_create_qp\0")?,
                modify_qp: load_sym(&lib, b"ibv_modify_qp\0")?,
                destroy_qp: load_sym(&lib, b"ibv_destroy_qp\0")?,
                _lib: lib,
            }))
        }
    }

    unsafe fn query_port(&self, ctx: *mut IbvContext, port_num: u8) -> Result<IbvPortAttr> {
        let mut attr = IbvPortAttr::default();
        // SAFETY: `ctx` is a valid opened `IbvContext` pointer.
        let abi = unsafe { (*ctx).abi_compat };
        if abi == usize::MAX as *mut c_void {
            // Read `sz` (immediately before `context` in `struct verbs_context`) before
            // subtracting the full `offset_of!(VerbsContext, context)` so we never form an
            // out-of-bounds pointer on older providers with a smaller `verbs_context`.
            // SAFETY: `abi_compat == UINTPTR_MAX` guarantees `sz` immediately precedes `context`.
            let sz_ptr =
                unsafe { (ctx as *const u8).sub(std::mem::size_of::<usize>()) }.cast::<usize>();
            // SAFETY: `abi_compat == UINTPTR_MAX` guarantees `sz` immediately precedes `context`.
            let sz = unsafe { *sz_ptr };
            if sz >= std::mem::size_of::<VerbsContext>() {
                let offset = std::mem::offset_of!(VerbsContext, context);
                // SAFETY: `sz >= size_of::<VerbsContext>()` guarantees the full `VerbsContext` is in bounds.
                let vctx = unsafe { (ctx as *const u8).sub(offset).cast::<VerbsContext>() };
                // SAFETY: `vctx` is live and `query_port` is at offset 0.
                if let Some(qp_fn) = unsafe { (*vctx).query_port } {
                    // SAFETY: `attr` is writable stack storage of `sizeof(IbvPortAttr)`.
                    let rc =
                        unsafe { qp_fn(ctx, port_num, &mut attr, std::mem::size_of_val(&attr)) };
                    if rc == 0 {
                        return Ok(attr);
                    }
                    if rc != libc::EOPNOTSUPP && rc != libc::ENOSYS {
                        return Err(std::io::Error::from_raw_os_error(rc).into());
                    }
                }
            }
        }
        // SAFETY: fallback to legacy `ibv_query_port` symbol.
        let rc = unsafe { (self.query_port_compat)(ctx, port_num, &mut attr) };
        if rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }
        Ok(attr)
    }
}
