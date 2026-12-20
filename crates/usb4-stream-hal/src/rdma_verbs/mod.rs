//! Native RDMA Verbs (`libibverbs` / macOS `/usr/lib/librdma.dylib`) transport.
//!
//! Loads the system RDMA verbs library dynamically at runtime via `libloading`
//! so builds succeed cleanly without C header/linker dependencies on either
//! macOS (Apple Silicon Thunderbolt RDMA, macOS 26.2+) or Linux (`libibverbs.so.1`).
//!
//! Uses a fixed 2-MR ring design (`64` TX slots + `128` RX slots of `65_664` bytes)
//! to guarantee zero per-packet heap allocation while staying well below Apple's
//! early-driver memory-region ceiling.

use crate::{
    Event, FastPoll, LinkCapabilities, StreamTransport, TransportKind, memory::AlignedRegion,
};
use serde::Serialize;
use std::{
    ffi::{CStr, c_char, c_int, c_uint, c_void},
    os::fd::RawFd,
    sync::Arc,
};
use usb4_proto::{
    Error, Result,
    protocol::{FrameHeader, MAX_FRAME, Packet, PacketPool},
};
use verbs_ffi::*;

/// `#[repr(C)]` FFI matching `<infiniband/verbs.h>` (verified against macOS SDK `librdma.tbd`).
pub mod verbs_ffi {
    use super::*;

    pub const IBV_NODE_THUNDERBOLT: c_int = 100;
    pub const IBV_TRANSPORT_UNKNOWN: c_int = -1;
    pub const IBV_TRANSPORT_IB: c_int = 0;
    pub const IBV_TRANSPORT_IWARP: c_int = 1;
    pub const IBV_TRANSPORT_THUNDERBOLT: c_int = 100;

    pub const IBV_LINK_LAYER_UNSPECIFIED: u8 = 0;
    pub const IBV_LINK_LAYER_INFINIBAND: u8 = 1;
    pub const IBV_LINK_LAYER_ETHERNET: u8 = 2;
    pub const IBV_LINK_LAYER_THUNDERBOLT: u8 = 100;

    pub const IBV_PORT_ACTIVE: c_int = 4;

    pub const IBV_MTU_256: c_int = 1;
    pub const IBV_MTU_512: c_int = 2;
    pub const IBV_MTU_1024: c_int = 3;
    pub const IBV_MTU_2048: c_int = 4;
    pub const IBV_MTU_4096: c_int = 5;

    pub const IBV_QPT_RC: c_int = 2;

    pub const IBV_QPS_RESET: c_int = 0;
    pub const IBV_QPS_INIT: c_int = 1;
    pub const IBV_QPS_RTR: c_int = 2;
    pub const IBV_QPS_RTS: c_int = 3;

    pub const IBV_QP_STATE: c_int = 1 << 0;
    pub const IBV_QP_ACCESS_FLAGS: c_int = 1 << 3;
    pub const IBV_QP_PKEY_INDEX: c_int = 1 << 4;
    pub const IBV_QP_PORT: c_int = 1 << 5;
    pub const IBV_QP_AV: c_int = 1 << 7;
    pub const IBV_QP_PATH_MTU: c_int = 1 << 8;
    pub const IBV_QP_TIMEOUT: c_int = 1 << 9;
    pub const IBV_QP_RETRY_CNT: c_int = 1 << 10;
    pub const IBV_QP_RNR_RETRY: c_int = 1 << 11;
    pub const IBV_QP_RQ_PSN: c_int = 1 << 12;
    pub const IBV_QP_MAX_QP_RD_ATOMIC: c_int = 1 << 13;
    pub const IBV_QP_MIN_RNR_TIMER: c_int = 1 << 15;
    pub const IBV_QP_SQ_PSN: c_int = 1 << 16;
    pub const IBV_QP_MAX_DEST_RD_ATOMIC: c_int = 1 << 17;
    pub const IBV_QP_DEST_QPN: c_int = 1 << 20;

    pub const IBV_ACCESS_LOCAL_WRITE: c_int = 1;
    pub const IBV_ACCESS_REMOTE_WRITE: c_int = 1 << 1;
    pub const IBV_ACCESS_REMOTE_READ: c_int = 1 << 2;

    pub const IBV_WR_SEND: c_int = 2;
    pub const IBV_SEND_SIGNALED: c_uint = 1 << 1;

    pub const IBV_WC_SUCCESS: c_int = 0;
    pub const IBV_WC_RECV: c_int = 1 << 7;

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IbvGidGlobal {
        pub subnet_prefix: u64,
        pub interface_id: u64,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub union IbvGid {
        pub raw: [u8; 16],
        pub global: IbvGidGlobal,
    }

    impl Default for IbvGid {
        fn default() -> Self {
            Self { raw: [0; 16] }
        }
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IbvPortAttr {
        pub state: c_int,
        pub max_mtu: c_int,
        pub active_mtu: c_int,
        pub gid_tbl_len: c_int,
        pub port_cap_flags: u32,
        pub max_msg_sz: u32,
        pub bad_pkey_cntr: u32,
        pub qkey_viol_cntr: u32,
        pub pkey_tbl_len: u16,
        pub lid: u16,
        pub sm_lid: u16,
        pub lmc: u8,
        pub max_vl_num: u8,
        pub sm_sl: u8,
        pub subnet_timeout: u8,
        pub init_type_reply: u8,
        pub active_width: u8,
        pub active_speed: u8,
        pub phys_state: u8,
        pub link_layer: u8,
        pub flags: u8,
        pub port_cap_flags2: u16,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IbvWc {
        pub wr_id: u64,
        pub status: c_int,
        pub opcode: c_int,
        pub vendor_err: u32,
        pub byte_len: u32,
        pub imm_data: u32,
        pub qp_num: u32,
        pub src_qp: u32,
        pub wc_flags: c_uint,
        pub pkey_index: u16,
        pub slid: u16,
        pub sl: u8,
        pub dlid_path_bits: u8,
    }

    #[repr(C)]
    pub struct IbvPd {
        pub context: *mut IbvContext,
        pub handle: u32,
    }

    #[repr(C)]
    pub struct IbvMr {
        pub context: *mut IbvContext,
        pub pd: *mut IbvPd,
        pub addr: *mut c_void,
        pub length: usize,
        pub handle: u32,
        pub lkey: u32,
        pub rkey: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IbvGlobalRoute {
        pub dgid: IbvGid,
        pub flow_label: u32,
        pub sgid_index: u8,
        pub hop_limit: u8,
        pub traffic_class: u8,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IbvAhAttr {
        pub grh: IbvGlobalRoute,
        pub dlid: u16,
        pub sl: u8,
        pub src_path_bits: u8,
        pub static_rate: u8,
        pub is_global: u8,
        pub port_num: u8,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IbvQpCap {
        pub max_send_wr: u32,
        pub max_recv_wr: u32,
        pub max_send_sge: u32,
        pub max_recv_sge: u32,
        pub max_inline_data: u32,
    }

    #[repr(C)]
    pub struct IbvQpInitAttr {
        pub qp_context: *mut c_void,
        pub send_cq: *mut IbvCq,
        pub recv_cq: *mut IbvCq,
        pub srq: *mut c_void,
        pub cap: IbvQpCap,
        pub qp_type: c_int,
        pub sq_sig_all: c_int,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IbvQpAttr {
        pub qp_state: c_int,
        pub cur_qp_state: c_int,
        pub path_mtu: c_int,
        pub path_mig_state: c_int,
        pub qkey: u32,
        pub rq_psn: u32,
        pub sq_psn: u32,
        pub dest_qp_num: u32,
        pub qp_access_flags: c_uint,
        pub cap: IbvQpCap,
        pub ah_attr: IbvAhAttr,
        pub alt_ah_attr: IbvAhAttr,
        pub pkey_index: u16,
        pub alt_pkey_index: u16,
        pub en_sqd_async_notify: u8,
        pub sq_draining: u8,
        pub max_rd_atomic: u8,
        pub max_dest_rd_atomic: u8,
        pub min_rnr_timer: u8,
        pub port_num: u8,
        pub timeout: u8,
        pub retry_cnt: u8,
        pub rnr_retry: u8,
        pub alt_port_num: u8,
        pub alt_timeout: u8,
        pub rate_limit: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy, Default)]
    pub struct IbvSge {
        pub addr: u64,
        pub length: u32,
        pub lkey: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IbvSendWrRdma {
        pub remote_addr: u64,
        pub rkey: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IbvSendWrAtomic {
        pub remote_addr: u64,
        pub compare_add: u64,
        pub swap: u64,
        pub rkey: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IbvSendWrUd {
        pub ah: *mut c_void,
        pub remote_qpn: u32,
        pub remote_qkey: u32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub union IbvSendWrUnion {
        pub rdma: IbvSendWrRdma,
        pub atomic: IbvSendWrAtomic,
        pub ud: IbvSendWrUd,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IbvMwBindInfo {
        pub mr: *mut IbvMr,
        pub addr: u64,
        pub length: u64,
        pub mw_access_flags: c_uint,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IbvBindMw {
        pub mw: *mut c_void,
        pub rkey: u32,
        pub bind_info: IbvMwBindInfo,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub struct IbvTso {
        pub hdr: *mut c_void,
        pub hdr_sz: u16,
        pub mss: u16,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    pub union IbvSendWrExt {
        pub bind_mw: IbvBindMw,
        pub tso: IbvTso,
    }

    #[repr(C)]
    pub struct IbvSendWr {
        pub wr_id: u64,
        pub next: *mut IbvSendWr,
        pub sg_list: *mut IbvSge,
        pub num_sge: c_int,
        pub opcode: c_int,
        pub send_flags: c_uint,
        pub imm_data: u32,
        pub wr: IbvSendWrUnion,
        pub qp_type_xrc_remote_srqn: u32,
        pub ext: IbvSendWrExt,
    }

    #[repr(C)]
    pub struct IbvRecvWr {
        pub wr_id: u64,
        pub next: *mut IbvRecvWr,
        pub sg_list: *mut IbvSge,
        pub num_sge: c_int,
    }

    #[repr(C)]
    pub struct IbvQp {
        pub context: *mut IbvContext,
        pub qp_context: *mut c_void,
        pub pd: *mut IbvPd,
        pub send_cq: *mut IbvCq,
        pub recv_cq: *mut IbvCq,
        pub srq: *mut c_void,
        pub handle: u32,
        pub qp_num: u32,
        pub state: c_int,
        pub qp_type: c_int,
        pub mutex: libc::pthread_mutex_t,
        pub cond: libc::pthread_cond_t,
        pub events_completed: u32,
    }

    #[repr(C)]
    pub struct IbvCq {
        pub context: *mut IbvContext,
        pub channel: *mut IbvCompChannel,
        pub cq_context: *mut c_void,
        pub handle: u32,
        pub cqe: c_int,
        pub mutex: libc::pthread_mutex_t,
        pub cond: libc::pthread_cond_t,
        pub comp_events_completed: u32,
        pub async_events_completed: u32,
    }

    #[repr(C)]
    pub struct IbvCompChannel {
        pub context: *mut IbvContext,
        pub fd: c_int,
        pub refcnt: c_int,
    }

    #[repr(C)]
    pub struct IbvDevice {
        pub _dummy1: *const c_void,
        pub _dummy2: *const c_void,
        pub node_type: c_int,
        pub transport_type: c_int,
        pub name: [c_char; 64],
        pub dev_name: [c_char; 64],
        pub dev_path: [c_char; 256],
        pub ibdev_path: [c_char; 256],
    }

    #[repr(C)]
    pub struct IbvContextOps {
        pub _pad0: [*const c_void; 11],
        pub poll_cq: Option<unsafe extern "C" fn(*mut IbvCq, c_int, *mut IbvWc) -> c_int>,
        pub req_notify_cq: Option<unsafe extern "C" fn(*mut IbvCq, c_int) -> c_int>,
        pub _pad1: [*const c_void; 12],
        pub post_send:
            Option<unsafe extern "C" fn(*mut IbvQp, *mut IbvSendWr, *mut *mut IbvSendWr) -> c_int>,
        pub post_recv:
            Option<unsafe extern "C" fn(*mut IbvQp, *mut IbvRecvWr, *mut *mut IbvRecvWr) -> c_int>,
        pub _pad2: [*const c_void; 5],
    }

    #[repr(C)]
    pub struct IbvContext {
        pub device: *mut IbvDevice,
        pub ops: IbvContextOps,
        pub cmd_fd: c_int,
        pub async_fd: c_int,
        pub num_comp_vectors: c_int,
        pub mutex: libc::pthread_mutex_t,
        pub abi_compat: *mut c_void,
    }

    #[repr(C)]
    pub struct VerbsContext {
        pub query_port:
            Option<unsafe extern "C" fn(*mut IbvContext, u8, *mut IbvPortAttr, usize) -> c_int>,
        pub _pad_ops: [*const c_void; 38],
        pub sz: usize,
        pub context: IbvContext,
    }
}
mod discovery;
#[allow(unused_imports)]
use discovery::*;
mod endpoint;
#[allow(unused_imports)]
use endpoint::*;
mod transport;
#[allow(unused_imports)]
use transport::*;
#[cfg(test)]
mod tests;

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
            match unsafe { libloading::Library::new(path) } {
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
