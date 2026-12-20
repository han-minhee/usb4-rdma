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

pub const TX_SLOTS: usize = 64;
pub const RX_SLOTS: usize = 128;
pub const SLOT_BYTES: usize = 65_664; // 64-byte aligned, >= MAX_FRAME (65640)
const CQ_DEPTH: c_int = 256;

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

use verbs_ffi::*;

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

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RdmaDeviceInfo {
    pub name: String,
    pub guid: String,
    pub transport_type: i32,
    pub link_layer: u8,
    pub is_thunderbolt: bool,
    pub port_active: bool,
    pub active_mtu: i32,
    pub speed_mbps: u32,
    pub gid_index: u8,
    pub gid: [u8; 16],
}

#[derive(Debug, Clone, Serialize)]
pub struct RdmaDiscoveryReport {
    pub library_loaded: bool,
    pub devices: Vec<RdmaDeviceInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

fn is_thunderbolt_device(name: &str, transport_type: i32, link_layer: u8) -> bool {
    transport_type == IBV_TRANSPORT_THUNDERBOLT
        || link_layer == IBV_LINK_LAYER_THUNDERBOLT
        || name.starts_with("rdma_en")
        || name.starts_with("tb")
}

fn format_guid(guid: u64) -> String {
    let b = guid.to_be_bytes();
    format!(
        "{:02x}{:02x}:{:02x}{:02x}:{:02x}{:02x}:{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]
    )
}

fn query_best_gid(api: &VerbsApi, ctx: *mut IbvContext, port: u8, is_tb: bool) -> (u8, [u8; 16]) {
    let candidates: &[u8] = if is_tb { &[1, 0] } else { &[0, 1] };
    for &idx in candidates {
        let mut gid = IbvGid::default();
        // SAFETY: `ctx` is a valid opened device context and `gid` is writable.
        let rc = unsafe { (api.query_gid)(ctx, port, c_int::from(idx), &mut gid) };
        // SAFETY: `gid.raw` is a 16-byte representation of the queried GID.
        let raw = unsafe { gid.raw };
        if rc == 0 && raw.iter().any(|&b| b != 0) {
            return (idx, raw);
        }
    }
    (if is_tb { 1 } else { 0 }, [0; 16])
}

/// Discover available RDMA Verbs devices (macOS Thunderbolt RDMA or Linux InfiniBand/RoCE).
pub fn discover_rdma_devices() -> RdmaDiscoveryReport {
    let api = match VerbsApi::load() {
        Ok(a) => a,
        Err(err) => {
            return RdmaDiscoveryReport {
                library_loaded: false,
                devices: Vec::new(),
                note: Some(err.to_string()),
            };
        }
    };
    let mut count: c_int = 0;
    // SAFETY: `count` is valid stack storage.
    let list = unsafe { (api.get_device_list)(&mut count) };
    if list.is_null() {
        return RdmaDiscoveryReport {
            library_loaded: true,
            devices: Vec::new(),
            note: Some("ibv_get_device_list returned null".into()),
        };
    }
    struct ListGuard(Arc<VerbsApi>, *mut *mut IbvDevice);
    impl Drop for ListGuard {
        fn drop(&mut self) {
            // SAFETY: `self.1` was returned by `ibv_get_device_list`.
            unsafe { (self.0.free_device_list)(self.1) };
        }
    }
    let _guard = ListGuard(Arc::clone(&api), list);

    let mut devices = Vec::new();
    for i in 0..count.max(0) as usize {
        // SAFETY: `list` has `count` valid entries followed by NULL.
        let dev = unsafe { *list.add(i) };
        if dev.is_null() {
            break;
        }
        // SAFETY: `dev` is a valid device pointer from `ibv_get_device_list`.
        let name_ptr = unsafe { (api.get_device_name)(dev) };
        let name = if name_ptr.is_null() {
            format!("rdma{i}")
        } else {
            // SAFETY: `get_device_name` returns a NUL-terminated static/device string.
            unsafe { CStr::from_ptr(name_ptr) }
                .to_string_lossy()
                .into_owned()
        };
        // SAFETY: `dev` is valid.
        let guid = unsafe { (api.get_device_guid)(dev) };
        // SAFETY: `dev` is valid `IbvDevice`.
        let transport_type = unsafe { (*dev).transport_type };
        // SAFETY: `dev` is valid.
        let ctx = unsafe { (api.open_device)(dev) };
        if ctx.is_null() {
            continue;
        }
        // SAFETY: `ctx` is an opened live `IbvContext`.
        let port_attr = unsafe { api.query_port(ctx, 1) }.unwrap_or_default();
        let is_tb = is_thunderbolt_device(&name, transport_type, port_attr.link_layer);
        let (gid_index, gid) = query_best_gid(&api, ctx, 1, is_tb);
        let speed_mbps = if is_tb { 80_000 } else { 40_000 };
        devices.push(RdmaDeviceInfo {
            name,
            guid: format_guid(guid),
            transport_type,
            link_layer: port_attr.link_layer,
            is_thunderbolt: is_tb,
            port_active: port_attr.state == IBV_PORT_ACTIVE,
            active_mtu: port_attr.active_mtu,
            speed_mbps,
            gid_index,
            gid,
        });
        // SAFETY: `ctx` was opened above and is no longer used.
        unsafe {
            let _ = (api.close_device)(ctx);
        }
    }
    RdmaDiscoveryReport {
        library_loaded: true,
        devices,
        note: None,
    }
}

/// Wire metadata exchanged over out-of-band TCP bootstrap to connect two RC QPs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdmaQpMetadata {
    pub qpn: u32,
    pub psn: u32,
    pub lid: u16,
    pub mtu: u8,
    pub gid_index: u8,
    pub gid: [u8; 16],
    pub guid: u64,
    pub is_thunderbolt: bool,
    pub speed_mbps: u32,
}

struct VerbsHandles {
    api: Arc<VerbsApi>,
    ctx: *mut IbvContext,
    pd: *mut IbvPd,
    channel: *mut IbvCompChannel,
    send_cq: *mut IbvCq,
    recv_cq: *mut IbvCq,
    tx_mr: *mut IbvMr,
    rx_mr: *mut IbvMr,
    qp: *mut IbvQp,
    _tx_region: AlignedRegion,
    _rx_region: AlignedRegion,
}

// SAFETY: `VerbsHandles` owns all `ibv_*` handles exclusively and is only moved
// to the single `Service` or `ThreadedLink` thread that polls the link.
unsafe impl Send for VerbsHandles {}

impl Drop for VerbsHandles {
    fn drop(&mut self) {
        // SAFETY: teardown strictly follows reverse creation order: QP -> CQs -> MRs -> channel -> PD -> ctx.
        unsafe {
            if !self.qp.is_null() {
                let _ = (self.api.destroy_qp)(self.qp);
            }
            if !self.send_cq.is_null() {
                let _ = (self.api.destroy_cq)(self.send_cq);
            }
            if !self.recv_cq.is_null() && self.recv_cq != self.send_cq {
                let _ = (self.api.destroy_cq)(self.recv_cq);
            }
            if !self.tx_mr.is_null() {
                let _ = (self.api.dereg_mr)(self.tx_mr);
            }
            if !self.rx_mr.is_null() {
                let _ = (self.api.dereg_mr)(self.rx_mr);
            }
            if !self.channel.is_null()
                && let Some(destroy_ch) = self.api.destroy_comp_channel
            {
                let _ = destroy_ch(self.channel);
            }
            if !self.pd.is_null() {
                let _ = (self.api.dealloc_pd)(self.pd);
            }
            if !self.ctx.is_null() {
                let _ = (self.api.close_device)(self.ctx);
            }
        }
    }
}

/// Prepared local RC Queue Pair ready to exchange metadata and transition to `RTR`/`RTS`.
pub struct RdmaPendingEndpoint {
    handles: VerbsHandles,
    local: RdmaQpMetadata,
    tx_base: u64,
    tx_lkey: u32,
    rx_base: u64,
    rx_lkey: u32,
    rx_sges: Box<[IbvSge; RX_SLOTS]>,
    rx_wrs: Box<[IbvRecvWr; RX_SLOTS]>,
    comp_fd: Option<RawFd>,
}

impl RdmaPendingEndpoint {
    /// Open an active RDMA Verbs device, register the 2 fixed ring MRs, transition QP to `INIT`,
    /// and pre-post all `RX_SLOTS` receive work requests.
    pub fn prepare(device_name: Option<&str>, prefer_thunderbolt: bool) -> Result<Self> {
        let api = VerbsApi::load()?;
        let mut count: c_int = 0;
        // SAFETY: `count` is valid stack storage.
        let list = unsafe { (api.get_device_list)(&mut count) };
        if list.is_null() || count <= 0 {
            if !list.is_null() {
                // SAFETY: `list` was returned by `ibv_get_device_list`.
                unsafe { (api.free_device_list)(list) };
            }
            return Err(Error::Config("no RDMA verbs devices available".into()));
        }
        struct ListGuard(Arc<VerbsApi>, *mut *mut IbvDevice);
        impl Drop for ListGuard {
            fn drop(&mut self) {
                // SAFETY: `self.1` was returned by `ibv_get_device_list`.
                unsafe { (self.0.free_device_list)(self.1) };
            }
        }
        let _guard = ListGuard(Arc::clone(&api), list);

        let mut chosen: Option<(*mut IbvDevice, *mut IbvContext, IbvPortAttr, u64, bool)> = None;
        for i in 0..count as usize {
            // SAFETY: `i < count` within `ibv_get_device_list` array.
            let dev = unsafe { *list.add(i) };
            if dev.is_null() {
                continue;
            }
            // SAFETY: `dev` is valid.
            let name_ptr = unsafe { (api.get_device_name)(dev) };
            let name = if name_ptr.is_null() {
                String::new()
            } else {
                // SAFETY: `get_device_name` returns a NUL-terminated string.
                unsafe { CStr::from_ptr(name_ptr) }
                    .to_string_lossy()
                    .into_owned()
            };
            if let Some(wanted) = device_name
                && name != wanted
            {
                continue;
            }
            // SAFETY: `dev` is valid.
            let ctx = unsafe { (api.open_device)(dev) };
            if ctx.is_null() {
                continue;
            }
            // SAFETY: `ctx` is an opened live `IbvContext`.
            let Ok(port_attr) = (unsafe { api.query_port(ctx, 1) }) else {
                // SAFETY: `ctx` was opened above.
                unsafe {
                    let _ = (api.close_device)(ctx);
                }
                continue;
            };
            if port_attr.state != IBV_PORT_ACTIVE {
                // SAFETY: `ctx` was opened above.
                unsafe {
                    let _ = (api.close_device)(ctx);
                }
                continue;
            }
            // SAFETY: `dev` is valid.
            let transport_type = unsafe { (*dev).transport_type };
            let is_tb = is_thunderbolt_device(&name, transport_type, port_attr.link_layer);
            // SAFETY: `dev` is valid.
            let guid = unsafe { (api.get_device_guid)(dev) };
            let replace = chosen
                .as_ref()
                .is_none_or(|(_, _, _, _, prev_tb)| prefer_thunderbolt && is_tb && !*prev_tb);
            if replace {
                if let Some((_, prev_ctx, _, _, _)) = chosen.take() {
                    // SAFETY: closing unselected context.
                    unsafe {
                        let _ = (api.close_device)(prev_ctx);
                    }
                }
                chosen = Some((dev, ctx, port_attr, guid, is_tb));
                if device_name.is_some() || (prefer_thunderbolt && is_tb) {
                    break;
                }
            } else {
                // SAFETY: closing unselected context.
                unsafe {
                    let _ = (api.close_device)(ctx);
                }
            }
        }

        let (_dev, ctx, port_attr, guid, is_tb) = chosen.ok_or_else(|| {
            Error::Config(
                "no active RDMA verbs port found (check `rdma_ctl status` / cable)".into(),
            )
        })?;
        let (gid_index, gid) = query_best_gid(&api, ctx, 1, is_tb);

        let mut tx_region = AlignedRegion::new(TX_SLOTS * SLOT_BYTES)?;
        let mut rx_region = AlignedRegion::new(RX_SLOTS * SLOT_BYTES)?;

        // SAFETY: `ctx` is an opened live context.
        let pd = unsafe { (api.alloc_pd)(ctx) };
        if pd.is_null() {
            // SAFETY: `ctx` is live.
            unsafe {
                let _ = (api.close_device)(ctx);
            }
            return Err(Error::Exhausted);
        }

        let channel = api
            .create_comp_channel
            // SAFETY: `ctx` is live.
            .map(|f| unsafe { f(ctx) })
            .unwrap_or(std::ptr::null_mut());
        let comp_fd = if !channel.is_null() {
            // SAFETY: `channel` was returned non-null by `ibv_create_comp_channel`.
            let fd = unsafe { (*channel).fd };
            // SAFETY: setting O_NONBLOCK/FD_CLOEXEC on live comp channel fd.
            let ok = unsafe {
                let flags = libc::fcntl(fd, libc::F_GETFL);
                flags >= 0
                    && libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) == 0
                    && libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) == 0
            };
            ok.then_some(fd)
        } else {
            None
        };

        // SAFETY: `ctx` is live and `CQ_DEPTH` is positive.
        let send_cq = unsafe {
            (api.create_cq)(ctx, CQ_DEPTH, std::ptr::null_mut(), std::ptr::null_mut(), 0)
        };
        // SAFETY: `ctx` is live; `channel` may be null if comp channel is unavailable.
        let recv_cq = unsafe { (api.create_cq)(ctx, CQ_DEPTH, std::ptr::null_mut(), channel, 0) };
        let tx_base_ptr = tx_region.as_mut_slice().as_mut_ptr();
        let rx_base_ptr = rx_region.as_mut_slice().as_mut_ptr();

        let tx_mr = if send_cq.is_null() || recv_cq.is_null() {
            std::ptr::null_mut()
        } else {
            // SAFETY: `pd` and region buffers are valid until `VerbsHandles::drop` deregisters MRs first.
            unsafe {
                (api.reg_mr)(
                    pd,
                    tx_base_ptr.cast(),
                    TX_SLOTS * SLOT_BYTES,
                    IBV_ACCESS_LOCAL_WRITE,
                )
            }
        };
        let rx_mr = if tx_mr.is_null() {
            std::ptr::null_mut()
        } else {
            // SAFETY: `pd` and `rx_region` stay live until after `dereg_mr`.
            unsafe {
                (api.reg_mr)(
                    pd,
                    rx_base_ptr.cast(),
                    RX_SLOTS * SLOT_BYTES,
                    IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE,
                )
            }
        };

        let mut init_attr = IbvQpInitAttr {
            qp_context: std::ptr::null_mut(),
            send_cq,
            recv_cq,
            srq: std::ptr::null_mut(),
            cap: IbvQpCap {
                max_send_wr: TX_SLOTS as u32,
                max_recv_wr: RX_SLOTS as u32,
                max_send_sge: 1,
                max_recv_sge: 1,
                max_inline_data: 0,
            },
            qp_type: IBV_QPT_RC,
            sq_sig_all: 0,
        };
        let qp = if rx_mr.is_null() {
            std::ptr::null_mut()
        } else {
            // SAFETY: `pd` and CQs are valid when `rx_mr` is non-null.
            unsafe { (api.create_qp)(pd, &mut init_attr) }
        };

        let mut handles = VerbsHandles {
            api,
            ctx,
            pd,
            channel,
            send_cq,
            recv_cq,
            tx_mr,
            rx_mr,
            qp,
            _tx_region: tx_region,
            _rx_region: rx_region,
        };
        if handles.qp.is_null() {
            return Err(Error::Config(
                "failed to allocate RDMA verbs CQ/MR/QP".into(),
            ));
        }

        // Transition RESET -> INIT.
        let mut qp_attr = IbvQpAttr {
            qp_state: IBV_QPS_INIT,
            pkey_index: 0,
            port_num: 1,
            qp_access_flags: (IBV_ACCESS_LOCAL_WRITE
                | IBV_ACCESS_REMOTE_WRITE
                | IBV_ACCESS_REMOTE_READ) as c_uint,
            ..Default::default()
        };
        // SAFETY: `handles.qp` and `qp_attr` are valid.
        let rc = unsafe {
            (handles.api.modify_qp)(
                handles.qp,
                &mut qp_attr,
                IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS,
            )
        };
        if rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }

        // SAFETY: `tx_mr` and `rx_mr` were validated non-null above.
        let (tx_lkey, rx_lkey) = unsafe { ((*handles.tx_mr).lkey, (*handles.rx_mr).lkey) };
        let tx_base = handles._tx_region.as_mut_slice().as_mut_ptr() as u64;
        let rx_base = handles._rx_region.as_mut_slice().as_mut_ptr() as u64;

        let mut rx_sges = Box::new([IbvSge::default(); RX_SLOTS]);
        let mut rx_wrs: Box<[IbvRecvWr; RX_SLOTS]> = Box::new(std::array::from_fn(|i| IbvRecvWr {
            wr_id: i as u64,
            next: std::ptr::null_mut(),
            sg_list: std::ptr::null_mut(),
            num_sge: 1,
        }));
        for i in 0..RX_SLOTS {
            rx_sges[i] = IbvSge {
                addr: rx_base + (i * SLOT_BYTES) as u64,
                length: SLOT_BYTES as u32,
                lkey: rx_lkey,
            };
            rx_wrs[i].sg_list = &mut rx_sges[i];
            rx_wrs[i].next = if i + 1 < RX_SLOTS {
                &mut rx_wrs[i + 1]
            } else {
                std::ptr::null_mut()
            };
        }
        let mut bad: *mut IbvRecvWr = std::ptr::null_mut();
        // SAFETY: `handles.qp` is in `INIT`, `rx_wrs` and `rx_sges` remain pinned inside `Box`.
        let post_rc = unsafe {
            let f = (*(*handles.qp).context)
                .ops
                .post_recv
                .ok_or(Error::Protocol("missing post_recv op"))?;
            f(handles.qp, &mut rx_wrs[0], &mut bad)
        };
        if post_rc != 0 {
            return Err(std::io::Error::from_raw_os_error(post_rc).into());
        }
        for wr in rx_wrs.iter_mut() {
            wr.next = std::ptr::null_mut();
        }

        if comp_fd.is_some() {
            // SAFETY: `handles.recv_cq` is valid; request initial completion notification.
            unsafe {
                if let Some(notify) = (*(*handles.recv_cq).context).ops.req_notify_cq {
                    let _ = notify(handles.recv_cq, 0);
                }
            }
        }

        // SAFETY: `handles.qp` is valid.
        let qpn = unsafe { (*handles.qp).qp_num };
        let psn = (qpn ^ (std::process::id().wrapping_mul(2_654_435_761))) & 0x00FF_FFFF;
        let mtu = (port_attr.active_mtu.clamp(IBV_MTU_256, IBV_MTU_4096)) as u8;
        let speed_mbps = if is_tb { 80_000 } else { 40_000 };

        Ok(Self {
            handles,
            local: RdmaQpMetadata {
                qpn,
                psn,
                lid: port_attr.lid,
                mtu,
                gid_index,
                gid,
                guid,
                is_thunderbolt: is_tb,
                speed_mbps,
            },
            tx_base,
            tx_lkey,
            rx_base,
            rx_lkey,
            rx_sges,
            rx_wrs,
            comp_fd,
        })
    }

    pub fn local_metadata(&self) -> RdmaQpMetadata {
        self.local
    }

    /// Transition the prepared QP through `RTR` -> `RTS` using the peer's metadata.
    pub fn connect(
        self,
        remote: &RdmaQpMetadata,
        mut caps: LinkCapabilities,
        rx_cap: usize,
    ) -> Result<RdmaVerbsLink> {
        let path_mtu = c_int::from(self.local.mtu.min(remote.mtu).max(IBV_MTU_256 as u8));
        let mut rtr_attr = IbvQpAttr {
            qp_state: IBV_QPS_RTR,
            path_mtu,
            dest_qp_num: remote.qpn,
            rq_psn: remote.psn,
            max_dest_rd_atomic: 1,
            min_rnr_timer: 12,
            ah_attr: IbvAhAttr {
                grh: IbvGlobalRoute {
                    dgid: IbvGid { raw: remote.gid },
                    flow_label: 0,
                    sgid_index: self.local.gid_index,
                    hop_limit: 1,
                    traffic_class: 0,
                },
                dlid: remote.lid,
                sl: 0,
                src_path_bits: 0,
                static_rate: 0,
                is_global: 1,
                port_num: 1,
            },
            ..Default::default()
        };
        // SAFETY: `self.handles.qp` is in `INIT` state and `rtr_attr` matches TN3205 RTR fields.
        let rtr_rc = unsafe {
            (self.handles.api.modify_qp)(
                self.handles.qp,
                &mut rtr_attr,
                IBV_QP_STATE
                    | IBV_QP_AV
                    | IBV_QP_PATH_MTU
                    | IBV_QP_DEST_QPN
                    | IBV_QP_RQ_PSN
                    | IBV_QP_MAX_DEST_RD_ATOMIC
                    | IBV_QP_MIN_RNR_TIMER,
            )
        };
        if rtr_rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rtr_rc).into());
        }

        let mut rts_attr = IbvQpAttr {
            qp_state: IBV_QPS_RTS,
            timeout: 14,
            retry_cnt: 7,
            rnr_retry: 7,
            sq_psn: self.local.psn,
            max_rd_atomic: 1,
            ..Default::default()
        };
        // SAFETY: `self.handles.qp` is in `RTR` state.
        let rts_rc = unsafe {
            (self.handles.api.modify_qp)(
                self.handles.qp,
                &mut rts_attr,
                IBV_QP_STATE
                    | IBV_QP_TIMEOUT
                    | IBV_QP_RETRY_CNT
                    | IBV_QP_RNR_RETRY
                    | IBV_QP_SQ_PSN
                    | IBV_QP_MAX_QP_RD_ATOMIC,
            )
        };
        if rts_rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rts_rc).into());
        }

        caps.transport_kind = TransportKind::ThunderboltRdma;
        caps.speed_mbps = self.local.speed_mbps.min(remote.speed_mbps).max(40_000);
        caps.kernel_copies = false;
        caps.fixed_buffers = true;
        caps.sqpoll = false;
        caps.zero_copy_dma = true;

        Ok(RdmaVerbsLink {
            handles: self.handles,
            caps,
            pool: PacketPool::new(rx_cap.max(RX_SLOTS)),
            tx_base: self.tx_base,
            tx_lkey: self.tx_lkey,
            rx_base: self.rx_base,
            _rx_lkey: self.rx_lkey,
            _rx_sges: self.rx_sges,
            rx_wrs: self.rx_wrs,
            tx_free_mask: u64::MAX,
            tx_in_flight: [(0, 0); TX_SLOTS],
            next_id: 1,
            pending_rx: [(0, 0); 32],
            pending_rx_head: 0,
            pending_rx_len: 0,
            closed: false,
            comp_fd: self.comp_fd,
            poll_send_first: false,
        })
    }
}

/// Active RDMA Verbs reliable-connected transport implementing [`StreamTransport`].
pub struct RdmaVerbsLink {
    handles: VerbsHandles,
    caps: LinkCapabilities,
    pool: PacketPool,
    tx_base: u64,
    tx_lkey: u32,
    rx_base: u64,
    _rx_lkey: u32,
    _rx_sges: Box<[IbvSge; RX_SLOTS]>,
    rx_wrs: Box<[IbvRecvWr; RX_SLOTS]>,
    tx_free_mask: u64,
    tx_in_flight: [(u64, usize); TX_SLOTS],
    next_id: u64,
    pending_rx: [(usize, usize); 32],
    pending_rx_head: usize,
    pending_rx_len: usize,
    closed: bool,
    comp_fd: Option<RawFd>,
    poll_send_first: bool,
}

// SAFETY: `RdmaVerbsLink` exclusively owns all `ibv_*` handles and the heap-pinned
// `_rx_sges`/`rx_wrs` arrays whose pointers only reference addresses inside `self`.
unsafe impl Send for RdmaVerbsLink {}

impl RdmaVerbsLink {
    fn alloc_tx_slot(&mut self) -> Option<usize> {
        if self.tx_free_mask == 0 {
            return None;
        }
        let slot = self.tx_free_mask.trailing_zeros() as usize;
        self.tx_free_mask &= !(1u64 << slot);
        Some(slot)
    }

    fn post_send_slot(&mut self, slot: usize, wire_len: usize) -> Result<u64> {
        let id = self.next_id;
        let Some(next_id) = id.checked_add(1) else {
            self.tx_free_mask |= 1u64 << slot;
            return Err(Error::Exhausted);
        };
        let post_send = {
            // SAFETY: `self.handles.qp` is valid and in `RTS`.
            unsafe { (*(*self.handles.qp).context).ops.post_send }
        };
        let Some(f) = post_send else {
            self.tx_free_mask |= 1u64 << slot;
            return Err(Error::Protocol("missing post_send op"));
        };
        self.next_id = next_id;
        self.tx_in_flight[slot] = (id, wire_len);

        let mut sge = IbvSge {
            addr: self.tx_base + (slot * SLOT_BYTES) as u64,
            length: wire_len as u32,
            lkey: self.tx_lkey,
        };
        let mut wr = IbvSendWr {
            wr_id: slot as u64,
            next: std::ptr::null_mut(),
            sg_list: &mut sge,
            num_sge: 1,
            opcode: IBV_WR_SEND,
            send_flags: IBV_SEND_SIGNALED,
            imm_data: 0,
            wr: IbvSendWrUnion {
                rdma: IbvSendWrRdma {
                    remote_addr: 0,
                    rkey: 0,
                },
            },
            qp_type_xrc_remote_srqn: 0,
            ext: IbvSendWrExt {
                tso: IbvTso {
                    hdr: std::ptr::null_mut(),
                    hdr_sz: 0,
                    mss: 0,
                },
            },
        };
        let mut bad: *mut IbvSendWr = std::ptr::null_mut();
        // SAFETY: `self.handles.qp` is in `RTS`, and `wr`/`sge` stay alive for the synchronous `post_send` call;
        // the underlying slot memory stays pinned until `send_cq` completes `wr_id == slot`.
        let rc = unsafe { f(self.handles.qp, &mut wr, &mut bad) };
        if rc != 0 {
            self.tx_free_mask |= 1u64 << slot;
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }
        Ok(id)
    }

    fn poll_cq_batch(cq: *mut IbvCq, out: &mut [IbvWc]) -> Result<usize> {
        // SAFETY: `cq` is a valid CQ pointer and `out` is writable storage for `out.len()` completions.
        let n = unsafe {
            let f = (*(*cq).context)
                .ops
                .poll_cq
                .ok_or(Error::Protocol("missing poll_cq op"))?;
            f(cq, out.len() as c_int, out.as_mut_ptr())
        };
        if n < 0 {
            return Err(std::io::Error::from_raw_os_error(-n).into());
        }
        Ok(n as usize)
    }

    fn poll_cq_one(cq: *mut IbvCq) -> Result<Option<IbvWc>> {
        let mut wc = IbvWc::default();
        let n = Self::poll_cq_batch(cq, std::slice::from_mut(&mut wc))?;
        Ok((n > 0).then_some(wc))
    }

    fn repost_recv_batch(&mut self, slots: &[usize]) -> Result<()> {
        if slots.is_empty() {
            return Ok(());
        }
        for i in 0..slots.len() {
            let slot = slots[i];
            self.rx_wrs[slot].sg_list = &mut self._rx_sges[slot];
            self.rx_wrs[slot].next = if i + 1 < slots.len() {
                &mut self.rx_wrs[slots[i + 1]]
            } else {
                std::ptr::null_mut()
            };
        }
        let mut bad: *mut IbvRecvWr = std::ptr::null_mut();
        // SAFETY: `self.handles.qp` is in `RTS` and `rx_wrs`/`_rx_sges` live inside `Box`.
        let rc = unsafe {
            let f = (*(*self.handles.qp).context)
                .ops
                .post_recv
                .ok_or(Error::Protocol("missing post_recv op"))?;
            f(self.handles.qp, &mut self.rx_wrs[slots[0]], &mut bad)
        };
        for &slot in slots {
            self.rx_wrs[slot].next = std::ptr::null_mut();
        }
        if rc != 0 {
            return Err(std::io::Error::from_raw_os_error(rc).into());
        }
        Ok(())
    }

    fn repost_recv(&mut self, slot: usize) -> Result<()> {
        self.repost_recv_batch(&[slot])
    }

    fn push_pending_rx(&mut self, slot: usize, byte_len: usize) {
        let cap = self.pending_rx.len();
        debug_assert!(self.pending_rx_len < cap);
        let idx = (self.pending_rx_head + self.pending_rx_len) % cap;
        self.pending_rx[idx] = (slot, byte_len);
        self.pending_rx_len += 1;
    }

    fn peek_pending_rx(&self) -> Option<(usize, usize)> {
        (self.pending_rx_len > 0).then_some(self.pending_rx[self.pending_rx_head])
    }

    fn pop_pending_rx(&mut self) {
        if self.pending_rx_len > 0 {
            self.pending_rx_head = (self.pending_rx_head + 1) % self.pending_rx.len();
            self.pending_rx_len -= 1;
        }
    }

    fn deliver_rx(
        &mut self,
        slot: usize,
        byte_len: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        let ptr = (self.rx_base as *const u8).wrapping_add(slot * SLOT_BYTES);
        // SAFETY: HCA has completed writing `byte_len` bytes into `rx_region[slot]` before issuing this WC.
        let frame = unsafe { std::slice::from_raw_parts(ptr, byte_len) };
        let (header, payload) = match Packet::decode_raw(frame) {
            Ok(decoded) => decoded,
            Err(e) => {
                self.closed = true;
                return Err(e);
            }
        };
        if on_rx(header, payload)? {
            return Ok(FastPoll::Delivered);
        }
        let packet = self.pool.packet(header, payload)?;
        Ok(FastPoll::Event(Event::Received(packet)))
    }
}

impl StreamTransport for RdmaVerbsLink {
    fn capabilities(&self) -> LinkCapabilities {
        self.caps
    }

    fn raw_fd(&self) -> Option<RawFd> {
        self.comp_fd
    }

    fn drain_wake_fd(&self) {
        if self.comp_fd.is_none() || self.handles.channel.is_null() {
            return;
        }
        let (Some(get_ev), Some(ack_ev)) = (
            self.handles.api.get_cq_event,
            self.handles.api.ack_cq_events,
        ) else {
            return;
        };
        let mut cq: *mut IbvCq = std::ptr::null_mut();
        let mut cq_ctx: *mut c_void = std::ptr::null_mut();
        let mut acked = 0u32;
        // SAFETY: `channel` is non-blocking and valid; loop drains pending notification tokens.
        while unsafe { get_ev(self.handles.channel, &mut cq, &mut cq_ctx) } == 0 {
            acked = acked.saturating_add(1);
        }
        if acked > 0 {
            // SAFETY: acknowledging the exact count of dequeued events on `recv_cq`.
            unsafe {
                ack_ev(self.handles.recv_cq, acked);
                if let Some(notify) = (*(*self.handles.recv_cq).context).ops.req_notify_cq {
                    let _ = notify(self.handles.recv_cq, 0);
                }
            }
        }
    }

    fn can_submit_direct(&self) -> bool {
        !self.closed && self.tx_free_mask != 0
    }

    fn can_submit_data(&self) -> bool {
        !self.closed && self.tx_free_mask.count_ones() > 8
    }

    fn try_submit(&mut self, packet: &Packet) -> Result<Option<u64>> {
        if self.closed {
            return Err(Error::Disconnected);
        }
        if packet.header.kind.is_data_plane() && !self.can_submit_data() {
            return Ok(None);
        }
        let Some(slot) = self.alloc_tx_slot() else {
            return Ok(None);
        };
        let ptr = (self.tx_base as *mut u8).wrapping_add(slot * SLOT_BYTES);
        // SAFETY: `slot` is exclusively owned by this TX submission until send completion frees it.
        let dst = unsafe { std::slice::from_raw_parts_mut(ptr, SLOT_BYTES) };
        let wire_len = match packet.encode(dst) {
            Ok(n) => n,
            Err(e) => {
                self.tx_free_mask |= 1u64 << slot;
                return Err(e);
            }
        };
        self.post_send_slot(slot, wire_len).map(Some)
    }

    fn try_submit_with(
        &mut self,
        header: &FrameHeader,
        fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<Option<u64>> {
        if self.closed {
            return Err(Error::Disconnected);
        }
        if header.kind.is_data_plane() && !self.can_submit_data() {
            return Ok(None);
        }
        let Some(slot) = self.alloc_tx_slot() else {
            return Ok(None);
        };
        let ptr = (self.tx_base as *mut u8).wrapping_add(slot * SLOT_BYTES);
        // SAFETY: `slot` is exclusively owned by this TX submission until send completion frees it.
        let dst = unsafe { std::slice::from_raw_parts_mut(ptr, SLOT_BYTES) };
        let wire_len = match Packet::encode_with(header, dst, fill) {
            Ok(n) => n,
            Err(e) => {
                self.tx_free_mask |= 1u64 << slot;
                return Err(e);
            }
        };
        self.post_send_slot(slot, wire_len).map(Some)
    }

    fn poll(&mut self) -> Result<Option<Event>> {
        match self.poll_fast(&mut |_, _| Ok(false))? {
            FastPoll::Event(e) => Ok(Some(e)),
            FastPoll::Delivered | FastPoll::None => Ok(None),
        }
    }

    fn has_pending_tx(&self) -> bool {
        self.tx_free_mask != u64::MAX
    }

    fn poll_fast(
        &mut self,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        if self.closed {
            return Ok(FastPoll::None);
        }
        if let Some((slot, byte_len)) = self.peek_pending_rx() {
            let res = self.deliver_rx(slot, byte_len, on_rx)?;
            self.pop_pending_rx();
            self.repost_recv(slot)?;
            return Ok(res);
        }
        let check_send_first = self.tx_free_mask == 0 || self.poll_send_first;
        self.poll_send_first = !self.poll_send_first;

        if check_send_first && let Some(wc) = Self::poll_cq_one(self.handles.send_cq)? {
            if wc.status != IBV_WC_SUCCESS {
                self.closed = true;
                return Err(Error::Disconnected);
            }
            let slot = wc.wr_id as usize;
            if slot >= TX_SLOTS {
                self.closed = true;
                return Err(Error::Protocol("RDMA send completion slot out of bounds"));
            }
            let (id, wire_len) = self.tx_in_flight[slot];
            self.tx_free_mask |= 1u64 << slot;
            return Ok(FastPoll::Event(Event::Sent(id, wire_len)));
        }

        if let Some(wc) = Self::poll_cq_one(self.handles.recv_cq)? {
            if wc.status != IBV_WC_SUCCESS {
                self.closed = true;
                return Err(Error::Disconnected);
            }
            let slot = wc.wr_id as usize;
            let byte_len = wc.byte_len as usize;
            if slot >= RX_SLOTS || byte_len > MAX_FRAME {
                self.closed = true;
                return Err(Error::Protocol("RDMA receive completion out of bounds"));
            }
            self.push_pending_rx(slot, byte_len);
            let res = self.deliver_rx(slot, byte_len, on_rx)?;
            self.pop_pending_rx();
            self.repost_recv(slot)?;
            return Ok(res);
        }

        if !check_send_first && let Some(wc) = Self::poll_cq_one(self.handles.send_cq)? {
            if wc.status != IBV_WC_SUCCESS {
                self.closed = true;
                return Err(Error::Disconnected);
            }
            let slot = wc.wr_id as usize;
            if slot >= TX_SLOTS {
                self.closed = true;
                return Err(Error::Protocol("RDMA send completion slot out of bounds"));
            }
            let (id, wire_len) = self.tx_in_flight[slot];
            self.tx_free_mask |= 1u64 << slot;
            return Ok(FastPoll::Event(Event::Sent(id, wire_len)));
        }
        Ok(FastPoll::None)
    }

    fn poll_fast_batch(
        &mut self,
        max: usize,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
        on_event: &mut dyn FnMut(Event) -> Result<()>,
    ) -> Result<usize> {
        if self.closed || max == 0 {
            return Ok(0);
        }
        let mut count = 0usize;
        let mut repost_slots = [0usize; 32];
        let mut repost_len = 0usize;

        while count < max
            && let Some((slot, byte_len)) = self.peek_pending_rx()
        {
            match self.deliver_rx(slot, byte_len, on_rx) {
                Ok(res) => {
                    self.pop_pending_rx();
                    repost_slots[repost_len] = slot;
                    repost_len += 1;
                    count += 1;
                    if let FastPoll::Event(ev) = res
                        && let Err(e) = on_event(ev)
                    {
                        let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                        return Err(e);
                    }
                }
                Err(e) => {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    return Err(e);
                }
            }
        }
        let mut wcs = [IbvWc::default(); 32];
        let send_limit = (max - count).min(wcs.len());
        if send_limit > 0 {
            let n_send = match Self::poll_cq_batch(self.handles.send_cq, &mut wcs[..send_limit]) {
                Ok(n) => n,
                Err(e) => {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    return Err(e);
                }
            };
            for wc in &wcs[..n_send] {
                if wc.status != IBV_WC_SUCCESS {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    self.closed = true;
                    return Err(Error::Disconnected);
                }
                let slot = wc.wr_id as usize;
                if slot >= TX_SLOTS {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    self.closed = true;
                    return Err(Error::Protocol("RDMA send completion slot out of bounds"));
                }
                let (id, wire_len) = self.tx_in_flight[slot];
                self.tx_free_mask |= 1u64 << slot;
                if let Err(e) = on_event(Event::Sent(id, wire_len)) {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    return Err(e);
                }
                count += 1;
            }
        }
        let rx_limit = (max - count)
            .min(self.pending_rx.len() - self.pending_rx_len)
            .min(wcs.len());
        if rx_limit > 0 {
            let n_rx = match Self::poll_cq_batch(self.handles.recv_cq, &mut wcs[..rx_limit]) {
                Ok(n) => n,
                Err(e) => {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    return Err(e);
                }
            };
            for wc in &wcs[..n_rx] {
                if wc.status != IBV_WC_SUCCESS {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    self.closed = true;
                    return Err(Error::Disconnected);
                }
                let slot = wc.wr_id as usize;
                let byte_len = wc.byte_len as usize;
                if slot >= RX_SLOTS || byte_len > MAX_FRAME {
                    let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                    self.closed = true;
                    return Err(Error::Protocol("RDMA receive completion out of bounds"));
                }
                self.push_pending_rx(slot, byte_len);
            }
            while count < max
                && repost_len < repost_slots.len()
                && let Some((slot, byte_len)) = self.peek_pending_rx()
            {
                match self.deliver_rx(slot, byte_len, on_rx) {
                    Ok(res) => {
                        self.pop_pending_rx();
                        repost_slots[repost_len] = slot;
                        repost_len += 1;
                        count += 1;
                        if let FastPoll::Event(ev) = res
                            && let Err(e) = on_event(ev)
                        {
                            let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                            return Err(e);
                        }
                    }
                    Err(e) => {
                        let _ = self.repost_recv_batch(&repost_slots[..repost_len]);
                        return Err(e);
                    }
                }
            }
        }
        self.repost_recv_batch(&repost_slots[..repost_len])?;
        Ok(count)
    }

    fn shutdown(&mut self) -> Result<()> {
        self.closed = true;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_verbs_ffi_matches_sdk_abi() {
        use std::mem::{offset_of, size_of};
        assert_eq!(size_of::<IbvGid>(), 16);
        assert_eq!(size_of::<IbvPortAttr>(), 52);
        assert_eq!(offset_of!(IbvPortAttr, lid), 34);
        assert_eq!(offset_of!(IbvPortAttr, link_layer), 46);
        assert_eq!(offset_of!(IbvPortAttr, port_cap_flags2), 48);
        assert_eq!(size_of::<IbvWc>(), 48);
        assert_eq!(offset_of!(IbvWc, byte_len), 20);
        assert_eq!(offset_of!(IbvWc, wc_flags), 36);
        assert_eq!(size_of::<IbvPd>(), 16);
        assert_eq!(size_of::<IbvMr>(), 48);
        assert_eq!(offset_of!(IbvMr, lkey), 36);
        assert_eq!(offset_of!(IbvMr, rkey), 40);
        assert_eq!(size_of::<IbvGlobalRoute>(), 24);
        assert_eq!(size_of::<IbvAhAttr>(), 32);
        assert_eq!(size_of::<IbvQpCap>(), 20);
        assert_eq!(size_of::<IbvQpInitAttr>(), 64);
        assert_eq!(size_of::<IbvQpAttr>(), 144);
        assert_eq!(offset_of!(IbvQpAttr, dest_qp_num), 28);
        assert_eq!(offset_of!(IbvQpAttr, ah_attr), 56);
        assert_eq!(offset_of!(IbvQpAttr, rate_limit), 136);
        assert_eq!(size_of::<IbvSge>(), 16);
        assert_eq!(size_of::<IbvSendWr>(), 128);
        assert_eq!(offset_of!(IbvSendWr, wr), 40);
        assert_eq!(size_of::<IbvRecvWr>(), 32);
        assert_eq!(size_of::<IbvQp>(), 184);
        assert_eq!(offset_of!(IbvQp, qp_num), 52);
        assert_eq!(size_of::<IbvCq>(), 152);
        assert_eq!(offset_of!(IbvCq, cqe), 28);
        assert_eq!(size_of::<IbvCompChannel>(), 16);
        assert_eq!(size_of::<IbvDevice>(), 664);
        assert_eq!(offset_of!(IbvDevice, transport_type), 20);
        assert_eq!(size_of::<IbvContextOps>(), 256);
        assert_eq!(offset_of!(IbvContextOps, poll_cq), 88);
        assert_eq!(offset_of!(IbvContextOps, req_notify_cq), 96);
        assert_eq!(offset_of!(IbvContextOps, post_send), 200);
        assert_eq!(offset_of!(IbvContextOps, post_recv), 208);
        assert_eq!(size_of::<IbvContext>(), 352);
        assert_eq!(offset_of!(IbvContext, abi_compat), 344);
        assert_eq!(size_of::<VerbsContext>(), 672);
        assert_eq!(offset_of!(VerbsContext, sz), 312);
        assert_eq!(offset_of!(VerbsContext, context), 320);
    }

    #[test]
    fn discover_rdma_devices_never_panics() {
        let report = discover_rdma_devices();
        if cfg!(target_os = "macos") {
            // macOS ships /usr/lib/librdma.dylib even when rdma_ctl is disabled.
            assert!(report.library_loaded);
        } else {
            let _ = report.library_loaded;
        }
    }
}
