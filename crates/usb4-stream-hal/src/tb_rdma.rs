//! Experimental Apple RDMA over Thunderbolt (`librdma.dylib` / `<infiniband/verbs.h>`,
//! Technical Note TN3205) transport backend for macOS 26.2+.
//!
//! Dynamically loads `librdma.dylib` via `dlopen`/`dlsym`, registers 2 page-aligned slab MRs
//! (TX + RX) well within macOS's MR ceiling, exchanges `OobQpInfo` over TCP, and streams
//! `U4RD` v2 frames over `IBV_QPT_UC` (or `IBV_QPT_RC` via `USB4_TB_RDMA_QP_TYPE=rc`)
//! with zero per-packet heap allocation.

use crate::{
    Event, FastPoll, LinkCapabilities, StreamTransport,
    memory::AlignedRegion,
    tb_rdma_proto::{OOB_QP_INFO_BYTES, OobQpInfo, TbRdmaEndpoint},
};
use std::{
    collections::VecDeque,
    ffi::{CStr, CString, c_char, c_int, c_uint, c_void},
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    ptr::NonNull,
    time::{Duration, Instant},
};
use usb4_proto::{
    Error, Result,
    protocol::{FrameHeader, HEADER, MAX_FRAME, Packet, PacketPool},
};

pub const IBV_QPT_RC: c_int = 2;
pub const IBV_QPT_UC: c_int = 3;

const IBV_PORT_ACTIVE: c_int = 4;
const IBV_MTU_1024: c_int = 3;

const IBV_ACCESS_LOCAL_WRITE: c_int = 1;
const IBV_ACCESS_REMOTE_WRITE: c_int = 1 << 1;
const IBV_ACCESS_REMOTE_READ: c_int = 1 << 2;

const IBV_QPS_INIT: c_int = 1;
const IBV_QPS_RTR: c_int = 2;
const IBV_QPS_RTS: c_int = 3;

const IBV_QP_STATE: c_int = 1 << 0;
const IBV_QP_ACCESS_FLAGS: c_int = 1 << 3;
const IBV_QP_PKEY_INDEX: c_int = 1 << 4;
const IBV_QP_PORT: c_int = 1 << 5;
const IBV_QP_AV: c_int = 1 << 7;
const IBV_QP_PATH_MTU: c_int = 1 << 8;
const IBV_QP_TIMEOUT: c_int = 1 << 9;
const IBV_QP_RETRY_CNT: c_int = 1 << 10;
const IBV_QP_RNR_RETRY: c_int = 1 << 11;
const IBV_QP_RQ_PSN: c_int = 1 << 12;
const IBV_QP_MAX_QP_RD_ATOMIC: c_int = 1 << 13;
const IBV_QP_MIN_RNR_TIMER: c_int = 1 << 15;
const IBV_QP_SQ_PSN: c_int = 1 << 16;
const IBV_QP_MAX_DEST_RD_ATOMIC: c_int = 1 << 17;
const IBV_QP_DEST_QPN: c_int = 1 << 20;

const IBV_WR_SEND: c_int = 2;
const IBV_SEND_SIGNALED: c_uint = 1 << 1;

const IBV_WC_SUCCESS: c_int = 0;
const IBV_WC_SEND: c_int = 0;
const IBV_WC_RECV: c_int = 1 << 7;

const TX_TAG_BIT: u64 = 1 << 63;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct IbvGid {
    pub raw: [u8; 16],
}

#[repr(C)]
#[derive(Clone, Copy)]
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
    pub active_speed_ex: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct IbvGlobalRoute {
    dgid: IbvGid,
    flow_label: u32,
    sgid_index: u8,
    hop_limit: u8,
    traffic_class: u8,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct IbvAhAttr {
    grh: IbvGlobalRoute,
    dlid: u16,
    sl: u8,
    src_path_bits: u8,
    static_rate: u8,
    is_global: u8,
    port_num: u8,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct IbvQpCap {
    max_send_wr: u32,
    max_recv_wr: u32,
    max_send_sge: u32,
    max_recv_sge: u32,
    max_inline_data: u32,
}

#[repr(C)]
struct IbvQpInitAttr {
    qp_context: *mut c_void,
    send_cq: *mut c_void,
    recv_cq: *mut c_void,
    srq: *mut c_void,
    cap: IbvQpCap,
    qp_type: c_int,
    sq_sig_all: c_int,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct IbvQpAttr {
    qp_state: c_int,
    cur_qp_state: c_int,
    path_mtu: c_int,
    path_mig_state: c_int,
    qkey: u32,
    rq_psn: u32,
    sq_psn: u32,
    dest_qp_num: u32,
    qp_access_flags: c_uint,
    cap: IbvQpCap,
    ah_attr: IbvAhAttr,
    alt_ah_attr: IbvAhAttr,
    pkey_index: u16,
    alt_pkey_index: u16,
    en_sqd_async_notify: u8,
    sq_draining: u8,
    max_rd_atomic: u8,
    max_dest_rd_atomic: u8,
    min_rnr_timer: u8,
    port_num: u8,
    timeout: u8,
    retry_cnt: u8,
    rnr_retry: u8,
    alt_port_num: u8,
    alt_timeout: u8,
    rate_limit: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct IbvSge {
    addr: u64,
    length: u32,
    lkey: u32,
}

#[repr(C)]
struct IbvSendWr {
    wr_id: u64,
    next: *mut IbvSendWr,
    sg_list: *mut IbvSge,
    num_sge: c_int,
    opcode: c_int,
    send_flags: c_uint,
    imm_data: u32,
    wr_pad: [u64; 4],
    qp_type_pad: u32,
    ext_pad: [u64; 4],
}

#[repr(C)]
struct IbvRecvWr {
    wr_id: u64,
    next: *mut IbvRecvWr,
    sg_list: *mut IbvSge,
    num_sge: c_int,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct IbvWc {
    wr_id: u64,
    status: c_int,
    opcode: c_int,
    vendor_err: u32,
    byte_len: u32,
    imm_data: u32,
    qp_num: u32,
    src_qp: u32,
    wc_flags: c_uint,
    pkey_index: u16,
    slid: u16,
    sl: u8,
    dlid_path_bits: u8,
}

#[repr(C)]
struct IbvMr {
    context: *mut IbvContext,
    pd: *mut c_void,
    addr: *mut c_void,
    length: usize,
    handle: u32,
    lkey: u32,
    rkey: u32,
}

#[repr(C)]
struct IbvQp {
    context: *mut IbvContext,
    qp_context: *mut c_void,
    pd: *mut c_void,
    send_cq: *mut c_void,
    recv_cq: *mut c_void,
    srq: *mut c_void,
    handle: u32,
    qp_num: u32,
    state: c_int,
    qp_type: c_int,
}

#[repr(C)]
struct IbvCq {
    context: *mut IbvContext,
    channel: *mut c_void,
    cq_context: *mut c_void,
    handle: u32,
    cqe: c_int,
}

#[repr(C)]
struct IbvContextOps {
    _compat_query_device: *const c_void,
    _compat_query_port: *const c_void,
    _compat_alloc_pd: *const c_void,
    _compat_dealloc_pd: *const c_void,
    _compat_reg_mr: *const c_void,
    _compat_rereg_mr: *const c_void,
    _compat_dereg_mr: *const c_void,
    _alloc_mw: *const c_void,
    _bind_mw: *const c_void,
    _dealloc_mw: *const c_void,
    _compat_create_cq: *const c_void,
    poll_cq: Option<unsafe extern "C" fn(*mut IbvCq, c_int, *mut IbvWc) -> c_int>,
    _req_notify_cq: *const c_void,
    _compat_cq_event: *const c_void,
    _compat_resize_cq: *const c_void,
    _compat_destroy_cq: *const c_void,
    _compat_create_srq: *const c_void,
    _compat_modify_srq: *const c_void,
    _compat_query_srq: *const c_void,
    _compat_destroy_srq: *const c_void,
    _post_srq_recv: *const c_void,
    _compat_create_qp: *const c_void,
    _compat_query_qp: *const c_void,
    _compat_modify_qp: *const c_void,
    _compat_destroy_qp: *const c_void,
    post_send:
        Option<unsafe extern "C" fn(*mut IbvQp, *mut IbvSendWr, *mut *mut IbvSendWr) -> c_int>,
    post_recv:
        Option<unsafe extern "C" fn(*mut IbvQp, *mut IbvRecvWr, *mut *mut IbvRecvWr) -> c_int>,
    _compat_create_ah: *const c_void,
    _compat_destroy_ah: *const c_void,
    _compat_attach_mcast: *const c_void,
    _compat_detach_mcast: *const c_void,
    _compat_async_event: *const c_void,
}

#[repr(C)]
struct IbvContext {
    device: *mut c_void,
    ops: IbvContextOps,
}

type GetDeviceListFn = unsafe extern "C" fn(*mut c_int) -> *mut *mut c_void;
type FreeDeviceListFn = unsafe extern "C" fn(*mut *mut c_void);
type GetDeviceNameFn = unsafe extern "C" fn(*mut c_void) -> *const c_char;
type GetDeviceGuidFn = unsafe extern "C" fn(*mut c_void) -> u64;
type OpenDeviceFn = unsafe extern "C" fn(*mut c_void) -> *mut IbvContext;
type CloseDeviceFn = unsafe extern "C" fn(*mut IbvContext) -> c_int;
type QueryPortFn = unsafe extern "C" fn(*mut IbvContext, u8, *mut IbvPortAttr) -> c_int;
type QueryGidFn = unsafe extern "C" fn(*mut IbvContext, u8, c_int, *mut IbvGid) -> c_int;
type AllocPdFn = unsafe extern "C" fn(*mut IbvContext) -> *mut c_void;
type DeallocPdFn = unsafe extern "C" fn(*mut c_void) -> c_int;
type CreateCqFn =
    unsafe extern "C" fn(*mut IbvContext, c_int, *mut c_void, *mut c_void, c_int) -> *mut IbvCq;
type DestroyCqFn = unsafe extern "C" fn(*mut IbvCq) -> c_int;
type RegMrFn = unsafe extern "C" fn(*mut c_void, *mut c_void, usize, c_int) -> *mut IbvMr;
type DeregMrFn = unsafe extern "C" fn(*mut IbvMr) -> c_int;
type CreateQpFn = unsafe extern "C" fn(*mut c_void, *mut IbvQpInitAttr) -> *mut IbvQp;
type DestroyQpFn = unsafe extern "C" fn(*mut IbvQp) -> c_int;
type ModifyQpFn = unsafe extern "C" fn(*mut IbvQp, *mut IbvQpAttr, c_int) -> c_int;
type PostSendFn = unsafe extern "C" fn(*mut IbvQp, *mut IbvSendWr, *mut *mut IbvSendWr) -> c_int;
type PostRecvFn = unsafe extern "C" fn(*mut IbvQp, *mut IbvRecvWr, *mut *mut IbvRecvWr) -> c_int;
type PollCqFn = unsafe extern "C" fn(*mut IbvCq, c_int, *mut IbvWc) -> c_int;

struct PosixLibrary(NonNull<c_void>);

// SAFETY: macOS `dlopen` library handle is process-wide and released once on Drop.
unsafe impl Send for PosixLibrary {}

impl PosixLibrary {
    fn open(path: &CStr) -> Option<Self> {
        // SAFETY: `path` is NUL-terminated; `RTLD_NOW | RTLD_LOCAL` is safe for dynamic verbs loading.
        let handle = unsafe { libc::dlopen(path.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
        NonNull::new(handle).map(Self)
    }

    fn sym(&self, name: &CStr) -> Result<*mut c_void> {
        // SAFETY: `self.0` is a live `dlopen` handle and `name` is NUL-terminated.
        let addr = unsafe { libc::dlsym(self.0.as_ptr(), name.as_ptr()) };
        if addr.is_null() {
            return Err(Error::Config(format!(
                "missing symbol {} in macOS RDMA library",
                name.to_string_lossy()
            )));
        }
        Ok(addr)
    }

    fn opt_sym(&self, name: &CStr) -> *mut c_void {
        // SAFETY: `self.0` is a live `dlopen` handle and `name` is NUL-terminated.
        unsafe { libc::dlsym(self.0.as_ptr(), name.as_ptr()) }
    }
}

impl Drop for PosixLibrary {
    fn drop(&mut self) {
        // SAFETY: `self.0` is an owned handle returned by `libc::dlopen`.
        unsafe {
            libc::dlclose(self.0.as_ptr());
        }
    }
}

/// Loaded `librdma.dylib` (`libibverbs`) symbol table.
pub(crate) struct VerbsApi {
    _lib: PosixLibrary,
    get_device_list: GetDeviceListFn,
    free_device_list: FreeDeviceListFn,
    get_device_name: GetDeviceNameFn,
    get_device_guid: Option<GetDeviceGuidFn>,
    open_device: OpenDeviceFn,
    close_device: CloseDeviceFn,
    query_port: QueryPortFn,
    query_gid: QueryGidFn,
    alloc_pd: AllocPdFn,
    dealloc_pd: DeallocPdFn,
    create_cq: CreateCqFn,
    destroy_cq: DestroyCqFn,
    reg_mr: RegMrFn,
    dereg_mr: DeregMrFn,
    create_qp: CreateQpFn,
    destroy_qp: DestroyQpFn,
    modify_qp: ModifyQpFn,
    post_send_sym: Option<PostSendFn>,
    post_recv_sym: Option<PostRecvFn>,
    poll_cq_sym: Option<PollCqFn>,
}

impl VerbsApi {
    pub(crate) fn load() -> Result<Self> {
        let mut candidates: Vec<CString> = Vec::new();
        if let Ok(custom) = std::env::var("USB4_MACOS_RDMA_LIB")
            && let Ok(c) = CString::new(custom)
        {
            candidates.push(c);
        }
        for path in [
            "/usr/lib/librdma.dylib",
            "librdma.dylib",
            "libibverbs.dylib",
        ] {
            candidates.push(CString::new(path).expect("static dylib path"));
        }
        let lib = candidates
            .iter()
            .find_map(|p| PosixLibrary::open(p))
            .ok_or_else(|| {
                Error::Config(
                    "failed to load macOS RDMA library (librdma.dylib); requires macOS 26.2+ with `rdma_ctl enable` in Recovery"
                        .into(),
                )
            })?;

        macro_rules! load {
            ($name:expr, $ty:ty) => {{
                let ptr = lib.sym($name)?;
                // SAFETY: symbol signature matches `<infiniband/verbs.h>` on 64-bit macOS.
                unsafe { std::mem::transmute::<*mut c_void, $ty>(ptr) }
            }};
        }

        let guid_ptr = lib.opt_sym(c"ibv_get_device_guid");
        let post_send_ptr = lib.opt_sym(c"ibv_post_send");
        let post_recv_ptr = lib.opt_sym(c"ibv_post_recv");
        let poll_cq_ptr = lib.opt_sym(c"ibv_poll_cq");

        Ok(Self {
            get_device_list: load!(c"ibv_get_device_list", GetDeviceListFn),
            free_device_list: load!(c"ibv_free_device_list", FreeDeviceListFn),
            get_device_name: load!(c"ibv_get_device_name", GetDeviceNameFn),
            // SAFETY: optional symbol matches `uint64_t ibv_get_device_guid(struct ibv_device*)`.
            get_device_guid: (!guid_ptr.is_null())
                .then(|| unsafe { std::mem::transmute::<*mut c_void, GetDeviceGuidFn>(guid_ptr) }),
            open_device: load!(c"ibv_open_device", OpenDeviceFn),
            close_device: load!(c"ibv_close_device", CloseDeviceFn),
            query_port: load!(c"ibv_query_port", QueryPortFn),
            query_gid: load!(c"ibv_query_gid", QueryGidFn),
            alloc_pd: load!(c"ibv_alloc_pd", AllocPdFn),
            dealloc_pd: load!(c"ibv_dealloc_pd", DeallocPdFn),
            create_cq: load!(c"ibv_create_cq", CreateCqFn),
            destroy_cq: load!(c"ibv_destroy_cq", DestroyCqFn),
            reg_mr: load!(c"ibv_reg_mr", RegMrFn),
            dereg_mr: load!(c"ibv_dereg_mr", DeregMrFn),
            create_qp: load!(c"ibv_create_qp", CreateQpFn),
            destroy_qp: load!(c"ibv_destroy_qp", DestroyQpFn),
            modify_qp: load!(c"ibv_modify_qp", ModifyQpFn),
            // SAFETY: optional exported wrapper symbol matches `<infiniband/verbs.h>`.
            post_send_sym: (!post_send_ptr.is_null())
                .then(|| unsafe { std::mem::transmute::<*mut c_void, PostSendFn>(post_send_ptr) }),
            // SAFETY: optional exported wrapper symbol matches `<infiniband/verbs.h>`.
            post_recv_sym: (!post_recv_ptr.is_null())
                .then(|| unsafe { std::mem::transmute::<*mut c_void, PostRecvFn>(post_recv_ptr) }),
            // SAFETY: optional exported wrapper symbol matches `<infiniband/verbs.h>`.
            poll_cq_sym: (!poll_cq_ptr.is_null())
                .then(|| unsafe { std::mem::transmute::<*mut c_void, PollCqFn>(poll_cq_ptr) }),
            _lib: lib,
        })
    }

    pub(crate) fn probe_devices(&self) -> Vec<(String, Option<u64>, Option<c_int>)> {
        let mut count: c_int = 0;
        // SAFETY: `count` points to stack storage; `get_device_list` returns a null-terminated array.
        let list = unsafe { (self.get_device_list)(&mut count) };
        if list.is_null() || count <= 0 {
            if !list.is_null() {
                // SAFETY: `list` was returned by `get_device_list`.
                unsafe { (self.free_device_list)(list) };
            }
            return Vec::new();
        }
        let mut out = Vec::with_capacity(count as usize);
        // SAFETY: `list` has `count` non-null device pointers.
        let devs = unsafe { std::slice::from_raw_parts(list, count as usize) };
        for &dev in devs {
            if dev.is_null() {
                continue;
            }
            // SAFETY: `dev` is valid until `free_device_list`.
            let name_ptr = unsafe { (self.get_device_name)(dev) };
            let name = if name_ptr.is_null() {
                "<unnamed>".into()
            } else {
                // SAFETY: `ibv_get_device_name` returns a NUL-terminated C string.
                unsafe { CStr::from_ptr(name_ptr) }
                    .to_string_lossy()
                    .into_owned()
            };
            // SAFETY: `dev` is a valid `ibv_device*`.
            let guid = self
                .get_device_guid
                .map(|f| unsafe { u64::from_be(f(dev)) });
            let mut port_state = None;
            // SAFETY: `dev` is valid; close immediately after probing port 1.
            let ctx = unsafe { (self.open_device)(dev) };
            if !ctx.is_null() {
                let mut attr = std::mem::MaybeUninit::<IbvPortAttr>::zeroed();
                // SAFETY: `ctx` is open and `attr` is writable stack storage.
                if unsafe { (self.query_port)(ctx, 1, attr.as_mut_ptr()) } == 0 {
                    // SAFETY: `query_port` succeeded and populated `IbvPortAttr`.
                    port_state = Some(unsafe { attr.assume_init().state });
                }
                // SAFETY: `ctx` was opened above.
                unsafe { (self.close_device)(ctx) };
            }
            out.push((name, guid, port_state));
        }
        // SAFETY: `list` was returned by `get_device_list`.
        unsafe { (self.free_device_list)(list) };
        out
    }
}

/// `StreamTransport` implemented over macOS `librdma.dylib` (`IBV_QPT_UC` / `IBV_QPT_RC`).
pub struct TbRdmaLink {
    caps: LinkCapabilities,
    tx_cap: usize,
    rx_cap: usize,
    tx_lkey: u32,
    rx_lkey: u32,
    tx_free: VecDeque<usize>,
    tx_inflight: Vec<Option<(u64, usize)>>,
    pending_wcs: VecDeque<IbvWc>,
    next_id: u64,
    closed: bool,
    pool: PacketPool,
    // Ordered for Drop (leaf verbs objects before PD/Context/Library):
    qp: NonNull<IbvQp>,
    tx_mr: NonNull<IbvMr>,
    rx_mr: NonNull<IbvMr>,
    cq: NonNull<IbvCq>,
    pd: NonNull<c_void>,
    ctx: NonNull<IbvContext>,
    api: VerbsApi,
    tx_slab: AlignedRegion,
    rx_slab: AlignedRegion,
}

// SAFETY: `TbRdmaLink` exclusively owns its verbs handles and aligned slabs and is driven
// by a single `Fabric` owner thread (`StreamTransport: Send`).
unsafe impl Send for TbRdmaLink {}

impl TbRdmaLink {
    pub fn connect(
        local: &TbRdmaEndpoint,
        peer: &TbRdmaEndpoint,
        listen: bool,
        caps: LinkCapabilities,
        timeout: Duration,
        queue_depth: usize,
    ) -> Result<Self> {
        let api = VerbsApi::load()?;
        let qp_type = match std::env::var("USB4_TB_RDMA_QP_TYPE").as_deref() {
            Ok("rc") | Ok("RC") => IBV_QPT_RC,
            _ => IBV_QPT_UC,
        };

        let mut count: c_int = 0;
        // SAFETY: `count` points to valid stack storage.
        let list = unsafe { (api.get_device_list)(&mut count) };
        if list.is_null() || count <= 0 {
            if !list.is_null() {
                // SAFETY: `list` came from `get_device_list`.
                unsafe { (api.free_device_list)(list) };
            }
            return Err(Error::Config(
                "no macOS RDMA devices returned by ibv_get_device_list; verify `rdma_ctl enable` and Thunderbolt 5 link"
                    .into(),
            ));
        }

        let mut matched_ctx: Option<NonNull<IbvContext>> = None;
        // SAFETY: `list` contains `count` pointers.
        let devs = unsafe { std::slice::from_raw_parts(list, count as usize) };
        for &dev in devs {
            if dev.is_null() {
                continue;
            }
            // SAFETY: `dev` is live until `free_device_list`.
            let name_ptr = unsafe { (api.get_device_name)(dev) };
            if !name_ptr.is_null()
                // SAFETY: `name_ptr` is NUL-terminated.
                && unsafe { CStr::from_ptr(name_ptr) }.to_string_lossy() == local.device
            {
                // SAFETY: `dev` is the requested RDMA device.
                matched_ctx = NonNull::new(unsafe { (api.open_device)(dev) });
                break;
            }
        }
        // SAFETY: release device list after opening target device.
        unsafe { (api.free_device_list)(list) };

        let ctx = matched_ctx.ok_or_else(|| {
            Error::Config(format!(
                "macOS RDMA device {:?} not found (check `ibv_devices`)",
                local.device
            ))
        })?;

        let mut port_attr = std::mem::MaybeUninit::<IbvPortAttr>::zeroed();
        // SAFETY: `ctx` is an open `ibv_context` and `port_attr` is writable.
        if unsafe { (api.query_port)(ctx.as_ptr(), 1, port_attr.as_mut_ptr()) } != 0 {
            // SAFETY: close `ctx` on early failure.
            unsafe { (api.close_device)(ctx.as_ptr()) };
            return Err(Error::Config("ibv_query_port failed".into()));
        }
        // SAFETY: `query_port` succeeded.
        let port_attr = unsafe { port_attr.assume_init() };
        if port_attr.state != IBV_PORT_ACTIVE {
            // SAFETY: close `ctx` on early failure.
            unsafe { (api.close_device)(ctx.as_ptr()) };
            return Err(Error::Config(format!(
                "macOS RDMA device {} port 1 is not PORT_ACTIVE (state={})",
                local.device, port_attr.state
            )));
        }

        let mut found_gid: Option<(u8, IbvGid)> = None;
        for idx in 0..port_attr.gid_tbl_len.max(0) {
            let mut gid = IbvGid { raw: [0; 16] };
            // SAFETY: `ctx` is open and `gid` is writable.
            if unsafe { (api.query_gid)(ctx.as_ptr(), 1, idx, &mut gid) } == 0
                && gid.raw[0..10] == [0; 10]
                && gid.raw[10..12] == [0xff, 0xff]
            {
                found_gid = Some((idx as u8, gid));
                break;
            }
        }
        let (gid_index, gid) = match found_gid {
            Some(g) => g,
            None => {
                // SAFETY: close `ctx` before returning missing-GID error.
                unsafe { (api.close_device)(ctx.as_ptr()) };
                return Err(Error::Config(format!(
                    "no IPv4-mapped GID on {}; assign a link-local IPv4 address to the Thunderbolt interface",
                    local.device
                )));
            }
        };

        // SAFETY: `ctx` is open; allocate protection domain.
        let pd = match NonNull::new(unsafe { (api.alloc_pd)(ctx.as_ptr()) }) {
            Some(pd) => pd,
            None => {
                // SAFETY: close `ctx` on error.
                unsafe { (api.close_device)(ctx.as_ptr()) };
                return Err(Error::Exhausted);
            }
        };

        let tx_cap = queue_depth.max(32);
        let rx_cap = (queue_depth * 2).max(64);
        let cqe = (tx_cap + rx_cap) as c_int;
        // SAFETY: `ctx` is open.
        let cq = match NonNull::new(unsafe {
            (api.create_cq)(
                ctx.as_ptr(),
                cqe,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                0,
            )
        }) {
            Some(cq) => cq,
            None => {
                // SAFETY: clean up `pd` and `ctx` on error.
                unsafe {
                    (api.dealloc_pd)(pd.as_ptr());
                    (api.close_device)(ctx.as_ptr());
                }
                return Err(Error::Exhausted);
            }
        };

        let mut tx_slab = AlignedRegion::new(tx_cap * MAX_FRAME)?;
        let mut rx_slab = AlignedRegion::new(rx_cap * MAX_FRAME)?;
        let access = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE;

        // SAFETY: `pd` and `tx_slab` are live; registers a single slab MR to stay under macOS MR cap.
        let tx_mr = NonNull::new(unsafe {
            (api.reg_mr)(
                pd.as_ptr(),
                tx_slab.as_mut_slice().as_mut_ptr().cast(),
                tx_slab.as_mut_slice().len(),
                access,
            )
        })
        .ok_or(Error::Exhausted)?;

        // SAFETY: `pd` and `rx_slab` are live; registers a single RX slab MR.
        let rx_mr = match NonNull::new(unsafe {
            (api.reg_mr)(
                pd.as_ptr(),
                rx_slab.as_mut_slice().as_mut_ptr().cast(),
                rx_slab.as_mut_slice().len(),
                access,
            )
        }) {
            Some(mr) => mr,
            None => {
                // SAFETY: deregister `tx_mr`, destroy `cq`, dealloc `pd`, close `ctx`.
                unsafe {
                    (api.dereg_mr)(tx_mr.as_ptr());
                    (api.destroy_cq)(cq.as_ptr());
                    (api.dealloc_pd)(pd.as_ptr());
                    (api.close_device)(ctx.as_ptr());
                }
                return Err(Error::Exhausted);
            }
        };

        let mut init_attr = IbvQpInitAttr {
            qp_context: ctx.as_ptr().cast(),
            send_cq: cq.as_ptr().cast(),
            recv_cq: cq.as_ptr().cast(),
            srq: std::ptr::null_mut(),
            cap: IbvQpCap {
                max_send_wr: tx_cap as u32,
                max_recv_wr: rx_cap as u32,
                max_send_sge: 1,
                max_recv_sge: 1,
                max_inline_data: 0,
            },
            qp_type,
            sq_sig_all: 0,
        };
        // SAFETY: `pd` and `init_attr` point to valid live objects.
        let qp = match NonNull::new(unsafe { (api.create_qp)(pd.as_ptr(), &mut init_attr) }) {
            Some(qp) => qp,
            None => {
                // SAFETY: clean up all created verbs objects on `create_qp` error.
                unsafe {
                    (api.dereg_mr)(rx_mr.as_ptr());
                    (api.dereg_mr)(tx_mr.as_ptr());
                    (api.destroy_cq)(cq.as_ptr());
                    (api.dealloc_pd)(pd.as_ptr());
                    (api.close_device)(ctx.as_ptr());
                }
                return Err(Error::Exhausted);
            }
        };

        // SAFETY: `tx_mr`, `rx_mr`, and `qp` are live verbs pointers.
        let (tx_lkey, rx_lkey, local_qpn) = unsafe {
            (
                (*tx_mr.as_ptr()).lkey,
                (*rx_mr.as_ptr()).lkey,
                (*qp.as_ptr()).qp_num,
            )
        };
        let active_mtu = if port_attr.active_mtu > 0 {
            port_attr.active_mtu as u16
        } else {
            IBV_MTU_1024 as u16
        };
        let local_info = OobQpInfo {
            mtu: active_mtu,
            qpn: local_qpn,
            psn: 7,
            lid: port_attr.lid,
            gid_index,
            qp_type: qp_type as u8,
            gid: gid.raw,
        };

        // Transition RESET -> INIT.
        let mut attr = zero_qp_attr();
        attr.qp_state = IBV_QPS_INIT;
        attr.port_num = 1;
        attr.pkey_index = 0;
        attr.qp_access_flags = access as u32;
        let init_mask = IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS;
        // SAFETY: `qp` and `attr` are valid.
        if unsafe { (api.modify_qp)(qp.as_ptr(), &mut attr, init_mask) } != 0 {
            return Err(Error::Config("ibv_modify_qp(INIT) failed".into()));
        }

        let oob_endpoint = if listen { local } else { peer };
        let peer_info = exchange_oob(oob_endpoint, listen, local_info, timeout)?;
        if peer_info.qp_type != local_info.qp_type {
            return Err(Error::Protocol("macOS RDMA peer QP type mismatch"));
        }

        // Pre-post all RX work requests before moving to RTR.
        for slot in 0..rx_cap {
            post_rx_slot(&api, &ctx, &qp, &mut rx_slab, slot, rx_lkey)?;
        }

        // Transition INIT -> RTR.
        let mut rtr = zero_qp_attr();
        rtr.qp_state = IBV_QPS_RTR;
        rtr.path_mtu = peer_info.mtu.min(local_info.mtu) as c_int;
        rtr.rq_psn = peer_info.psn;
        rtr.dest_qp_num = peer_info.qpn;
        rtr.ah_attr.dlid = peer_info.lid;
        rtr.ah_attr.port_num = 1;
        if peer_info.gid != [0; 16] {
            rtr.ah_attr.is_global = 1;
            rtr.ah_attr.grh.hop_limit = 1;
            rtr.ah_attr.grh.dgid = IbvGid { raw: peer_info.gid };
            rtr.ah_attr.grh.sgid_index = gid_index;
        }
        let mut rtr_mask =
            IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN;
        if qp_type == IBV_QPT_RC {
            rtr.max_dest_rd_atomic = 1;
            rtr.min_rnr_timer = 12;
            rtr_mask |= IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER;
        }
        // SAFETY: `qp` and `rtr` are valid.
        if unsafe { (api.modify_qp)(qp.as_ptr(), &mut rtr, rtr_mask) } != 0 {
            return Err(Error::Config("ibv_modify_qp(RTR) failed".into()));
        }

        // Transition RTR -> RTS.
        let mut rts = zero_qp_attr();
        rts.qp_state = IBV_QPS_RTS;
        rts.sq_psn = local_info.psn;
        let mut rts_mask = IBV_QP_STATE | IBV_QP_SQ_PSN;
        if qp_type == IBV_QPT_RC {
            rts.timeout = 14;
            rts.retry_cnt = 7;
            rts.rnr_retry = 7;
            rts.max_rd_atomic = 1;
            rts_mask |=
                IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_MAX_QP_RD_ATOMIC;
        }
        // SAFETY: `qp` and `rts` are valid.
        if unsafe { (api.modify_qp)(qp.as_ptr(), &mut rts, rts_mask) } != 0 {
            return Err(Error::Config("ibv_modify_qp(RTS) failed".into()));
        }

        Ok(Self {
            caps,
            tx_cap,
            rx_cap,
            tx_lkey,
            rx_lkey,
            tx_free: (0..tx_cap).collect(),
            tx_inflight: vec![None; tx_cap],
            pending_wcs: VecDeque::with_capacity(16),
            next_id: 1,
            closed: false,
            pool: PacketPool::new(rx_cap * 2),
            qp,
            tx_mr,
            rx_mr,
            cq,
            pd,
            ctx,
            api,
            tx_slab,
            rx_slab,
        })
    }

    fn slot_mut(slab: &mut AlignedRegion, slot: usize) -> &mut [u8] {
        let start = slot * MAX_FRAME;
        &mut slab.as_mut_slice()[start..start + MAX_FRAME]
    }

    fn poll_cq_batch(&mut self) -> Result<()> {
        if !self.pending_wcs.is_empty() {
            return Ok(());
        }
        let mut batch = [IbvWc {
            wr_id: 0,
            status: 0,
            opcode: 0,
            vendor_err: 0,
            byte_len: 0,
            imm_data: 0,
            qp_num: 0,
            src_qp: 0,
            wc_flags: 0,
            pkey_index: 0,
            slid: 0,
            sl: 0,
            dlid_path_bits: 0,
        }; 16];
        let n = if let Some(f) = self.api.poll_cq_sym {
            // SAFETY: `self.cq` is live and `batch` has 16 writable entries.
            unsafe { f(self.cq.as_ptr(), batch.len() as c_int, batch.as_mut_ptr()) }
        } else {
            // SAFETY: `self.ctx` is live and `ops.poll_cq` was populated by `ibv_open_device`.
            let f = unsafe { (*self.ctx.as_ptr()).ops.poll_cq }
                .ok_or_else(|| Error::Config("ibv_context.ops.poll_cq is null".into()))?;
            // SAFETY: `self.cq` is live and `batch` has 16 writable entries.
            unsafe { f(self.cq.as_ptr(), batch.len() as c_int, batch.as_mut_ptr()) }
        };
        if n < 0 {
            return Err(Error::Protocol("ibv_poll_cq failed"));
        }
        for wc in batch.iter().take((n as usize).min(batch.len())) {
            self.pending_wcs.push_back(*wc);
        }
        Ok(())
    }

    fn poll_inner(
        &mut self,
        on_rx: Option<&mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>>,
    ) -> Result<FastPoll> {
        if self.closed {
            return Ok(FastPoll::None);
        }
        self.poll_cq_batch()?;
        let Some(wc) = self.pending_wcs.pop_front() else {
            return Ok(FastPoll::None);
        };
        if wc.status != IBV_WC_SUCCESS {
            self.closed = true;
            return Ok(FastPoll::Event(Event::Closed));
        }
        if (wc.wr_id & TX_TAG_BIT) != 0 || wc.opcode == IBV_WC_SEND {
            let slot = (wc.wr_id & !TX_TAG_BIT) as usize;
            let Some((id, bytes)) = self.tx_inflight.get_mut(slot).and_then(Option::take) else {
                return Err(Error::Protocol("macOS RDMA duplicate send completion"));
            };
            self.tx_free.push_back(slot);
            return Ok(FastPoll::Event(Event::Sent(id, bytes)));
        }
        if wc.opcode == IBV_WC_RECV {
            let slot = wc.wr_id as usize;
            if slot >= self.rx_cap {
                return Err(Error::Protocol("macOS RDMA receive slot out of range"));
            }
            let n = wc.byte_len as usize;
            let result = {
                let buf = Self::slot_mut(&mut self.rx_slab, slot);
                if n < HEADER || n > buf.len() {
                    Err(Error::Protocol("macOS RDMA receive frame length"))
                } else {
                    let (header, payload) = Packet::decode_raw(&buf[..n])?;
                    if let Some(cb) = on_rx
                        && cb(header, payload)?
                    {
                        Ok(FastPoll::Delivered)
                    } else {
                        Ok(FastPoll::Event(Event::Received(
                            self.pool.packet(header, payload)?,
                        )))
                    }
                }
            };
            post_rx_slot(
                &self.api,
                &self.ctx,
                &self.qp,
                &mut self.rx_slab,
                slot,
                self.rx_lkey,
            )?;
            return result;
        }
        Err(Error::Protocol("unexpected macOS RDMA completion opcode"))
    }
}

impl Drop for TbRdmaLink {
    fn drop(&mut self) {
        // SAFETY: release verbs objects in strict leaf-to-root order before slabs/library drop.
        unsafe {
            (self.api.destroy_qp)(self.qp.as_ptr());
            (self.api.dereg_mr)(self.rx_mr.as_ptr());
            (self.api.dereg_mr)(self.tx_mr.as_ptr());
            (self.api.destroy_cq)(self.cq.as_ptr());
            (self.api.dealloc_pd)(self.pd.as_ptr());
            (self.api.close_device)(self.ctx.as_ptr());
        }
    }
}

impl StreamTransport for TbRdmaLink {
    fn capabilities(&self) -> LinkCapabilities {
        self.caps
    }

    fn can_submit_direct(&self) -> bool {
        !self.closed && !self.tx_free.is_empty()
    }

    fn can_submit_data(&self) -> bool {
        !self.closed && self.tx_free.len() > (self.tx_cap / 8).max(1)
    }

    fn try_submit(&mut self, packet: &Packet) -> Result<Option<u64>> {
        if self.closed {
            return Err(Error::Disconnected);
        }
        if packet.header.kind.is_data_plane() && !self.can_submit_data() {
            return Ok(None);
        }
        let Some(slot) = self.tx_free.pop_front() else {
            return Ok(None);
        };
        let n = {
            let dst = Self::slot_mut(&mut self.tx_slab, slot);
            match packet.encode(dst) {
                Ok(n) => n,
                Err(e) => {
                    self.tx_free.push_front(slot);
                    return Err(e);
                }
            }
        };
        self.submit_tx_slot(slot, n)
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
        let Some(slot) = self.tx_free.pop_front() else {
            return Ok(None);
        };
        let n = {
            let dst = Self::slot_mut(&mut self.tx_slab, slot);
            match Packet::encode_with(header, dst, fill) {
                Ok(n) => n,
                Err(e) => {
                    self.tx_free.push_front(slot);
                    return Err(e);
                }
            }
        };
        self.submit_tx_slot(slot, n)
    }

    fn poll(&mut self) -> Result<Option<Event>> {
        match self.poll_inner(None)? {
            FastPoll::Event(e) => Ok(Some(e)),
            FastPoll::Delivered | FastPoll::None => Ok(None),
        }
    }

    fn poll_fast(
        &mut self,
        on_rx: &mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<FastPoll> {
        self.poll_inner(Some(on_rx))
    }

    fn shutdown(&mut self) -> Result<()> {
        self.closed = true;
        Ok(())
    }
}

impl TbRdmaLink {
    fn submit_tx_slot(&mut self, slot: usize, n: usize) -> Result<Option<u64>> {
        let id = self.next_id;
        self.next_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        let ptr = Self::slot_mut(&mut self.tx_slab, slot).as_mut_ptr();
        let mut sge = IbvSge {
            addr: ptr as usize as u64,
            length: n as u32,
            lkey: self.tx_lkey,
        };
        let mut wr = IbvSendWr {
            wr_id: TX_TAG_BIT | (slot as u64),
            next: std::ptr::null_mut(),
            sg_list: &mut sge,
            num_sge: 1,
            opcode: IBV_WR_SEND,
            send_flags: IBV_SEND_SIGNALED,
            imm_data: 0,
            wr_pad: [0; 4],
            qp_type_pad: 0,
            ext_pad: [0; 4],
        };
        let mut bad_wr: *mut IbvSendWr = std::ptr::null_mut();
        self.tx_inflight[slot] = Some((id, n));
        let rc = if let Some(f) = self.api.post_send_sym {
            // SAFETY: `self.qp`, `wr`, and `sge` are live for this synchronous `post_send`.
            unsafe { f(self.qp.as_ptr(), &mut wr, &mut bad_wr) }
        } else {
            // SAFETY: `self.ctx` is live and `ops.post_send` was populated on device open.
            let f = unsafe { (*self.ctx.as_ptr()).ops.post_send }
                .ok_or_else(|| Error::Config("ibv_context.ops.post_send is null".into()))?;
            // SAFETY: `self.qp`, `wr`, and `sge` are live for this synchronous `post_send`.
            unsafe { f(self.qp.as_ptr(), &mut wr, &mut bad_wr) }
        };
        if rc != 0 {
            self.tx_inflight[slot] = None;
            self.tx_free.push_front(slot);
            return Err(Error::Io(std::io::Error::from_raw_os_error(rc)));
        }
        Ok(Some(id))
    }
}

fn post_rx_slot(
    api: &VerbsApi,
    ctx: &NonNull<IbvContext>,
    qp: &NonNull<IbvQp>,
    rx_slab: &mut AlignedRegion,
    slot: usize,
    rx_lkey: u32,
) -> Result<()> {
    let buf = TbRdmaLink::slot_mut(rx_slab, slot);
    let mut sge = IbvSge {
        addr: buf.as_mut_ptr() as usize as u64,
        length: buf.len() as u32,
        lkey: rx_lkey,
    };
    let mut wr = IbvRecvWr {
        wr_id: slot as u64,
        next: std::ptr::null_mut(),
        sg_list: &mut sge,
        num_sge: 1,
    };
    let mut bad_wr: *mut IbvRecvWr = std::ptr::null_mut();
    let rc = if let Some(f) = api.post_recv_sym {
        // SAFETY: `qp`, `wr`, `sge`, and `rx_slab` are live; `rx_slab` remains pinned until Drop.
        unsafe { f(qp.as_ptr(), &mut wr, &mut bad_wr) }
    } else {
        // SAFETY: `ctx` is live and `ops.post_recv` was populated on device open.
        let f = unsafe { (*ctx.as_ptr()).ops.post_recv }
            .ok_or_else(|| Error::Config("ibv_context.ops.post_recv is null".into()))?;
        // SAFETY: `qp`, `wr`, `sge`, and `rx_slab` are live.
        unsafe { f(qp.as_ptr(), &mut wr, &mut bad_wr) }
    };
    if rc != 0 {
        return Err(Error::Io(std::io::Error::from_raw_os_error(rc)));
    }
    Ok(())
}

fn exchange_oob(
    endpoint: &TbRdmaEndpoint,
    listen: bool,
    local: OobQpInfo,
    timeout: Duration,
) -> Result<OobQpInfo> {
    let start = Instant::now();
    let mut stream = if listen {
        let listener = TcpListener::bind(endpoint.oob_addr)?;
        listener.set_nonblocking(true)?;
        loop {
            match listener.accept() {
                Ok((s, _)) => break s,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if start.elapsed() >= timeout {
                        return Err(Error::Timeout);
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(e) => return Err(e.into()),
            }
        }
    } else {
        loop {
            match TcpStream::connect_timeout(&endpoint.oob_addr, Duration::from_secs(2)) {
                Ok(s) => break s,
                Err(_) if start.elapsed() < timeout => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(e) => return Err(e.into()),
            }
        }
    };
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.set_nodelay(true)?;
    stream.write_all(&local.encode())?;
    let mut peer_bytes = [0u8; OOB_QP_INFO_BYTES];
    stream.read_exact(&mut peer_bytes)?;
    OobQpInfo::decode(&peer_bytes)
}

fn zero_qp_attr() -> IbvQpAttr {
    // SAFETY: `IbvQpAttr` is a plain C-ABI struct where all-zero is a valid initial state.
    unsafe { std::mem::zeroed() }
}
