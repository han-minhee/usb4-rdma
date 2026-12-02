//! Experimental Microsoft NetworkDirect SPI v2 (`ndprov.dll`) transport backend for Windows USB4 RDMA.
//!
//! Aligns with `microsoft/windows-usb4-rdma` (`ndspi.h` / `nddef.h`): dynamically loads the
//! registered NetworkDirect USB4 provider (`ndprov.dll`) via `DllGetClassObject`, registers
//! page-aligned TX/RX slab memory regions, and drives zero-allocation `U4RD` v2 frames over
//! `IND2QueuePair::Send` / `IND2QueuePair::Receive`.

use crate::{
    Event, FastPoll, LinkCapabilities, StreamTransport,
    memory::{AlignedRegion, page_size},
};
use libc::c_void;
use std::{
    collections::VecDeque,
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    os::windows::ffi::OsStrExt,
    path::Path,
    ptr::NonNull,
    time::{Duration, Instant},
};
use usb4_proto::{
    Error, Result,
    protocol::{FrameHeader, HEADER, MAX_FRAME, Packet, PacketPool},
};

const ND_VERSION_2: u32 = 0x0002_0000;
const ND_PENDING: i32 = 0x0000_0103;
const ND_CANCELED: i32 = -1073741536; // 0xC0000120 STATUS_CANCELLED
const ND_SUCCESS: i32 = 0;

const ND_MR_FLAG_ALLOW_LOCAL_WRITE: u32 = 0x0000_0001;
const ND_REQUEST_TYPE_RECEIVE: u32 = 0;
const ND_REQUEST_TYPE_SEND: u32 = 1;

type RxCallback<'a> = &'a mut dyn FnMut(FrameHeader, &[u8]) -> Result<bool>;
const WAIT_OBJECT_0: u32 = 0;
const AF_INET: u16 = 2;

#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Guid {
    pub data1: u32,
    pub data2: u16,
    pub data3: u16,
    pub data4: [u8; 8],
}

/// `CLSID_NdUsb4Provider` from `microsoft/windows-usb4-rdma/src/install/ndprov_install.cpp`.
pub const CLSID_ND_USB4_PROVIDER: Guid = Guid {
    data1: 0x1f6a_4848,
    data2: 0x5d04,
    data3: 0x4c77,
    data4: [0xb9, 0x6c, 0x4a, 0xb2, 0x8a, 0x39, 0x44, 0x9d],
};

pub const IID_ICLASS_FACTORY: Guid = Guid {
    data1: 0x0000_0001,
    data2: 0x0000,
    data3: 0x0000,
    data4: [0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x46],
};

pub const IID_IND2_COMPLETION_QUEUE: Guid = Guid {
    data1: 0x20cc_445e,
    data2: 0x64a0,
    data3: 0x4cbb,
    data4: [0xaa, 0x75, 0xf6, 0xa7, 0x25, 0x1f, 0xda, 0x9e],
};

pub const IID_IND2_MEMORY_REGION: Guid = Guid {
    data1: 0x55df_ea2f,
    data2: 0xbc56,
    data3: 0x4982,
    data4: [0x8a, 0x45, 0x03, 0x01, 0xbe, 0x46, 0xc4, 0x13],
};

pub const IID_IND2_QUEUE_PAIR: Guid = Guid {
    data1: 0xeef2_f332,
    data2: 0xb75d,
    data3: 0x4063,
    data4: [0xbc, 0xe3, 0x3a, 0x0b, 0xad, 0x2d, 0x02, 0xce],
};

pub const IID_IND2_CONNECTOR: Guid = Guid {
    data1: 0x7dd6_15c4,
    data2: 0x6b4c,
    data3: 0x4866,
    data4: [0x95, 0x0c, 0xf3, 0xb1, 0xd2, 0x5a, 0x53, 0x02],
};

pub const IID_IND2_LISTENER: Guid = Guid {
    data1: 0x65d2_3d83,
    data2: 0x3a57,
    data3: 0x4e02,
    data4: [0x86, 0xa4, 0x35, 0x01, 0x65, 0xc2, 0xd1, 0x30],
};

pub const IID_IND2_ADAPTER: Guid = Guid {
    data1: 0xd89c_798c,
    data2: 0x4823,
    data3: 0x4d69,
    data4: [0x84, 0x6c, 0xdf, 0xdc, 0xcf, 0xf9, 0xe5, 0xf3],
};

pub const IID_IND2_PROVIDER: Guid = Guid {
    data1: 0x49ea_e6c1,
    data2: 0x76c4,
    data3: 0x46d0,
    data4: [0x80, 0x03, 0x5c, 0x2e, 0xaa, 0x2c, 0x9a, 0x8e],
};

#[repr(C)]
#[derive(Clone, Copy)]
struct Overlapped {
    internal: usize,
    internal_high: usize,
    offset: u32,
    offset_high: u32,
    h_event: *mut c_void,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct SockAddrIn {
    sin_family: u16,
    sin_port: u16,
    sin_addr: u32,
    sin_zero: [u8; 8],
}

#[repr(C)]
struct SocketAddress {
    lp_sockaddr: *mut SockAddrIn,
    i_sockaddr_length: i32,
}

#[repr(C)]
struct SocketAddressList {
    i_address_count: i32,
    address: [SocketAddress; 1],
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct Nd2AdapterInfo {
    pub info_version: u32,
    pub vendor_id: u16,
    pub device_id: u16,
    pub adapter_id: u64,
    pub max_registration_size: usize,
    pub max_window_size: usize,
    pub max_initiator_sge: u32,
    pub max_receive_sge: u32,
    pub max_read_sge: u32,
    pub max_transfer_length: u32,
    pub max_inline_data_size: u32,
    pub max_inbound_read_limit: u32,
    pub max_outbound_read_limit: u32,
    pub max_receive_queue_depth: u32,
    pub max_initiator_queue_depth: u32,
    pub max_shared_receive_queue_depth: u32,
    pub max_completion_queue_depth: u32,
    pub inline_request_threshold: u32,
    pub large_request_threshold: u32,
    pub max_caller_data: u32,
    pub max_callee_data: u32,
    pub adapter_flags: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Nd2Sge {
    pub buffer: *mut c_void,
    pub buffer_length: u32,
    pub memory_region_token: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct Nd2Result {
    pub status: i32,
    pub bytes_transferred: u32,
    pub queue_pair_context: *mut c_void,
    pub request_context: *mut c_void,
    pub request_type: u32,
}

impl Default for Nd2Result {
    fn default() -> Self {
        Self {
            status: 0,
            bytes_transferred: 0,
            queue_pair_context: std::ptr::null_mut(),
            request_context: std::ptr::null_mut(),
            request_type: 0,
        }
    }
}

#[repr(C)]
struct ComObject {
    vtable: *const c_void,
}

#[repr(C)]
struct IUnknownVtbl {
    query_interface: unsafe extern "system" fn(*mut c_void, *const Guid, *mut *mut c_void) -> i32,
    add_ref: unsafe extern "system" fn(*mut c_void) -> u32,
    release: unsafe extern "system" fn(*mut c_void) -> u32,
}

#[repr(C)]
struct IClassFactoryVtbl {
    base: IUnknownVtbl,
    create_instance:
        unsafe extern "system" fn(*mut c_void, *mut c_void, *const Guid, *mut *mut c_void) -> i32,
    lock_server: unsafe extern "system" fn(*mut c_void, i32) -> i32,
}

#[repr(C)]
struct IND2OverlappedVtbl {
    base: IUnknownVtbl,
    cancel_overlapped_requests: unsafe extern "system" fn(*mut c_void) -> i32,
    get_overlapped_result: unsafe extern "system" fn(*mut c_void, *mut Overlapped, i32) -> i32,
}

#[repr(C)]
struct IND2ProviderVtbl {
    base: IUnknownVtbl,
    query_address_list: unsafe extern "system" fn(*mut c_void, *mut c_void, *mut u32) -> i32,
    resolve_address: unsafe extern "system" fn(*mut c_void, *const c_void, u32, *mut u64) -> i32,
    open_adapter: unsafe extern "system" fn(*mut c_void, *const Guid, u64, *mut *mut c_void) -> i32,
}

#[repr(C)]
struct IND2AdapterVtbl {
    base: IUnknownVtbl,
    create_overlapped_file: unsafe extern "system" fn(*mut c_void, *mut *mut c_void) -> i32,
    query: unsafe extern "system" fn(*mut c_void, *mut Nd2AdapterInfo, *mut u32) -> i32,
    query_address_list: unsafe extern "system" fn(*mut c_void, *mut c_void, *mut u32) -> i32,
    create_completion_queue: unsafe extern "system" fn(
        *mut c_void,
        *const Guid,
        *mut c_void,
        u32,
        u16,
        usize,
        *mut *mut c_void,
    ) -> i32,
    create_memory_region:
        unsafe extern "system" fn(*mut c_void, *const Guid, *mut c_void, *mut *mut c_void) -> i32,
    create_memory_window:
        unsafe extern "system" fn(*mut c_void, *const Guid, *mut *mut c_void) -> i32,
    create_shared_receive_queue: unsafe extern "system" fn(
        *mut c_void,
        *const Guid,
        *mut c_void,
        u32,
        u32,
        u32,
        u16,
        usize,
        *mut *mut c_void,
    ) -> i32,
    create_queue_pair: unsafe extern "system" fn(
        *mut c_void,
        *const Guid,
        *mut c_void,
        *mut c_void,
        *mut c_void,
        u32,
        u32,
        u32,
        u32,
        u32,
        *mut *mut c_void,
    ) -> i32,
    create_queue_pair_with_srq: unsafe extern "system" fn(
        *mut c_void,
        *const Guid,
        *mut c_void,
        *mut c_void,
        *mut c_void,
        *mut c_void,
        u32,
        u32,
        u32,
        *mut *mut c_void,
    ) -> i32,
    create_connector:
        unsafe extern "system" fn(*mut c_void, *const Guid, *mut c_void, *mut *mut c_void) -> i32,
    create_listener:
        unsafe extern "system" fn(*mut c_void, *const Guid, *mut c_void, *mut *mut c_void) -> i32,
}

#[repr(C)]
struct IND2CompletionQueueVtbl {
    base: IND2OverlappedVtbl,
    get_notify_affinity: unsafe extern "system" fn(*mut c_void, *mut u16, *mut usize) -> i32,
    resize: unsafe extern "system" fn(*mut c_void, u32) -> i32,
    notify: unsafe extern "system" fn(*mut c_void, u32, *mut Overlapped) -> i32,
    get_results: unsafe extern "system" fn(*mut c_void, *mut Nd2Result, u32) -> u32,
}

#[repr(C)]
struct IND2MemoryRegionVtbl {
    base: IND2OverlappedVtbl,
    register:
        unsafe extern "system" fn(*mut c_void, *const c_void, usize, u32, *mut Overlapped) -> i32,
    deregister: unsafe extern "system" fn(*mut c_void, *mut Overlapped) -> i32,
    get_local_token: unsafe extern "system" fn(*mut c_void) -> u32,
    get_remote_token: unsafe extern "system" fn(*mut c_void) -> u32,
}

#[repr(C)]
struct IND2QueuePairVtbl {
    base: IUnknownVtbl,
    flush: unsafe extern "system" fn(*mut c_void) -> i32,
    send: unsafe extern "system" fn(*mut c_void, *mut c_void, *const Nd2Sge, u32, u32) -> i32,
    receive: unsafe extern "system" fn(*mut c_void, *mut c_void, *const Nd2Sge, u32) -> i32,
    bind: unsafe extern "system" fn(
        *mut c_void,
        *mut c_void,
        *mut c_void,
        *mut c_void,
        *const c_void,
        usize,
        u32,
    ) -> i32,
    invalidate: unsafe extern "system" fn(*mut c_void, *mut c_void, *mut c_void, u32) -> i32,
    read: unsafe extern "system" fn(
        *mut c_void,
        *mut c_void,
        *const Nd2Sge,
        u32,
        u64,
        u32,
        u32,
    ) -> i32,
    write: unsafe extern "system" fn(
        *mut c_void,
        *mut c_void,
        *const Nd2Sge,
        u32,
        u64,
        u32,
        u32,
    ) -> i32,
}

#[repr(C)]
struct IND2ConnectorVtbl {
    base: IND2OverlappedVtbl,
    bind: unsafe extern "system" fn(*mut c_void, *const c_void, u32) -> i32,
    connect: unsafe extern "system" fn(
        *mut c_void,
        *mut c_void,
        *const c_void,
        u32,
        u32,
        u32,
        *const c_void,
        u32,
        *mut Overlapped,
    ) -> i32,
    complete_connect: unsafe extern "system" fn(*mut c_void, *mut Overlapped) -> i32,
    accept: unsafe extern "system" fn(
        *mut c_void,
        *mut c_void,
        u32,
        u32,
        *const c_void,
        u32,
        *mut Overlapped,
    ) -> i32,
    reject: unsafe extern "system" fn(*mut c_void, *const c_void, u32) -> i32,
    get_read_limits: unsafe extern "system" fn(*mut c_void, *mut u32, *mut u32) -> i32,
    get_private_data: unsafe extern "system" fn(*mut c_void, *mut c_void, *mut u32) -> i32,
    get_local_address: unsafe extern "system" fn(*mut c_void, *mut c_void, *mut u32) -> i32,
    get_peer_address: unsafe extern "system" fn(*mut c_void, *mut c_void, *mut u32) -> i32,
    notify_disconnect: unsafe extern "system" fn(*mut c_void, *mut Overlapped) -> i32,
    disconnect: unsafe extern "system" fn(*mut c_void, *mut Overlapped) -> i32,
}

#[repr(C)]
struct IND2ListenerVtbl {
    base: IND2OverlappedVtbl,
    bind: unsafe extern "system" fn(*mut c_void, *const c_void, u32) -> i32,
    listen: unsafe extern "system" fn(*mut c_void, u32) -> i32,
    get_local_address: unsafe extern "system" fn(*mut c_void, *mut c_void, *mut u32) -> i32,
    get_connection_request:
        unsafe extern "system" fn(*mut c_void, *mut c_void, *mut Overlapped) -> i32,
}

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateEventW(
        lp_event_attributes: *mut c_void,
        b_manual_reset: i32,
        b_initial_state: i32,
        lp_name: *const u16,
    ) -> *mut c_void;
    fn WaitForSingleObject(h_handle: *mut c_void, dw_milliseconds: u32) -> u32;
    fn ResetEvent(h_event: *mut c_void) -> i32;
    fn CloseHandle(h_object: *mut c_void) -> i32;
    fn LoadLibraryW(lp_lib_file_name: *const u16) -> *mut c_void;
    fn GetProcAddress(h_module: *mut c_void, lp_proc_name: *const i8) -> *mut c_void;
    fn FreeLibrary(h_lib_module: *mut c_void) -> i32;
}

struct WinLibrary(NonNull<c_void>);

// SAFETY: HMODULE is process-global and thread-safe for symbol lookup and FreeLibrary on Drop.
unsafe impl Send for WinLibrary {}

impl WinLibrary {
    fn load(path: &std::ffi::OsStr) -> Result<Self> {
        let wide: Vec<u16> = path.encode_wide().chain(std::iter::once(0)).collect();
        // SAFETY: `wide` is NUL-terminated UTF-16 for the duration of `LoadLibraryW`.
        let handle = unsafe { LoadLibraryW(wide.as_ptr()) };
        NonNull::new(handle)
            .map(Self)
            .ok_or_else(|| std::io::Error::last_os_error().into())
    }

    fn get_symbol(&self, name: &std::ffi::CStr) -> Result<*mut c_void> {
        // SAFETY: `self.0` is a live HMODULE and `name` is NUL-terminated.
        let addr = unsafe { GetProcAddress(self.0.as_ptr(), name.as_ptr()) };
        if addr.is_null() {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(addr)
    }
}

impl Drop for WinLibrary {
    fn drop(&mut self) {
        // SAFETY: `self.0` is an owned HMODULE returned by `LoadLibraryW`.
        unsafe {
            FreeLibrary(self.0.as_ptr());
        }
    }
}

/// Parsed NetworkDirect endpoint address (`nd://<ip>:<port>` or `<ip>:<port>`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NdEndpoint {
    pub addr: SocketAddr,
}

impl NdEndpoint {
    pub fn parse(spec: &str) -> Result<Self> {
        let trimmed = spec.trim();
        let addr_part = trimmed.strip_prefix("nd://").unwrap_or(trimmed);
        let addr: SocketAddr = addr_part
            .parse()
            .map_err(|_| Error::Config(format!("invalid ND endpoint {spec:?}")))?;
        if addr.port() == 0 {
            return Err(Error::Config(format!(
                "ND endpoint {spec:?} requires a nonzero port"
            )));
        }
        Ok(Self { addr })
    }

    pub fn ipv4_sockaddr(&self) -> Result<SockAddrV4Raw> {
        match self.addr {
            SocketAddr::V4(v4) => Ok(SockAddrV4Raw::from_v4(v4)),
            SocketAddr::V6(_) => Err(Error::Config(
                "microsoft/windows-usb4-rdma ndprov.dll supports IPv4 USB4 P2P addresses only"
                    .into(),
            )),
        }
    }
}

#[derive(Clone, Copy)]
pub struct SockAddrV4Raw {
    raw: SockAddrIn,
}

impl SockAddrV4Raw {
    fn from_v4(v4: SocketAddrV4) -> Self {
        Self {
            raw: SockAddrIn {
                sin_family: AF_INET,
                sin_port: v4.port().to_be(),
                sin_addr: u32::from_ne_bytes(v4.ip().octets()),
                sin_zero: [0; 8],
            },
        }
    }

    fn with_port(&self, port: u16) -> Self {
        let mut copy = *self;
        copy.raw.sin_port = port.to_be();
        copy
    }
}

struct ComPtr(NonNull<c_void>);

// SAFETY: NDv2 COM objects wrapped by `NdLink` are owned exclusively by one `StreamTransport`
// instance and released once on drop.
unsafe impl Send for ComPtr {}

impl ComPtr {
    unsafe fn vtbl<T>(&self) -> &T {
        let obj = self.0.as_ptr().cast::<ComObject>();
        // SAFETY: caller guarantees `self.0` points to a live COM interface whose vtable starts with `T`.
        unsafe { &*((*obj).vtable.cast::<T>()) }
    }

    fn as_raw(&self) -> *mut c_void {
        self.0.as_ptr()
    }
}

impl Drop for ComPtr {
    fn drop(&mut self) {
        // SAFETY: every COM interface inherits `IUnknown` with `Release` as its 3rd vtable slot.
        unsafe {
            let vtbl = self.vtbl::<IUnknownVtbl>();
            (vtbl.release)(self.0.as_ptr());
        }
    }
}

struct WinHandle(NonNull<c_void>);

// SAFETY: Win32 overlapped/event handles are OS kernel handles safe to transfer across threads.
unsafe impl Send for WinHandle {}

impl WinHandle {
    fn new_manual_event() -> Result<Self> {
        // SAFETY: null security attributes and null name create an unnamed manual-reset event.
        let raw = unsafe { CreateEventW(std::ptr::null_mut(), 1, 0, std::ptr::null()) };
        NonNull::new(raw)
            .map(Self)
            .ok_or_else(|| std::io::Error::last_os_error().into())
    }

    fn from_raw(raw: *mut c_void) -> Result<Self> {
        NonNull::new(raw)
            .map(Self)
            .ok_or(Error::Protocol("null Win32 handle"))
    }

    fn as_raw(&self) -> *mut c_void {
        self.0.as_ptr()
    }
}

impl Drop for WinHandle {
    fn drop(&mut self) {
        // SAFETY: `self.0` is an owned Win32 handle created or returned to this wrapper.
        unsafe {
            CloseHandle(self.0.as_ptr());
        }
    }
}

fn check_hr(op: &str, hr: i32) -> Result<()> {
    if hr >= 0 {
        Ok(())
    } else {
        Err(Error::Config(format!(
            "{op} failed: HRESULT 0x{:08x}",
            hr as u32
        )))
    }
}

unsafe fn wait_overlapped(
    ov_obj: &ComPtr,
    event: &WinHandle,
    op: &str,
    hr: i32,
    timeout: Duration,
) -> Result<()> {
    if hr == ND_SUCCESS {
        return Ok(());
    }
    if hr != ND_PENDING {
        return check_hr(op, hr);
    }
    let ms = timeout.as_millis().clamp(1, u32::MAX as u128) as u32;
    // SAFETY: `event.as_raw()` is a live Win32 event handle.
    let wait = unsafe { WaitForSingleObject(event.as_raw(), ms) };
    if wait != WAIT_OBJECT_0 {
        // SAFETY: `ov_obj` implements `IND2Overlapped`.
        unsafe {
            let vtbl = ov_obj.vtbl::<IND2OverlappedVtbl>();
            (vtbl.cancel_overlapped_requests)(ov_obj.as_raw());
        }
        return Err(Error::Timeout);
    }
    Ok(())
}

type DllGetClassObjectFn =
    unsafe extern "system" fn(*const Guid, *const Guid, *mut *mut c_void) -> i32;

/// Loaded `ndprov.dll` COM provider (`IND2Provider`).
pub struct NdProvider {
    provider: ComPtr,
    _library: WinLibrary,
}

impl NdProvider {
    pub fn load(dll_override: Option<&Path>) -> Result<Self> {
        let env_path = std::env::var_os("USB4_ND_PROVIDER_DLL");
        let candidate = dll_override
            .map(|p| p.as_os_str().to_os_string())
            .or(env_path)
            .unwrap_or_else(|| "ndprov.dll".into());

        let library = WinLibrary::load(&candidate).map_err(|err| {
            Error::Config(format!(
                "failed to load NetworkDirect provider {}: {err}",
                Path::new(&candidate).display()
            ))
        })?;

        let sym = library
            .get_symbol(c"DllGetClassObject")
            .map_err(|err| Error::Config(format!("ndprov missing DllGetClassObject: {err}")))?;
        // SAFETY: `DllGetClassObject` is exported by `ndprov.def` with standard COM `extern "system"` ABI.
        let get_class_object: DllGetClassObjectFn = unsafe { std::mem::transmute(sym) };

        let mut factory_raw: *mut c_void = std::ptr::null_mut();
        // SAFETY: `CLSID_ND_USB4_PROVIDER` and `IID_ICLASS_FACTORY` are valid static GUIDs.
        let hr = unsafe {
            get_class_object(
                &CLSID_ND_USB4_PROVIDER,
                &IID_ICLASS_FACTORY,
                &mut factory_raw,
            )
        };
        check_hr("DllGetClassObject(CLSID_NdUsb4Provider)", hr)?;
        let factory = ComPtr(
            NonNull::new(factory_raw)
                .ok_or_else(|| Error::Config("DllGetClassObject returned null factory".into()))?,
        );

        let mut provider_raw: *mut c_void = std::ptr::null_mut();
        // SAFETY: `factory` is a live `IClassFactory` pointer.
        let hr = unsafe {
            let vtbl = factory.vtbl::<IClassFactoryVtbl>();
            (vtbl.create_instance)(
                factory.as_raw(),
                std::ptr::null_mut(),
                &IID_IND2_PROVIDER,
                &mut provider_raw,
            )
        };
        check_hr("IClassFactory::CreateInstance(IND2Provider)", hr)?;
        let provider =
            ComPtr(NonNull::new(provider_raw).ok_or_else(|| {
                Error::Config("CreateInstance returned null IND2Provider".into())
            })?);
        Ok(Self {
            provider,
            _library: library,
        })
    }

    pub fn query_address_list(&self) -> Result<Vec<IpAddr>> {
        let mut bytes: u32 = 0;
        // SAFETY: probing required buffer size with null output pointer per NDv2 contract.
        let hr = unsafe {
            let vtbl = self.provider.vtbl::<IND2ProviderVtbl>();
            (vtbl.query_address_list)(self.provider.as_raw(), std::ptr::null_mut(), &mut bytes)
        };
        if bytes == 0 {
            check_hr("IND2Provider::QueryAddressList(size)", hr)?;
            return Ok(Vec::new());
        }
        let mut buf = vec![0u64; (bytes as usize).div_ceil(8)];
        // SAFETY: `buf` is at least `bytes` bytes long and 8-byte aligned for `SOCKET_ADDRESS_LIST`.
        let hr = unsafe {
            let vtbl = self.provider.vtbl::<IND2ProviderVtbl>();
            (vtbl.query_address_list)(self.provider.as_raw(), buf.as_mut_ptr().cast(), &mut bytes)
        };
        check_hr("IND2Provider::QueryAddressList", hr)?;
        // SAFETY: `buf` is at least `bytes` bytes long and 8-byte aligned for `SOCKET_ADDRESS_LIST`.
        let list = unsafe { &*(buf.as_ptr().cast::<SocketAddressList>()) };
        let count = list.i_address_count.max(0) as usize;
        let mut out = Vec::with_capacity(count);
        // SAFETY: provider populated `count` `SOCKET_ADDRESS` entries within `buf`.
        let entries = unsafe { std::slice::from_raw_parts(list.address.as_ptr(), count) };
        for entry in entries {
            if !entry.lp_sockaddr.is_null()
                && entry.i_sockaddr_length >= std::mem::size_of::<SockAddrIn>() as i32
            {
                // SAFETY: `lp_sockaddr` points into `buf` to a valid `SockAddrIn`.
                let sa = unsafe { &*entry.lp_sockaddr };
                if sa.sin_family == AF_INET {
                    let ip = Ipv4Addr::from(sa.sin_addr.to_ne_bytes());
                    out.push(IpAddr::V4(ip));
                }
            }
        }
        Ok(out)
    }

    fn resolve_and_open_adapter(&self, local: SockAddrV4Raw) -> Result<ComPtr> {
        let mut adapter_id: u64 = 0;
        // SAFETY: `local.raw` is a valid initialized `sockaddr_in`.
        let hr = unsafe {
            let vtbl = self.provider.vtbl::<IND2ProviderVtbl>();
            (vtbl.resolve_address)(
                self.provider.as_raw(),
                (&local.raw as *const SockAddrIn).cast(),
                std::mem::size_of::<SockAddrIn>() as u32,
                &mut adapter_id,
            )
        };
        check_hr("IND2Provider::ResolveAddress", hr)?;

        let mut adapter_raw: *mut c_void = std::ptr::null_mut();
        // SAFETY: `adapter_id` was returned by `ResolveAddress`.
        let hr = unsafe {
            let vtbl = self.provider.vtbl::<IND2ProviderVtbl>();
            (vtbl.open_adapter)(
                self.provider.as_raw(),
                &IID_IND2_ADAPTER,
                adapter_id,
                &mut adapter_raw,
            )
        };
        check_hr("IND2Provider::OpenAdapter", hr)?;
        Ok(ComPtr(NonNull::new(adapter_raw).ok_or_else(|| {
            Error::Config("OpenAdapter returned null IND2Adapter".into())
        })?))
    }
}

#[derive(Clone, Copy)]
struct PendingCompletion {
    status: i32,
    bytes_transferred: u32,
    tag: usize,
    request_type: u32,
}

/// `StreamTransport` implemented over `IND2QueuePair::Send` / `Receive`.
///
/// Field drop order matters: COM objects are released from leaf (`qp`, `connector`,
/// `listener`, `tx_mr`, `rx_mr`, `cq`) back to root (`adapter`, `provider`), then `_tx_slab`/`_rx_slab`.
pub struct NdLink {
    caps: LinkCapabilities,
    slot_stride: usize,
    tx_cap: usize,
    rx_cap: usize,
    tx_token: u32,
    rx_token: u32,
    tx_free: VecDeque<usize>,
    tx_inflight: Vec<Option<(u64, usize)>>,
    pending_results: VecDeque<PendingCompletion>,
    next_id: u64,
    closed: bool,
    pool: PacketPool,
    // Ordered for Drop:
    qp: ComPtr,
    connector: ComPtr,
    _listener: Option<ComPtr>,
    _tx_mr: ComPtr,
    _rx_mr: ComPtr,
    cq: ComPtr,
    _ov_file: WinHandle,
    _adapter: ComPtr,
    _provider: NdProvider,
    tx_slab: AlignedRegion,
    rx_slab: AlignedRegion,
}

impl NdLink {
    pub fn connect(
        local: &NdEndpoint,
        peer: &NdEndpoint,
        listen: bool,
        caps: LinkCapabilities,
        timeout: Duration,
        queue_depth: usize,
    ) -> Result<Self> {
        let tx_cap = queue_depth.max(32);
        let rx_cap = (queue_depth * 2).max(64);
        let page = page_size()?;
        let slot_stride = MAX_FRAME.div_ceil(page) * page;
        if slot_stride * tx_cap == 0 || slot_stride * rx_cap == 0 {
            return Err(Error::Config("invalid slab capacity".into()));
        }

        let local_sa = local.ipv4_sockaddr()?;
        let peer_sa = peer.ipv4_sockaddr()?;
        let provider = NdProvider::load(None)?;
        let adapter = provider.resolve_and_open_adapter(local_sa)?;

        let mut info = Nd2AdapterInfo {
            info_version: ND_VERSION_2,
            ..Default::default()
        };
        let mut info_len = std::mem::size_of::<Nd2AdapterInfo>() as u32;
        // SAFETY: `adapter` is a live `IND2Adapter`; `info` matches `ND2_ADAPTER_INFO`.
        let hr = unsafe {
            let vtbl = adapter.vtbl::<IND2AdapterVtbl>();
            (vtbl.query)(adapter.as_raw(), &mut info, &mut info_len)
        };
        check_hr("IND2Adapter::Query", hr)?;
        if info.max_receive_sge == 0 || info.max_initiator_sge == 0 {
            return Err(Error::Config(
                "ND2 adapter reports zero SGE capacity".into(),
            ));
        }

        let mut ov_raw: *mut c_void = std::ptr::null_mut();
        // SAFETY: `adapter` is live and `ov_raw` receives an owned overlapped HANDLE.
        let hr = unsafe {
            let vtbl = adapter.vtbl::<IND2AdapterVtbl>();
            (vtbl.create_overlapped_file)(adapter.as_raw(), &mut ov_raw)
        };
        check_hr("IND2Adapter::CreateOverlappedFile", hr)?;
        let ov_file = WinHandle::from_raw(ov_raw)?;

        let cq_depth = (tx_cap + rx_cap) as u32;
        let mut cq_raw: *mut c_void = std::ptr::null_mut();
        // SAFETY: `adapter` and `ov_file` are live; creating CQ with depth `cq_depth`.
        let hr = unsafe {
            let vtbl = adapter.vtbl::<IND2AdapterVtbl>();
            (vtbl.create_completion_queue)(
                adapter.as_raw(),
                &IID_IND2_COMPLETION_QUEUE,
                ov_file.as_raw(),
                cq_depth,
                0,
                0,
                &mut cq_raw,
            )
        };
        check_hr("IND2Adapter::CreateCompletionQueue", hr)?;
        let cq = ComPtr(NonNull::new(cq_raw).ok_or(Error::Exhausted)?);

        let mut tx_slab = AlignedRegion::new(tx_cap * slot_stride)?;
        let mut rx_slab = AlignedRegion::new(rx_cap * slot_stride)?;

        let tx_mr = register_slab(&adapter, &ov_file, &mut tx_slab, timeout)?;
        let rx_mr = register_slab(&adapter, &ov_file, &mut rx_slab, timeout)?;

        // SAFETY: `tx_mr` and `rx_mr` are live registered `IND2MemoryRegion` objects.
        let tx_token =
            unsafe { (tx_mr.vtbl::<IND2MemoryRegionVtbl>().get_local_token)(tx_mr.as_raw()) };
        // SAFETY: `rx_mr` is live and registered.
        let rx_token =
            unsafe { (rx_mr.vtbl::<IND2MemoryRegionVtbl>().get_local_token)(rx_mr.as_raw()) };

        let mut qp_raw: *mut c_void = std::ptr::null_mut();
        // SAFETY: `adapter` and `cq` are live COM objects; `nSge = 1`, `inline = 0`.
        let hr = unsafe {
            let vtbl = adapter.vtbl::<IND2AdapterVtbl>();
            (vtbl.create_queue_pair)(
                adapter.as_raw(),
                &IID_IND2_QUEUE_PAIR,
                cq.as_raw(),
                cq.as_raw(),
                std::ptr::null_mut(),
                rx_cap as u32,
                tx_cap as u32,
                1,
                1,
                0,
                &mut qp_raw,
            )
        };
        check_hr("IND2Adapter::CreateQueuePair", hr)?;
        let qp = ComPtr(NonNull::new(qp_raw).ok_or(Error::Exhausted)?);

        let mut conn_raw: *mut c_void = std::ptr::null_mut();
        // SAFETY: `adapter` and `ov_file` are live.
        let hr = unsafe {
            let vtbl = adapter.vtbl::<IND2AdapterVtbl>();
            (vtbl.create_connector)(
                adapter.as_raw(),
                &IID_IND2_CONNECTOR,
                ov_file.as_raw(),
                &mut conn_raw,
            )
        };
        check_hr("IND2Adapter::CreateConnector", hr)?;
        let connector = ComPtr(NonNull::new(conn_raw).ok_or(Error::Exhausted)?);

        let ev = WinHandle::new_manual_event()?;
        let mut ov = Overlapped {
            internal: 0,
            internal_high: 0,
            offset: 0,
            offset_high: 0,
            h_event: ev.as_raw(),
        };

        let listener = if listen {
            let mut list_raw: *mut c_void = std::ptr::null_mut();
            // SAFETY: `adapter` and `ov_file` are live.
            let hr = unsafe {
                let vtbl = adapter.vtbl::<IND2AdapterVtbl>();
                (vtbl.create_listener)(
                    adapter.as_raw(),
                    &IID_IND2_LISTENER,
                    ov_file.as_raw(),
                    &mut list_raw,
                )
            };
            check_hr("IND2Adapter::CreateListener", hr)?;
            let list = ComPtr(NonNull::new(list_raw).ok_or(Error::Exhausted)?);
            // SAFETY: `list` is live `IND2Listener`; `local_sa.raw` is a valid `sockaddr_in`.
            let hr = unsafe {
                let vtbl = list.vtbl::<IND2ListenerVtbl>();
                (vtbl.bind)(
                    list.as_raw(),
                    (&local_sa.raw as *const SockAddrIn).cast(),
                    std::mem::size_of::<SockAddrIn>() as u32,
                )
            };
            check_hr("IND2Listener::Bind", hr)?;
            // SAFETY: `list` is bound and live.
            let hr = unsafe { (list.vtbl::<IND2ListenerVtbl>().listen)(list.as_raw(), 4) };
            check_hr("IND2Listener::Listen", hr)?;

            // SAFETY: `ev` is a live Win32 manual-reset event.
            unsafe { ResetEvent(ev.as_raw()) };
            // SAFETY: `list`, `connector`, and `ov` are live for the wait duration.
            let hr = unsafe {
                (list.vtbl::<IND2ListenerVtbl>().get_connection_request)(
                    list.as_raw(),
                    connector.as_raw(),
                    &mut ov,
                )
            };
            // SAFETY: `list` is an `IND2Listener` inheriting `IND2Overlapped`.
            unsafe {
                wait_overlapped(
                    &list,
                    &ev,
                    "IND2Listener::GetConnectionRequest",
                    hr,
                    timeout,
                )?
            };
            // SAFETY: overlapped completed; check final status.
            let hr = unsafe {
                (list.vtbl::<IND2OverlappedVtbl>().get_overlapped_result)(list.as_raw(), &mut ov, 1)
            };
            check_hr("IND2Listener::GetConnectionRequest(result)", hr)?;

            // Pre-post all receive buffers before accepting the connection.
            for slot in 0..rx_cap {
                post_rx_slot(&qp, &mut rx_slab, slot, slot_stride, rx_token)?;
            }

            // SAFETY: `ev` is live.
            unsafe { ResetEvent(ev.as_raw()) };
            // SAFETY: `connector`, `qp`, and `ov` are live.
            let hr = unsafe {
                (connector.vtbl::<IND2ConnectorVtbl>().accept)(
                    connector.as_raw(),
                    qp.as_raw(),
                    0,
                    0,
                    std::ptr::null(),
                    0,
                    &mut ov,
                )
            };
            // SAFETY: `connector` implements `IND2Overlapped`.
            unsafe { wait_overlapped(&connector, &ev, "IND2Connector::Accept", hr, timeout)? };
            // SAFETY: retrieve Accept completion status.
            let hr = unsafe {
                (connector.vtbl::<IND2OverlappedVtbl>().get_overlapped_result)(
                    connector.as_raw(),
                    &mut ov,
                    1,
                )
            };
            check_hr("IND2Connector::Accept(result)", hr)?;
            Some(list)
        } else {
            let bind_sa = local_sa.with_port(0);
            // SAFETY: `connector` is live `IND2Connector`.
            let hr = unsafe {
                (connector.vtbl::<IND2ConnectorVtbl>().bind)(
                    connector.as_raw(),
                    (&bind_sa.raw as *const SockAddrIn).cast(),
                    std::mem::size_of::<SockAddrIn>() as u32,
                )
            };
            check_hr("IND2Connector::Bind", hr)?;

            for slot in 0..rx_cap {
                post_rx_slot(&qp, &mut rx_slab, slot, slot_stride, rx_token)?;
            }

            let deadline = Instant::now() + timeout;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(Error::Timeout);
                }
                // SAFETY: `ev` is live.
                unsafe { ResetEvent(ev.as_raw()) };
                // SAFETY: `connector`, `qp`, `peer_sa`, and `ov` are live.
                let hr = unsafe {
                    (connector.vtbl::<IND2ConnectorVtbl>().connect)(
                        connector.as_raw(),
                        qp.as_raw(),
                        (&peer_sa.raw as *const SockAddrIn).cast(),
                        std::mem::size_of::<SockAddrIn>() as u32,
                        0,
                        0,
                        std::ptr::null(),
                        0,
                        &mut ov,
                    )
                };
                // SAFETY: `connector` implements `IND2Overlapped`.
                unsafe {
                    wait_overlapped(&connector, &ev, "IND2Connector::Connect", hr, remaining)?
                };
                // SAFETY: retrieve Connect result.
                let res = unsafe {
                    (connector.vtbl::<IND2OverlappedVtbl>().get_overlapped_result)(
                        connector.as_raw(),
                        &mut ov,
                        1,
                    )
                };
                if res >= 0 {
                    break;
                }
                if Instant::now() >= deadline {
                    return check_hr("IND2Connector::Connect(result)", res)
                        .map(|()| unreachable!());
                }
                std::thread::sleep(Duration::from_millis(50));
            }

            // SAFETY: `ev` is live.
            unsafe { ResetEvent(ev.as_raw()) };
            // SAFETY: `connector` and `ov` are live.
            let hr = unsafe {
                (connector.vtbl::<IND2ConnectorVtbl>().complete_connect)(
                    connector.as_raw(),
                    &mut ov,
                )
            };
            // SAFETY: `connector` implements `IND2Overlapped`.
            unsafe {
                wait_overlapped(
                    &connector,
                    &ev,
                    "IND2Connector::CompleteConnect",
                    hr,
                    timeout,
                )?
            };
            // SAFETY: retrieve CompleteConnect result.
            let hr = unsafe {
                (connector.vtbl::<IND2OverlappedVtbl>().get_overlapped_result)(
                    connector.as_raw(),
                    &mut ov,
                    1,
                )
            };
            check_hr("IND2Connector::CompleteConnect(result)", hr)?;
            None
        };

        let tx_free = (0..tx_cap).collect();
        let tx_inflight = vec![None; tx_cap];
        Ok(Self {
            caps,
            slot_stride,
            tx_cap,
            rx_cap,
            tx_token,
            rx_token,
            tx_free,
            tx_inflight,
            pending_results: VecDeque::with_capacity(16),
            next_id: 1,
            closed: false,
            pool: PacketPool::new(rx_cap * 2),
            qp,
            connector,
            _listener: listener,
            _tx_mr: tx_mr,
            _rx_mr: rx_mr,
            cq,
            _ov_file: ov_file,
            _adapter: adapter,
            _provider: provider,
            tx_slab,
            rx_slab,
        })
    }

    fn slot_mut(slab: &mut AlignedRegion, slot: usize, stride: usize) -> &mut [u8] {
        let start = slot * stride;
        &mut slab.as_mut_slice()[start..start + MAX_FRAME]
    }

    fn refill_results(&mut self) {
        if !self.pending_results.is_empty() {
            return;
        }
        let mut batch = [Nd2Result::default(); 16];
        // SAFETY: `self.cq` is a live `IND2CompletionQueue`; `batch` holds 16 writable entries.
        let n = unsafe {
            (self.cq.vtbl::<IND2CompletionQueueVtbl>().get_results)(
                self.cq.as_raw(),
                batch.as_mut_ptr(),
                batch.len() as u32,
            )
        };
        for item in batch.iter().take((n as usize).min(batch.len())) {
            self.pending_results.push_back(PendingCompletion {
                status: item.status,
                bytes_transferred: item.bytes_transferred,
                tag: item.request_context as usize,
                request_type: item.request_type,
            });
        }
    }

    fn poll_inner(&mut self, on_rx: Option<RxCallback<'_>>) -> Result<FastPoll> {
        if self.closed {
            return Ok(FastPoll::None);
        }
        self.refill_results();
        let Some(res) = self.pending_results.pop_front() else {
            return Ok(FastPoll::None);
        };
        if res.status != ND_SUCCESS {
            self.closed = true;
            if res.status == ND_CANCELED {
                return Ok(FastPoll::Event(Event::Closed));
            }
            return Err(Error::Protocol("ND2 completion failed"));
        }
        let tag = res.tag;
        if tag == 0 {
            self.closed = true;
            return Err(Error::Protocol("ND2 completion missing slot tag"));
        }
        let slot = tag - 1;
        match res.request_type {
            ND_REQUEST_TYPE_SEND => {
                let Some((id, bytes)) = self.tx_inflight.get_mut(slot).and_then(Option::take)
                else {
                    return Err(Error::Protocol("ND2 duplicate send completion"));
                };
                self.tx_free.push_back(slot);
                Ok(FastPoll::Event(Event::Sent(id, bytes)))
            }
            ND_REQUEST_TYPE_RECEIVE => {
                if slot >= self.rx_cap {
                    return Err(Error::Protocol("ND2 receive slot out of range"));
                }
                let n = res.bytes_transferred as usize;
                let result = {
                    let buf = Self::slot_mut(&mut self.rx_slab, slot, self.slot_stride);
                    if n < HEADER || n > buf.len() {
                        Err(Error::Protocol("ND2 receive frame length"))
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
                    &self.qp,
                    &mut self.rx_slab,
                    slot,
                    self.slot_stride,
                    self.rx_token,
                )?;
                result
            }
            _ => Err(Error::Protocol("unexpected ND2 completion type")),
        }
    }
}

fn register_slab(
    adapter: &ComPtr,
    ov_file: &WinHandle,
    slab: &mut AlignedRegion,
    timeout: Duration,
) -> Result<ComPtr> {
    let mut mr_raw: *mut c_void = std::ptr::null_mut();
    // SAFETY: `adapter` and `ov_file` are live.
    let hr = unsafe {
        let vtbl = adapter.vtbl::<IND2AdapterVtbl>();
        (vtbl.create_memory_region)(
            adapter.as_raw(),
            &IID_IND2_MEMORY_REGION,
            ov_file.as_raw(),
            &mut mr_raw,
        )
    };
    check_hr("IND2Adapter::CreateMemoryRegion", hr)?;
    let mr = ComPtr(NonNull::new(mr_raw).ok_or(Error::Exhausted)?);

    let ev = WinHandle::new_manual_event()?;
    let mut ov = Overlapped {
        internal: 0,
        internal_high: 0,
        offset: 0,
        offset_high: 0,
        h_event: ev.as_raw(),
    };
    let slice = slab.as_mut_slice();
    // SAFETY: `mr` is live; `slice` is page-aligned and remains owned by `NdLink`.
    let hr = unsafe {
        (mr.vtbl::<IND2MemoryRegionVtbl>().register)(
            mr.as_raw(),
            slice.as_ptr().cast(),
            slice.len(),
            ND_MR_FLAG_ALLOW_LOCAL_WRITE,
            &mut ov,
        )
    };
    // SAFETY: `mr` implements `IND2Overlapped`.
    unsafe { wait_overlapped(&mr, &ev, "IND2MemoryRegion::Register", hr, timeout)? };
    // SAFETY: retrieve MR registration result.
    let hr =
        unsafe { (mr.vtbl::<IND2OverlappedVtbl>().get_overlapped_result)(mr.as_raw(), &mut ov, 1) };
    check_hr("IND2MemoryRegion::Register(result)", hr)?;
    Ok(mr)
}

fn post_rx_slot(
    qp: &ComPtr,
    rx_slab: &mut AlignedRegion,
    slot: usize,
    stride: usize,
    rx_token: u32,
) -> Result<()> {
    let buf = NdLink::slot_mut(rx_slab, slot, stride);
    let sge = Nd2Sge {
        buffer: buf.as_mut_ptr().cast(),
        buffer_length: buf.len() as u32,
        memory_region_token: rx_token,
    };
    let tag = (slot + 1) as *mut c_void;
    // SAFETY: `qp` is live and `rx_slab` remains registered and pinned for the lifetime of `NdLink`.
    let hr = unsafe { (qp.vtbl::<IND2QueuePairVtbl>().receive)(qp.as_raw(), tag, &sge, 1) };
    check_hr("IND2QueuePair::Receive", hr)
}

impl StreamTransport for NdLink {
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
            let dst = Self::slot_mut(&mut self.tx_slab, slot, self.slot_stride);
            match packet.encode(dst) {
                Ok(n) => n,
                Err(e) => {
                    self.tx_free.push_front(slot);
                    return Err(e);
                }
            }
        };
        let id = self.next_id;
        self.next_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        let ptr = Self::slot_mut(&mut self.tx_slab, slot, self.slot_stride).as_mut_ptr();
        let sge = Nd2Sge {
            buffer: ptr.cast(),
            buffer_length: n as u32,
            memory_region_token: self.tx_token,
        };
        let tag = (slot + 1) as *mut c_void;
        self.tx_inflight[slot] = Some((id, n));
        // SAFETY: `self.qp` is live and `self.tx_slab` stays registered until `NdLink` drops.
        let hr = unsafe {
            (self.qp.vtbl::<IND2QueuePairVtbl>().send)(self.qp.as_raw(), tag, &sge, 1, 0)
        };
        if hr < 0 {
            self.tx_inflight[slot] = None;
            self.tx_free.push_front(slot);
            return check_hr("IND2QueuePair::Send", hr).map(|()| unreachable!());
        }
        Ok(Some(id))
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
            let dst = Self::slot_mut(&mut self.tx_slab, slot, self.slot_stride);
            match Packet::encode_with(header, dst, fill) {
                Ok(n) => n,
                Err(e) => {
                    self.tx_free.push_front(slot);
                    return Err(e);
                }
            }
        };
        let id = self.next_id;
        self.next_id = id.checked_add(1).ok_or(Error::Exhausted)?;
        let ptr = Self::slot_mut(&mut self.tx_slab, slot, self.slot_stride).as_mut_ptr();
        let sge = Nd2Sge {
            buffer: ptr.cast(),
            buffer_length: n as u32,
            memory_region_token: self.tx_token,
        };
        let tag = (slot + 1) as *mut c_void;
        self.tx_inflight[slot] = Some((id, n));
        // SAFETY: `self.qp` is live and `self.tx_slab` stays registered until `NdLink` drops.
        let hr = unsafe {
            (self.qp.vtbl::<IND2QueuePairVtbl>().send)(self.qp.as_raw(), tag, &sge, 1, 0)
        };
        if hr < 0 {
            self.tx_inflight[slot] = None;
            self.tx_free.push_front(slot);
            return check_hr("IND2QueuePair::Send", hr).map(|()| unreachable!());
        }
        Ok(Some(id))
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
        if !self.closed {
            self.closed = true;
            // SAFETY: `self.qp` and `self.connector` are live COM pointers.
            unsafe {
                (self.qp.vtbl::<IND2QueuePairVtbl>().flush)(self.qp.as_raw());
                (self
                    .connector
                    .vtbl::<IND2OverlappedVtbl>()
                    .cancel_overlapped_requests)(self.connector.as_raw());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::size_of;

    #[test]
    fn endpoint_parse_valid_and_invalid() {
        let ep = NdEndpoint::parse("nd://169.254.10.1:4791").unwrap();
        assert_eq!(ep.addr, "169.254.10.1:4791".parse::<SocketAddr>().unwrap());
        assert!(ep.ipv4_sockaddr().is_ok());

        let bare = NdEndpoint::parse("192.0.2.2:19401").unwrap();
        assert_eq!(bare.addr.port(), 19401);

        let v6 = NdEndpoint::parse("nd://[fe80::1]:4791").unwrap();
        assert!(v6.addr.is_ipv6());
        assert!(v6.ipv4_sockaddr().is_err());

        assert!(NdEndpoint::parse("nd://169.254.10.1:0").is_err());
        assert!(NdEndpoint::parse("169.254.10.1").is_err());
        assert!(NdEndpoint::parse("").is_err());
    }

    #[test]
    fn ndspi_struct_layouts_match_windows_abi() {
        assert_eq!(size_of::<Guid>(), 16);
        assert_eq!(size_of::<SockAddrIn>(), 16);
        assert_eq!(size_of::<Nd2Sge>(), 16);
        assert_eq!(size_of::<Nd2Result>(), 32);
    }

    #[test]
    fn missing_provider_dll_fails_cleanly() {
        let missing = Path::new(r"C:\nonexistent\missing_ndprov.dll");
        assert!(NdProvider::load(Some(missing)).is_err());
    }
}
