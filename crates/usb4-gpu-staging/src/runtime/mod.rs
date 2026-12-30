//! CUDA and HIP asynchronous staging, loaded only on request.
//! No device pointer is ever dereferenced by the CPU.

use crate::{MAX_SLOT, MIN_SLOT, STAGING_SLOTS};
use libloading::Library;
use std::ffi::c_void;
use usb4_proto::{Error, Result};

mod stage;
mod stream;

#[cfg(feature = "rocm")]
type Init = unsafe extern "C" fn(u32) -> i32;
type HostAlloc = unsafe extern "C" fn(*mut *mut c_void, usize, u32) -> i32;
type Free = unsafe extern "C" fn(*mut c_void) -> i32;
type HostRegister = unsafe extern "C" fn(*mut c_void, usize, u32) -> i32;
type HostUnregister = unsafe extern "C" fn(*mut c_void) -> i32;
type Create = unsafe extern "C" fn(*mut *mut c_void, u32) -> i32;
type CopyAsync = unsafe extern "C" fn(*mut c_void, *const c_void, usize, i32, *mut c_void) -> i32;
type Record = unsafe extern "C" fn(*mut c_void, *mut c_void) -> i32;
type SetDevice = unsafe extern "C" fn(i32) -> i32;
type GetDevice = unsafe extern "C" fn(*mut i32) -> i32;
type GetLastError = unsafe extern "C" fn() -> i32;
type PointerAttributes = unsafe extern "C" fn(*mut PointerInfo, *const c_void) -> i32;
type EventQuery = unsafe extern "C" fn(*mut c_void) -> i32;

pub(super) const SMALL_SPIN_BYTES: usize = 64 * 1024;
pub(super) const SMALL_SPIN_ITERS: usize = 256;
pub(super) const STAGE_EVENTS: usize = 2;

// HIP 10.2 extends the common CUDA attributes with two trailing fields.
#[repr(C)]
#[derive(Default)]
struct PointerInfo {
    memory_type: i32,
    pub(super) device: i32,
    device_pointer: *mut c_void,
    host_pointer: *mut c_void,
    is_managed: i32,
    allocation_flags: u32,
}

#[derive(Clone, Copy)]
pub(super) struct Functions {
    free: Free,
    host_register: Option<HostRegister>,
    host_unregister: Option<HostUnregister>,
    get_device: GetDevice,
    set_device: SetDevice,
    get_last_error: Option<GetLastError>,
    pointer_attributes: PointerAttributes,
    stream_destroy: Free,
    stream_sync: Free,
    event_destroy: Free,
    copy: CopyAsync,
    record: Record,
    query: EventQuery,
}

#[derive(Clone, Copy)]
pub(super) struct TxPending {
    request: u64,
    address: usize,
    length: usize,
    ready: bool,
}

#[derive(Clone, Copy)]
pub(super) struct RxPending {
    request: u64,
}

pub struct Staging {
    pub(super) slot_size: usize,
    device: i32,
    pub(super) tx_hosts: [usize; STAGING_SLOTS],
    pub(super) tx_stream: usize,
    pub(super) tx_events: [usize; STAGING_SLOTS],
    pub(super) tx_pending: [Option<TxPending>; STAGING_SLOTS],
    pub(super) active_tx: Option<usize>,
    pub(super) rx_hosts: [usize; STAGING_SLOTS],
    pub(super) rx_events: [usize; STAGING_SLOTS],
    pub(super) rx_pending: [Option<RxPending>; STAGING_SLOTS],
    pub(super) rx_stream: usize,
    pub(super) stage_tx_events: [usize; STAGE_EVENTS],
    pub(super) stage_tx_pending: [Option<u64>; STAGE_EVENTS],
    pub(super) stage_rx_events: [usize; STAGE_EVENTS],
    pub(super) stage_rx_pending: [Option<u64>; STAGE_EVENTS],
    pub(super) f: Functions,
    _library: Library,
}

pub(super) fn check(code: i32) -> Result<()> {
    if code == 0 {
        Ok(())
    } else {
        Err(Error::Protocol("GPU runtime staging failure"))
    }
}

#[derive(Clone, Copy)]
pub enum Runtime {
    #[cfg(feature = "rocm")]
    Rocm,
    #[cfg(feature = "cuda")]
    Cuda,
}

impl Staging {
    pub fn load(runtime: Runtime, slot_size: usize) -> Result<Self> {
        if !(MIN_SLOT..=MAX_SLOT).contains(&slot_size) {
            return Err(Error::InvalidArg("GPU staging slot size"));
        }
        let (libraries, prefix, host_alloc, host_free, host_flags, event_flags) = match runtime {
            #[cfg(feature = "rocm")]
            Runtime::Rocm => (
                vec!["libamdhip64.so".to_owned()],
                "hip",
                "HostMalloc",
                "HostFree",
                0x4000_0000,
                0x8000_0002,
            ),
            #[cfg(feature = "cuda")]
            Runtime::Cuda => {
                let libs = match std::env::var("USB4_CUDA_RUNTIME_LIB") {
                    Ok(path) if !path.is_empty() => vec![path],
                    _ => vec![
                        "libcudart.so".to_owned(),
                        "libcudart.so.13".to_owned(),
                        "libcudart.so.12".to_owned(),
                    ],
                };
                (libs, "cuda", "HostAlloc", "FreeHost", 0, 2)
            }
        };
        // SAFETY: dynamically loads the system GPU runtime only when explicitly enabled;
        // function pointers are bound to the live `Library` and follow the vendor C ABI.
        unsafe {
            let mut loaded = None;
            for library in &libraries {
                if let Ok(lib) = Library::new(library) {
                    loaded = Some(lib);
                    break;
                }
            }
            let lib = loaded.ok_or(Error::Protocol("GPU runtime unavailable"))?;
            let symbol = |name: &[u8]| -> Result<*const c_void> {
                Ok(*lib
                    .get::<*const c_void>(name)
                    .map_err(|_| Error::Protocol("GPU runtime symbol unavailable"))?)
            };
            macro_rules! load {
                ($n:expr, $t:ty) => {
                    std::mem::transmute::<*const c_void, $t>(symbol(
                        format!("{prefix}{}\0", $n).as_bytes(),
                    )?)
                };
            }
            #[cfg(feature = "rocm")]
            if matches!(runtime, Runtime::Rocm) {
                let init = load!("Init", Init);
                check(init(0))?;
            }
            let get_device = load!("GetDevice", GetDevice);
            let mut device = 0;
            check(get_device(&mut device))?;
            let alloc = load!(host_alloc, HostAlloc);
            let stream_create = load!("StreamCreateWithFlags", Create);
            let event_create = load!("EventCreateWithFlags", Create);
            let f = Functions {
                free: load!(host_free, Free),
                host_register: symbol(format!("{prefix}HostRegister\0").as_bytes())
                    .ok()
                    .map(|p| std::mem::transmute::<*const c_void, HostRegister>(p)),
                host_unregister: symbol(format!("{prefix}HostUnregister\0").as_bytes())
                    .ok()
                    .map(|p| std::mem::transmute::<*const c_void, HostUnregister>(p)),
                get_device,
                set_device: load!("SetDevice", SetDevice),
                get_last_error: symbol(format!("{prefix}GetLastError\0").as_bytes())
                    .ok()
                    .map(|p| std::mem::transmute::<*const c_void, GetLastError>(p)),
                pointer_attributes: load!("PointerGetAttributes", PointerAttributes),
                stream_destroy: load!("StreamDestroy", Free),
                stream_sync: load!("StreamSynchronize", Free),
                event_destroy: load!("EventDestroy", Free),
                copy: load!("MemcpyAsync", CopyAsync),
                record: load!("EventRecord", Record),
                query: load!("EventQuery", EventQuery),
            };

            let mut hosts: [*mut c_void; STAGING_SLOTS * 2] =
                [std::ptr::null_mut(); STAGING_SLOTS * 2];
            let mut streams: [*mut c_void; 2] = [std::ptr::null_mut(); 2];
            let mut events: [*mut c_void; STAGING_SLOTS * 2 + STAGE_EVENTS * 2] =
                [std::ptr::null_mut(); STAGING_SLOTS * 2 + STAGE_EVENTS * 2];
            let initialize = (|| {
                for host in &mut hosts {
                    check(alloc(host, slot_size, host_flags))?;
                }
                for stream in &mut streams {
                    check(stream_create(stream, 1))?;
                }
                for event in &mut events {
                    check(event_create(event, event_flags))?;
                }
                Ok(())
            })();
            if let Err(error) = initialize {
                for event in events.into_iter().filter(|p| !p.is_null()) {
                    (f.event_destroy)(event);
                }
                for stream in streams.into_iter().filter(|p| !p.is_null()) {
                    (f.stream_destroy)(stream);
                }
                for host in hosts.into_iter().filter(|p| !p.is_null()) {
                    (f.free)(host);
                }
                return Err(error);
            }
            let stage_base = STAGING_SLOTS * 2;
            Ok(Self {
                slot_size,
                device,
                tx_hosts: std::array::from_fn(|i| hosts[i] as usize),
                tx_stream: streams[0] as usize,
                tx_events: std::array::from_fn(|i| events[i] as usize),
                tx_pending: [None; STAGING_SLOTS],
                active_tx: None,
                rx_hosts: std::array::from_fn(|i| hosts[STAGING_SLOTS + i] as usize),
                rx_events: std::array::from_fn(|i| events[STAGING_SLOTS + i] as usize),
                rx_pending: [None; STAGING_SLOTS],
                rx_stream: streams[1] as usize,
                stage_tx_events: std::array::from_fn(|i| events[stage_base + i] as usize),
                stage_tx_pending: [None; STAGE_EVENTS],
                stage_rx_events: std::array::from_fn(|i| {
                    events[stage_base + STAGE_EVENTS + i] as usize
                }),
                stage_rx_pending: [None; STAGE_EVENTS],
                f,
                _library: lib,
            })
        }
    }

    /// Validate the vendor memory domain before an adapter retains the pointer.
    ///
    /// # Safety
    /// The pointer belongs to the caller's live allocation and may be classified by this runtime.
    pub unsafe fn validate_pointer(&self, address: *const c_void, device: bool) -> Result<()> {
        let mut attributes = PointerInfo::default();
        // SAFETY: both versions of the runtime use this common prefix, with enough space for HIP.
        let status = unsafe { (self.f.pointer_attributes)(&mut attributes, address) };
        let valid = if device {
            status == 0
                && matches!(attributes.memory_type, 2 | 3 | 11)
                && attributes.device == self.device
        } else {
            // Some HIP/CUDA releases report InvalidValue for ordinary pageable system allocations.
            if status == 1
                && let Some(get_last_error) = self.f.get_last_error
            {
                // SAFETY: clears the sticky runtime error after the expected InvalidValue classification.
                let _ = unsafe { get_last_error() };
            }
            status == 1 || (status == 0 && matches!(attributes.memory_type, 0 | 1))
        };
        if !valid {
            return Err(Error::InvalidArg("GPU pointer domain or device"));
        }
        Ok(())
    }

    pub(super) fn ensure_device(&self) -> Result<()> {
        let mut current = -1;
        // SAFETY: `get_device` and `set_device` belong to the live loaded GPU runtime library.
        unsafe {
            check((self.f.get_device)(&mut current))?;
            if current != self.device {
                check((self.f.set_device)(self.device))?;
            }
        }
        Ok(())
    }

    pub(super) fn poll_event(&self, event: usize, stream: usize) -> Result<bool> {
        // SAFETY: these are owned GPU handles kept live by the runtime library;
        // callers invoke `ensure_device` before polling.
        let result = unsafe { (self.f.query)(event as *mut c_void) };
        if result == 600 {
            return Ok(false);
        }
        if result != 0 {
            // SAFETY: synchronize stream on error before returning.
            unsafe {
                (self.f.stream_sync)(stream as *mut c_void);
            }
            check(result)?;
        }
        Ok(true)
    }

    pub fn drain(&mut self) -> Result<()> {
        // SAFETY: synchronize only the streams owned by this staging pool.
        unsafe {
            check((self.f.set_device)(self.device))?;
            let tx = (self.f.stream_sync)(self.tx_stream as *mut c_void);
            let rx = (self.f.stream_sync)(self.rx_stream as *mut c_void);
            check(tx)?;
            check(rx)?;
        }
        self.tx_pending = [None; STAGING_SLOTS];
        self.active_tx = None;
        self.rx_pending = [None; STAGING_SLOTS];
        self.stage_tx_pending = [None; STAGE_EVENTS];
        self.stage_rx_pending = [None; STAGE_EVENTS];
        Ok(())
    }

    /// Best-effort GPU page-locking of a live shared host buffer (`hipHostRegister`/`cudaHostRegister`).
    ///
    /// # Safety
    /// `[ptr .. ptr + len)` must remain valid and mapped until `unregister_host_buffer(ptr)` is called.
    pub unsafe fn register_host_buffer(&self, ptr: *mut c_void, len: usize) -> bool {
        if ptr.is_null() || len == 0 {
            return false;
        }
        let Some(register_fn) = self.f.host_register else {
            return false;
        };
        if self.ensure_device().is_err() {
            return false;
        }
        // SAFETY: caller guarantees `[ptr .. ptr + len)` is a live allocation; `0` selects default flags.
        unsafe { register_fn(ptr, len, 0) == 0 }
    }

    /// Unregister a host buffer previously registered with `register_host_buffer`.
    ///
    /// # Safety
    /// `ptr` must have succeeded `register_host_buffer` and have no in-flight GPU DMA transfers.
    pub unsafe fn unregister_host_buffer(&self, ptr: *mut c_void) {
        if ptr.is_null() {
            return;
        }
        if let Some(unregister_fn) = self.f.host_unregister
            && self.ensure_device().is_ok()
        {
            // SAFETY: `ptr` was previously registered with the live GPU runtime.
            let _ = unsafe { unregister_fn(ptr) };
        }
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        // SAFETY: synchronize streams before freeing owned HIP resources while Library is live.
        unsafe {
            if (self.f.set_device)(self.device) != 0
                || (self.f.stream_sync)(self.tx_stream as *mut c_void) != 0
                || (self.f.stream_sync)(self.rx_stream as *mut c_void) != 0
            {
                // Runtime ownership is uncertain. Leave pinned resources quarantined.
                return;
            }
            for event in self
                .tx_events
                .into_iter()
                .chain(self.rx_events)
                .chain(self.stage_tx_events)
                .chain(self.stage_rx_events)
            {
                (self.f.event_destroy)(event as *mut c_void);
            }
            (self.f.stream_destroy)(self.tx_stream as *mut c_void);
            (self.f.stream_destroy)(self.rx_stream as *mut c_void);
            for host in self.tx_hosts.into_iter().chain(self.rx_hosts) {
                (self.f.free)(host as *mut c_void);
            }
        }
    }
}
