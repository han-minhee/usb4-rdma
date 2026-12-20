use crate::bindings::*;
use std::{
    ffi::{c_int, c_void},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Mutex, MutexGuard, OnceLock, TryLockError},
    time::{Duration, Instant},
};
use usb4_gpu_staging::cache::RegistrationCache;
use usb4_rdma_core::ipc::mr::SharedRegion;
use usb4_rdma_core::ipc::*;
use usb4_rdma_core::{AccessFlags, Error, pool::Pool};

mod ffi;
#[allow(unused_imports)]
use ffi::*;
mod ops;
#[allow(unused_imports)]
use ops::*;

pub use ffi::accept;
pub use ffi::close_listen;
pub use ffi::close_recv;
pub use ffi::close_send;
pub use ffi::connect;
pub use ffi::dereg;
pub use ffi::devices;
pub use ffi::finalize;
pub use ffi::get_properties;
pub use ffi::iflush;
pub use ffi::init;
pub use ffi::irecv;
pub use ffi::isend;
pub use ffi::listen;
pub use ffi::reg_mr;
pub use ffi::reg_mr_dmabuf;
pub use ffi::set_net_attr;
pub use ffi::test;

const OK: c_int = 0;

const SYSTEM: c_int = 2;

const INTERNAL: c_int = 3;

const USAGE: c_int = 5;

const NCCL_PTR_HOST: c_int = 1;

const NCCL_PTR_CUDA: c_int = 2;

const NCCL_PTR_DMABUF: c_int = 4;

const DMABUF_CACHE_CAP: usize = 32;

const MAX_RECVS: usize = 8;

const STAGE_SLOTS: usize = 2;

const STAGE_SLOT_BYTES: usize = 16 * 1024 * 1024;

const HANDLE_MAGIC: [u8; 4] = *b"U4RN";

#[derive(Clone, Copy, PartialEq)]
enum CommKind {
    Listen,
    Send,
    Recv,
}

#[derive(Clone, Copy)]
struct Comm {
    kind: CommKind,
    peer: u32,
    connection: u64,
    listener: u64,
    pending: Option<usize>,
    accept: Option<usize>,
    next_send: u64,
    inflight: usize,
    registrations: usize,
}

#[derive(Clone, Copy)]
struct DmabufMr {
    mr_id: u64,
    dev: u64,
    ino: u64,
    mapped_len: usize,
    offset: u64,
}

#[derive(Clone, Copy)]
struct Mr {
    comm: u64,
    base: usize,
    length: usize,
    kind: c_int,
    refs: usize,
    dmabuf: Option<DmabufMr>,
}

#[derive(Clone, Copy, Default)]
struct Buffer {
    address: usize,
    capacity: usize,
    mr: u64,
    tag: u64,
    offset: usize,
    total: usize,
    slot: Option<usize>,
    stage_slot: Option<usize>,
    stage_d2h_pending: bool,
    dmabuf_direct: bool,
    done: bool,
    h2d_flushing: bool,
    #[cfg(any(feature = "rocm", feature = "cuda"))]
    rx_seq: usize,
    sequence: u64,
}

#[derive(Clone, Copy)]
struct Request {
    comm: u64,
    send: bool,
    n: usize,
    buffers: [Buffer; MAX_RECVS],
    started: Instant,
}

struct StagePool {
    region: SharedRegion,
    mr_id: u64,
    in_use: [bool; STAGE_SLOTS],
    #[cfg(any(feature = "rocm", feature = "cuda"))]
    registered_with_gpu: bool,
}

impl StagePool {
    fn init(
        client: &mut Client,
        access: AccessFlags,
        #[cfg(any(feature = "rocm", feature = "cuda"))] hip: Option<&usb4_gpu_staging::Staging>,
    ) -> Option<Self> {
        let region = SharedRegion::allocate(STAGE_SLOTS * STAGE_SLOT_BYTES).ok()?;
        let (mr_id, _) = client
            .register_mr(region.raw_fd(), region.len(), access)
            .ok()?;
        #[cfg(any(feature = "rocm", feature = "cuda"))]
        let registered_with_gpu = hip.zip(region.as_mut_ptr()).is_some_and(|(gpu, ptr)| {
            // SAFETY: `region` stays live and mapped until unregistered in `State::drop`.
            unsafe { gpu.register_host_buffer(ptr.cast(), region.len()) }
        });
        Some(Self {
            region,
            mr_id,
            in_use: [false; STAGE_SLOTS],
            #[cfg(any(feature = "rocm", feature = "cuda"))]
            registered_with_gpu,
        })
    }

    fn take_free(&mut self) -> Option<usize> {
        let idx = self.in_use.iter().position(|used| !used)?;
        self.in_use[idx] = true;
        Some(idx)
    }
}

struct State {
    client: Client,
    last_alive: Instant,
    last_now: Instant,
    poll_count: u32,
    contexts: Pool<()>,
    comms: Pool<Comm>,
    mrs: Pool<Mr>,
    requests: Pool<Request>,
    listener_counter: u32,
    speed: c_int,
    failed: bool,
    tx_stage: Option<StagePool>,
    rx_stage: Option<StagePool>,
    stage_disabled: bool,
    dmabuf_cache: RegistrationCache<(u64, u64, usize), u64>,
    #[cfg(any(feature = "rocm", feature = "cuda"))]
    hip: Option<usb4_gpu_staging::Staging>,
}

impl Drop for State {
    fn drop(&mut self) {
        #[cfg(any(feature = "rocm", feature = "cuda"))]
        let drained = self.hip.as_mut().is_none_or(|hip| hip.drain().is_ok());
        #[cfg(not(any(feature = "rocm", feature = "cuda")))]
        let drained = true;
        let mut active_mrs = vec![0u64; self.mrs.capacity()];
        let count = self.mrs.active_ids(&mut active_mrs);
        for &mid in &active_mrs[..count] {
            if let Ok(mr) = self.mrs.get(mid)
                && let Some(dmabuf) = mr.dmabuf
            {
                let _ = self.client.deregister_mr(dmabuf.mr_id);
            }
        }
        for (_, mr_id) in self.dmabuf_cache.take_all() {
            let _ = self.client.deregister_mr(mr_id);
        }
        if let Some(pool) = self.tx_stage.take() {
            if drained {
                #[cfg(any(feature = "rocm", feature = "cuda"))]
                if pool.registered_with_gpu
                    && let Some(hip) = self.hip.as_ref()
                    && let Some(ptr) = pool.region.as_mut_ptr()
                {
                    // SAFETY: GPU streams were drained above and `pool.region` is still live.
                    unsafe { hip.unregister_host_buffer(ptr.cast()) };
                }
                let _ = self.client.deregister_mr(pool.mr_id);
            } else {
                // GPU stream drain failed; quarantine backing memory rather than unmapping under DMA.
                std::mem::forget(pool);
            }
        }
        if let Some(pool) = self.rx_stage.take() {
            if drained {
                #[cfg(any(feature = "rocm", feature = "cuda"))]
                if pool.registered_with_gpu
                    && let Some(hip) = self.hip.as_ref()
                    && let Some(ptr) = pool.region.as_mut_ptr()
                {
                    // SAFETY: GPU streams were drained above and `pool.region` is still live.
                    unsafe { hip.unregister_host_buffer(ptr.cast()) };
                }
                let _ = self.client.deregister_mr(pool.mr_id);
            } else {
                // GPU stream drain failed; quarantine backing memory rather than unmapping under DMA.
                std::mem::forget(pool);
            }
        }
    }
}

static STATE: OnceLock<Mutex<Option<State>>> = OnceLock::new();

struct StateGuard {
    inner: MutexGuard<'static, Option<State>>,
}

impl std::ops::Deref for StateGuard {
    type Target = State;
    fn deref(&self) -> &State {
        self.inner
            .as_ref()
            .expect("initialized state held under mutex")
    }
}

impl std::ops::DerefMut for StateGuard {
    fn deref_mut(&mut self) -> &mut State {
        self.inner
            .as_mut()
            .expect("initialized state held under mutex")
    }
}

fn guard(inner: MutexGuard<'static, Option<State>>) -> std::result::Result<StateGuard, c_int> {
    if inner.as_ref().is_none_or(|s| s.failed) {
        Err(SYSTEM)
    } else {
        Ok(StateGuard { inner })
    }
}

unsafe extern "C" {
    fn u4rd_rccl_log(logger: Logger, message: *const std::ffi::c_char);
}

fn ffi(f: impl FnOnce() -> std::result::Result<(), c_int>) -> c_int {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(())) => OK,
        Ok(Err(e)) => e,
        Err(_) => {
            if let Some(m) = STATE.get() {
                let mut s = m.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(s) = s.as_mut() {
                    s.failed = true;
                    #[cfg(any(feature = "rocm", feature = "cuda"))]
                    if let Some(hip) = s.hip.as_mut() {
                        let _ = hip.drain();
                    }
                }
            }
            INTERNAL
        }
    }
}

fn lock() -> std::result::Result<Option<StateGuard>, c_int> {
    match STATE.get().ok_or(SYSTEM)?.try_lock() {
        Ok(g) => guard(g).map(Some),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(_) => Err(SYSTEM),
    }
}

fn required() -> std::result::Result<StateGuard, c_int> {
    guard(STATE.get().ok_or(SYSTEM)?.lock().map_err(|_| SYSTEM)?)
}

fn id(p: *mut c_void) -> u64 {
    p as usize as u64
}

fn pointer(id: u64) -> *mut c_void {
    std::ptr::without_provenance_mut(id as usize)
}

fn map_error(e: Error) -> c_int {
    match e {
        Error::Stale | Error::Exhausted => USAGE,
        _ => SYSTEM,
    }
}

fn empty_comm(kind: CommKind) -> Comm {
    Comm {
        kind,
        peer: 0,
        connection: 0,
        listener: 0,
        pending: None,
        accept: None,
        next_send: 1,
        inflight: 0,
        registrations: 0,
    }
}
