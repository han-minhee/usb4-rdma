use std::{
    ffi::{c_int, c_void},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    sync::Mutex,
    time::Instant,
};
use usb4_gpu_staging::cache::RegistrationCache;
use usb4_rdma_core::{AccessFlags, Error, pool::Pool};

use super::ops::*;
use super::*;

mod conn;
mod mr;
mod xfer;

pub use conn::{accept, close_listen, close_recv, close_send, connect, listen};
pub use mr::{dereg, reg_mr, reg_mr_dmabuf};
pub use xfer::{iflush, irecv, isend, test};

fn query_daemon_speed_mbps(client: &mut Client) -> c_int {
    let fallback: c_int = 40000;
    let Ok(Some(slot)) = client.post(
        Descriptor {
            op: OP_STATS,
            flags: STATS_LINKS_V2,
            ..Default::default()
        },
        &[],
    ) else {
        return fallback;
    };
    let start = Instant::now();
    let deadline = std::time::Duration::from_millis(200);
    while start.elapsed() < deadline {
        match client.state(slot) {
            Ok(COMPLETE | FAILED) => break,
            Ok(_) => std::thread::sleep(std::time::Duration::from_millis(1)),
            Err(_) => return fallback,
        }
    }
    let mut speed_sum: u64 = 0;
    if matches!(client.state(slot), Ok(COMPLETE))
        && let Ok(resp) = client.response(slot)
    {
        let len = resp.length as usize;
        if (LINK_STATS_V2_BYTES..=WINDOW).contains(&len) && len.is_multiple_of(LINK_STATS_V2_BYTES)
        {
            let mut bytes = vec![0u8; len];
            if client.read_completed_stats(slot, &mut bytes).is_ok() {
                for rec in bytes.as_chunks::<LINK_STATS_V2_BYTES>().0 {
                    let stat = decode_link_stats_v2(rec);
                    speed_sum = speed_sum.saturating_add(u64::from(stat.tx_speed_mbps));
                }
            }
        }
    }
    let _ = client.finish(slot);
    if speed_sum > 0 {
        speed_sum.min(c_int::MAX as u64) as c_int
    } else {
        fallback
    }
}

pub unsafe extern "C" fn init(
    out: *mut *mut c_void,
    _comm_id: u64,
    _config: *mut c_void,
    logger: Logger,
    _profiler: Profiler,
) -> c_int {
    ffi(|| {
        if out.is_null() {
            return Err(USAGE);
        }
        // SAFETY: the caller provides a writable context output.
        unsafe { out.write(std::ptr::null_mut()) };
        let state = STATE.get_or_init(|| Mutex::new(None));
        let mut state = state.lock().map_err(|_| INTERNAL)?;
        if state.is_none() {
            let path = usb4_rdma_core::default_socket_path();
            let mut client = Client::connect(&path).map_err(map_error)?;
            let speed = std::env::var("USB4_RDMA_SPEED_MBPS")
                .ok()
                .and_then(|s| s.parse::<c_int>().ok())
                .filter(|&n| n > 0)
                .unwrap_or_else(|| query_daemon_speed_mbps(&mut client));
            #[cfg(any(feature = "rocm", feature = "cuda"))]
            let hip = {
                let runtime = match std::env::var("USB4_RDMA_GPU_RUNTIME").as_deref() {
                    Ok("host") => None,
                    #[cfg(feature = "rocm")]
                    Ok("rocm") => Some(usb4_gpu_staging::Runtime::Rocm),
                    #[cfg(feature = "cuda")]
                    Ok("cuda") => Some(usb4_gpu_staging::Runtime::Cuda),
                    Ok(_) => return Err(USAGE),
                    #[cfg(all(feature = "rocm", not(feature = "cuda")))]
                    Err(_) => Some(usb4_gpu_staging::Runtime::Rocm),
                    #[cfg(all(feature = "cuda", not(feature = "rocm")))]
                    Err(_) => Some(usb4_gpu_staging::Runtime::Cuda),
                    #[cfg(all(feature = "rocm", feature = "cuda"))]
                    Err(_) => None,
                };
                runtime
                    .map(|runtime| usb4_gpu_staging::Staging::load(runtime, WINDOW))
                    .transpose()
                    .map_err(map_error)?
            };
            let now = Instant::now();
            *state = Some(State {
                client,
                last_alive: now,
                last_now: now,
                poll_count: 0,
                contexts: Pool::new(256),
                comms: Pool::new(256),
                mrs: Pool::new(2048),
                requests: Pool::new(256),
                listener_counter: 0,
                speed,
                failed: false,
                tx_stage: None,
                rx_stage: None,
                stage_disabled: false,
                dmabuf_cache: RegistrationCache::new(DMABUF_CACHE_CAP),
                #[cfg(any(feature = "rocm", feature = "cuda"))]
                hip,
            });
        }
        let ctx = state
            .as_mut()
            .filter(|s| !s.failed)
            .ok_or(SYSTEM)?
            .contexts
            .insert(())
            .map_err(map_error)?;
        drop(state);
        // SAFETY: output remains writable and the logger follows the vendor variadic ABI.
        unsafe {
            out.write(pointer(ctx));
            u4rd_rccl_log(logger, c"Usb4Rdma network plugin initialized".as_ptr());
        }
        Ok(())
    })
}

pub unsafe extern "C" fn finalize(ctx: *mut c_void) -> c_int {
    ffi(|| {
        let mut state = STATE.get().ok_or(USAGE)?.lock().map_err(|_| INTERNAL)?;
        let s = state.as_mut().ok_or(USAGE)?;
        s.contexts.remove(id(ctx)).map_err(map_error)?;
        if s.contexts.is_empty() {
            let retired = state.take();
            drop(state);
            drop(retired);
        }
        Ok(())
    })
}

pub unsafe extern "C" fn set_net_attr(ctx: *mut c_void, _attributes: *mut c_void) -> c_int {
    ffi(|| {
        required()?
            .contexts
            .get(id(ctx))
            .map(|_| ())
            .map_err(map_error)
    })
}

pub unsafe extern "C" fn devices(out: *mut c_int) -> c_int {
    ffi(|| {
        if out.is_null() {
            return Err(USAGE);
        }
        let mut s = required()?;
        s.client.alive().map_err(map_error)?;
        // SAFETY: RCCL supplies a valid non-null writable int output.
        unsafe {
            *out = 1;
        }
        Ok(())
    })
}

pub unsafe extern "C" fn get_properties(dev: c_int, out: *mut ncclNetProperties_v12_t) -> c_int {
    ffi(|| {
        if dev != 0 || out.is_null() {
            return Err(USAGE);
        }
        let s = required()?;
        // SAFETY: `out` is non-null and writable per net v12 ABI.
        unsafe {
            *out = properties(&s);
        }
        Ok(())
    })
}
