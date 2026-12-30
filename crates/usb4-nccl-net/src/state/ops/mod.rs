use std::{
    ffi::{c_int, c_void},
    time::{Duration, Instant},
};
use usb4_rdma_core::AccessFlags;

use super::*;

mod post;
mod progress;

pub(super) fn properties(s: &State) -> ncclNetProperties_v12_t {
    #[cfg(any(feature = "rocm", feature = "cuda"))]
    let ptr_support = if s.hip.is_some() {
        NCCL_PTR_HOST | NCCL_PTR_CUDA | NCCL_PTR_DMABUF
    } else {
        NCCL_PTR_HOST | NCCL_PTR_DMABUF
    };
    #[cfg(not(any(feature = "rocm", feature = "cuda")))]
    let ptr_support = NCCL_PTR_HOST | NCCL_PTR_DMABUF;
    ncclNetProperties_v12_t {
        name: c"Usb4Rdma".as_ptr().cast_mut(),
        pciPath: std::ptr::null_mut(),
        guid: s.client.welcome.node as u64,
        ptrSupport: ptr_support,
        regIsGlobal: 0,
        forceFlush: 0,
        speed: s.speed,
        port: 0,
        latency: 0.0,
        maxComms: 256,
        maxRecvs: 1,
        netDeviceType: 0,
        netDeviceVersion: 0,
        vProps: ncclNetVDeviceProps_v12_t {
            ndevs: 1,
            devs: [0; 8],
        },
        maxP2pBytes: i32::MAX as usize,
        maxCollBytes: i32::MAX as usize,
        maxMultiRequestSize: 1,
        railId: -1,
        planeId: -1,
    }
}

pub(super) fn clear_offload(offload: *mut *mut c_void) {
    if !offload.is_null() {
        // SAFETY: non-null offload outputs are writable by the vendor contract.
        unsafe { offload.write(std::ptr::null_mut()) };
    }
}

pub(super) fn register(
    comm: *mut c_void,
    data: *mut c_void,
    size: usize,
    kind: c_int,
    out: *mut *mut c_void,
) -> c_int {
    ffi(|| {
        if out.is_null() || (data.is_null() && size != 0) || size > isize::MAX as usize {
            return Err(USAGE);
        }
        // SAFETY: `out` is non-null writable output.
        unsafe {
            *out = std::ptr::null_mut();
        }
        let mut s = required()?;
        let cid = id(comm);
        let c = *s.comms.get(cid).map_err(map_error)?;
        if c.kind == CommKind::Listen || c.pending.is_some() {
            return Err(USAGE);
        }
        #[cfg(any(feature = "rocm", feature = "cuda"))]
        let supported = kind == 1 || (kind == 2 && s.hip.is_some());
        #[cfg(not(any(feature = "rocm", feature = "cuda")))]
        let supported = kind == 1;
        if !supported || (data as usize).checked_add(size).is_none() {
            return Err(USAGE);
        }
        #[cfg(any(feature = "rocm", feature = "cuda"))]
        if size > 0
            && let Some(staging) = &s.hip
        {
            // SAFETY: the vendor registration call lends a live allocation to this adapter.
            unsafe { staging.validate_pointer(data, kind == 2) }.map_err(map_error)?;
        }
        let mid = s
            .mrs
            .insert(Mr {
                comm: cid,
                base: data as usize,
                length: size,
                kind,
                refs: 0,
                dmabuf: None,
            })
            .map_err(map_error)?;
        s.comms.get_mut(cid).map_err(map_error)?.registrations += 1;
        // SAFETY: `out` receives an opaque registration handle.
        unsafe {
            *out = pointer(mid);
        }
        Ok(())
    })
}

pub(super) fn valid_buffer(
    s: &State,
    cid: u64,
    address: usize,
    size: usize,
    mid: u64,
) -> std::result::Result<(), c_int> {
    let m = s.mrs.get(mid).map_err(map_error)?;
    if m.comm != cid
        || address < m.base
        || address
            .checked_add(size)
            .zip(m.base.checked_add(m.length))
            .is_none_or(|(a, b)| a > b)
    {
        return Err(USAGE);
    }
    Ok(())
}

impl State {
    pub(in crate::state) fn release_stage(&mut self, send: bool, b: &mut Buffer) {
        b.stage_d2h_pending = false;
        if let Some(idx) = b.stage_slot.take()
            && let Some(pool) = if send {
                self.tx_stage.as_mut()
            } else {
                self.rx_stage.as_mut()
            }
        {
            pool.in_use[idx] = false;
        }
    }
}

pub(super) fn close(comm: *mut c_void, kind: CommKind) -> c_int {
    ffi(|| {
        let mut s = required()?;
        let cid = id(comm);
        let mut c = *s.comms.get(cid).map_err(map_error)?;
        if c.kind != kind || c.inflight != 0 || c.registrations != 0 {
            return Err(USAGE);
        }
        if kind != CommKind::Listen && c.accept.is_some() {
            return Err(USAGE);
        }
        let start = Instant::now();
        if let Some(slot) = c.pending.take() {
            while !matches!(s.client.state(slot).map_err(map_error)?, COMPLETE | FAILED) {
                if start.elapsed() > Duration::from_secs(3) {
                    s.failed = true;
                    return Err(SYSTEM);
                }
                s.client.alive().map_err(map_error)?;
                std::thread::yield_now();
            }
            s.client.finish(slot).map_err(map_error)?;
            *s.comms.get_mut(cid).map_err(map_error)? = c;
        }
        if let Some(slot) = c.accept.take() {
            if matches!(s.client.state(slot).map_err(map_error)?, COMPLETE | FAILED) {
                let _ = s.client.finish(slot);
            }
            *s.comms.get_mut(cid).map_err(map_error)? = c;
        }
        let d = Descriptor {
            op: OP_CLOSE,
            peer: c.peer,
            connection: c.connection,
            listener: c.listener,
            flags: match kind {
                CommKind::Send => 0,
                CommKind::Recv => 1,
                CommKind::Listen => 2,
            },
            ..Default::default()
        };
        let slot = s.client.post(d, &[]).map_err(map_error)?.ok_or(SYSTEM)?;
        while !matches!(s.client.state(slot).map_err(map_error)?, COMPLETE | FAILED) {
            if start.elapsed() > Duration::from_secs(3) {
                s.failed = true;
                return Err(SYSTEM);
            }
            s.client.alive().map_err(map_error)?;
            std::thread::yield_now();
        }
        let d = s.client.finish(slot).map_err(map_error)?;
        if d.status != STATUS_OK {
            return Err(SYSTEM);
        }
        s.comms.remove(cid).map_err(map_error)?;
        Ok(())
    })
}
