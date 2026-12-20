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

#[allow(unused_imports)]
use super::ffi::*;
#[allow(unused_imports)]
use super::*;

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
    pub(super) fn release_stage(&mut self, send: bool, b: &mut Buffer) {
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

    pub(super) fn post_buffer(
        &mut self,
        request: u64,
        comm: Comm,
        send: bool,
        b: &mut Buffer,
    ) -> std::result::Result<(), c_int> {
        if b.slot.is_some() || b.done || b.h2d_flushing || b.stage_d2h_pending {
            return Ok(());
        }
        let mut d = Descriptor {
            op: if send { OP_SEND } else { OP_RECV },
            peer: comm.peer,
            connection: comm.connection,
            request,
            tag_or_imm: b.tag,
            offset: b.offset as u64,
            total: b.total as u64,
            listener: b.sequence,
            ..Default::default()
        };
        let mr = *self.mrs.get(b.mr).map_err(map_error)?;
        let window = WINDOW;
        if let Some(dmabuf) = mr.dmabuf
            && b.offset == 0
        {
            let xfer_len = if send { b.total } else { b.capacity };
            if xfer_len > 0 {
                d.length = 0;
                d.total = xfer_len as u64;
                d.local_mr_id = dmabuf.mr_id;
                d.local_offset = dmabuf.offset + (b.address - mr.base) as u64;
                d.flags = if send {
                    FLAG_IPC_SEND_REGISTERED | (window as u32)
                } else {
                    window as u32
                };
                if let Some(slot) = self.client.post(d, &[]).map_err(map_error)? {
                    b.dmabuf_direct = true;
                    b.slot = Some(slot);
                }
                return Ok(());
            }
        }
        if send && let Some(idx) = b.stage_slot {
            let Some(pool) = self.tx_stage.as_mut() else {
                return Err(INTERNAL);
            };
            d.length = 0;
            d.total = b.total as u64;
            d.local_mr_id = pool.mr_id;
            d.local_offset = (idx * STAGE_SLOT_BYTES) as u64;
            d.flags = FLAG_IPC_SEND_REGISTERED | (window as u32);
            match self.client.post(d, &[]) {
                Ok(slot) => {
                    b.slot = slot;
                    return Ok(());
                }
                Err(err) => {
                    pool.in_use[idx] = false;
                    b.stage_slot = None;
                    return Err(map_error(err));
                }
            }
        }
        if (mr.kind == 1 || mr.kind == 2) && b.offset == 0 && !self.stage_disabled {
            let stage_len = if send { b.total } else { b.capacity };
            if stage_len > window && stage_len <= STAGE_SLOT_BYTES {
                if send && self.tx_stage.is_none() {
                    self.tx_stage = StagePool::init(
                        &mut self.client,
                        AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE,
                        #[cfg(any(feature = "rocm", feature = "cuda"))]
                        self.hip.as_ref(),
                    );
                    if self.tx_stage.is_none() && !self.dmabuf_cache.is_empty() {
                        for (_, evicted_id) in self.dmabuf_cache.take_all() {
                            let _ = self.client.deregister_mr(evicted_id);
                        }
                        self.tx_stage = StagePool::init(
                            &mut self.client,
                            AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE,
                            #[cfg(any(feature = "rocm", feature = "cuda"))]
                            self.hip.as_ref(),
                        );
                    }
                    if self.tx_stage.is_none() {
                        self.stage_disabled = true;
                    }
                } else if !send && self.rx_stage.is_none() {
                    self.rx_stage = StagePool::init(
                        &mut self.client,
                        AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE,
                        #[cfg(any(feature = "rocm", feature = "cuda"))]
                        self.hip.as_ref(),
                    );
                    if self.rx_stage.is_none() && !self.dmabuf_cache.is_empty() {
                        for (_, evicted_id) in self.dmabuf_cache.take_all() {
                            let _ = self.client.deregister_mr(evicted_id);
                        }
                        self.rx_stage = StagePool::init(
                            &mut self.client,
                            AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE,
                            #[cfg(any(feature = "rocm", feature = "cuda"))]
                            self.hip.as_ref(),
                        );
                    }
                    if self.rx_stage.is_none() {
                        self.stage_disabled = true;
                    }
                }
                let pool_opt = if send {
                    self.tx_stage.as_mut()
                } else {
                    self.rx_stage.as_mut()
                };
                if let Some(pool) = pool_opt
                    && let Some(idx) = pool.take_free()
                {
                    let slot_off = idx * STAGE_SLOT_BYTES;
                    if mr.kind == 2 && send {
                        #[cfg(any(feature = "rocm", feature = "cuda"))]
                        if let Some(hip) = self.hip.as_mut()
                            && let Some(dst_ptr) = pool.region.as_mut_ptr()
                        {
                            // SAFETY: `dst_ptr.add(slot_off)` is live inside `pool.region` while
                            // `in_use[idx]`, and `b.address` is a validated live GPU allocation.
                            unsafe {
                                hip.launch_stage_d2h(
                                    idx,
                                    request,
                                    b.address,
                                    dst_ptr.add(slot_off).cast(),
                                    stage_len,
                                )
                            }
                            .map_err(|err| {
                                pool.in_use[idx] = false;
                                map_error(err)
                            })?;
                            b.stage_slot = Some(idx);
                            b.stage_d2h_pending = true;
                            return Ok(());
                        }
                        pool.in_use[idx] = false;
                    } else {
                        let staged = if send {
                            // SAFETY: valid_buffer verified readable host slice `[b.address .. b.address + stage_len]`.
                            let src = unsafe {
                                std::slice::from_raw_parts(b.address as *const u8, stage_len)
                            };
                            pool.region.write_range(slot_off, src).is_ok()
                        } else {
                            true
                        };
                        if staged {
                            d.length = 0;
                            d.total = stage_len as u64;
                            d.local_mr_id = pool.mr_id;
                            d.local_offset = slot_off as u64;
                            d.flags = if send {
                                FLAG_IPC_SEND_REGISTERED | (window as u32)
                            } else {
                                window as u32
                            };
                            match self.client.post(d, &[]) {
                                Ok(Some(slot)) => {
                                    b.stage_slot = Some(idx);
                                    b.slot = Some(slot);
                                    return Ok(());
                                }
                                Ok(None) => {
                                    pool.in_use[idx] = false;
                                    return Ok(());
                                }
                                Err(err) => {
                                    pool.in_use[idx] = false;
                                    return Err(map_error(err));
                                }
                            }
                        }
                        pool.in_use[idx] = false;
                    }
                }
            }
        }
        d.flags = if !send && (mr.kind == 1 || mr.kind == 2) {
            window as u32 | FLAG_IPC_INLINE_READY
        } else {
            window as u32
        };
        if send {
            let n = (b.total - b.offset).min(window);
            d.length = n as u32;
            if n == 0 {
                b.slot = self.client.post(d, &[]).map_err(map_error)?;
            } else if mr.kind == 1 {
                // SAFETY: valid_buffer checked this registered host subrange;
                // caller retains immutable send memory until test() completes.
                let payload =
                    unsafe { std::slice::from_raw_parts((b.address + b.offset) as *const u8, n) };
                b.slot = self.client.post(d, payload).map_err(map_error)?;
            } else {
                #[cfg(any(feature = "rocm", feature = "cuda"))]
                {
                    let Some(hip) = self.hip.as_mut() else {
                        return Err(USAGE);
                    };
                    // SAFETY: registration pins the device range contract until this request retires.
                    if !unsafe { hip.prepare_send(request, b.address + b.offset, n) }
                        .map_err(map_error)?
                    {
                        return Ok(());
                    }
                    let payload = hip.tx_slice(n).map_err(map_error)?;
                    b.slot = self.client.post(d, payload).map_err(map_error)?;
                    if b.slot.is_some() {
                        let next_off = b.offset + n;
                        let next = (next_off < b.total)
                            .then(|| (b.address + next_off, (b.total - next_off).min(window)));
                        // SAFETY: next lies within the same retained device MR.
                        unsafe { hip.finish_send_and_prefetch(request, next) }
                            .map_err(map_error)?;
                    }
                }
                #[cfg(not(any(feature = "rocm", feature = "cuda")))]
                return Err(USAGE);
            }
        } else {
            b.slot = self.client.post(d, &[]).map_err(map_error)?;
        }
        Ok(())
    }

    pub(super) fn progress(
        &mut self,
        rid: u64,
        now: Instant,
    ) -> std::result::Result<Request, c_int> {
        let result = self.progress_inner(rid, now);
        if matches!(result, Err(SYSTEM)) {
            self.failed = true;
            #[cfg(any(feature = "rocm", feature = "cuda"))]
            if let Some(hip) = self.hip.as_mut() {
                let _ = hip.drain();
            }
        }
        result
    }

    pub(super) fn progress_inner(
        &mut self,
        rid: u64,
        now: Instant,
    ) -> std::result::Result<Request, c_int> {
        if now.saturating_duration_since(self.last_alive) >= Duration::from_millis(50) {
            self.client.alive().map_err(map_error)?;
            self.last_alive = now;
        }
        let mut r = *self.requests.get(rid).map_err(map_error)?;
        if r.buffers[..r.n].iter().all(|b| b.done) {
            return Ok(r);
        }
        if now.saturating_duration_since(r.started) > Duration::from_secs(30) {
            self.failed = true;
            return Err(SYSTEM);
        }
        let comm = *self.comms.get(r.comm).map_err(map_error)?;
        let mut mutated = false;
        let step: std::result::Result<(), c_int> = (|| {
            for b in &mut r.buffers[..r.n] {
                if b.h2d_flushing {
                    #[cfg(any(feature = "rocm", feature = "cuda"))]
                    {
                        let Some(hip) = self.hip.as_mut() else {
                            self.release_stage(false, b);
                            mutated = true;
                            return Err(USAGE);
                        };
                        let ready = if let Some(stage_idx) = b.stage_slot {
                            match hip.poll_stage_h2d(stage_idx, rid) {
                                Ok(r) => r,
                                Err(e) => {
                                    self.release_stage(false, b);
                                    mutated = true;
                                    return Err(map_error(e));
                                }
                            }
                        } else {
                            hip.rx_complete(rid, b.total <= 64 * 1024)
                                .map_err(map_error)?
                        };
                        if ready {
                            if b.stage_slot.is_some() {
                                self.release_stage(false, b);
                            }
                            b.h2d_flushing = false;
                            b.done = true;
                            mutated = true;
                        }
                    }
                    #[cfg(not(any(feature = "rocm", feature = "cuda")))]
                    {
                        if b.stage_slot.is_some() {
                            self.release_stage(false, b);
                        }
                        b.h2d_flushing = false;
                        b.done = true;
                        mutated = true;
                    }
                    continue;
                }
                if b.stage_d2h_pending {
                    let Some(stage_idx) = b.stage_slot else {
                        return Err(INTERNAL);
                    };
                    #[cfg(any(feature = "rocm", feature = "cuda"))]
                    {
                        let Some(hip) = self.hip.as_mut() else {
                            self.release_stage(true, b);
                            mutated = true;
                            return Err(USAGE);
                        };
                        let ready = match hip.poll_stage_d2h(stage_idx, rid) {
                            Ok(r) => r,
                            Err(e) => {
                                self.release_stage(true, b);
                                mutated = true;
                                return Err(map_error(e));
                            }
                        };
                        if !ready {
                            continue;
                        }
                    }
                    #[cfg(not(any(feature = "rocm", feature = "cuda")))]
                    {
                        let _ = stage_idx;
                    }
                    b.stage_d2h_pending = false;
                    mutated = true;
                }
                let had_slot = b.slot.is_some();
                let had_stage_slot = b.stage_slot.is_some();
                let post_res = self.post_buffer(rid, comm, r.send, b);
                if b.slot.is_some() != had_slot || b.stage_slot.is_some() != had_stage_slot {
                    mutated = true;
                }
                post_res?;
                let Some(slot) = b.slot else { continue };
                match self.client.state(slot).map_err(map_error)? {
                    READY if !r.send => {
                        let d = self.client.response(slot).map_err(map_error)?;
                        d.validate().map_err(map_error)?;
                        if d.total > b.capacity as u64
                            || d.offset != b.offset as u64
                            || d.length as usize > b.capacity - b.offset
                        {
                            self.failed = true;
                            return Err(SYSTEM);
                        }
                        let m = *self.mrs.get(b.mr).map_err(map_error)?;
                        if m.kind == 1 {
                            if d.length > 0 {
                                let (payload, _) =
                                    self.client.ready_payload(slot).map_err(map_error)?;
                                if payload.len() != d.length as usize {
                                    self.failed = true;
                                    return Err(SYSTEM);
                                }
                                // SAFETY: receive MR is writable and pinned by active refcount.
                                unsafe {
                                    std::ptr::copy_nonoverlapping(
                                        payload.as_ptr(),
                                        (b.address + b.offset) as *mut u8,
                                        d.length as usize,
                                    );
                                }
                            }
                        } else {
                            #[cfg(any(feature = "rocm", feature = "cuda"))]
                            {
                                let Some(hip) = self.hip.as_mut() else {
                                    return Err(USAGE);
                                };
                                let (payload, _) =
                                    self.client.ready_payload(slot).map_err(map_error)?;
                                if payload.len() != d.length as usize {
                                    self.failed = true;
                                    return Err(SYSTEM);
                                }
                                // SAFETY: request retains the registered device destination.
                                if !unsafe {
                                    hip.launch_recv(
                                        b.rx_seq % usb4_gpu_staging::STAGING_SLOTS,
                                        rid,
                                        b.address + b.offset,
                                        payload,
                                    )
                                }
                                .map_err(map_error)?
                                {
                                    continue;
                                }
                                b.rx_seq += 1;
                            }
                            #[cfg(not(any(feature = "rocm", feature = "cuda")))]
                            return Err(USAGE);
                        }
                        b.offset += d.length as usize;
                        b.total = d.total as usize;
                        self.client.consume(slot).map_err(map_error)?;
                        r.started = now;
                        mutated = true;
                    }
                    COMPLETE => {
                        if b.dmabuf_direct {
                            r.started = now;
                            mutated = true;
                            let d = self.client.finish(slot).map_err(map_error)?;
                            b.slot = None;
                            b.dmabuf_direct = false;
                            if d.status != STATUS_OK {
                                self.failed = true;
                                return Err(SYSTEM);
                            }
                            if r.send {
                                b.offset = b.total;
                                b.done = true;
                            } else {
                                let actual = d.total as usize;
                                if actual > b.capacity {
                                    self.failed = true;
                                    return Err(SYSTEM);
                                }
                                b.offset = actual;
                                b.total = actual;
                                b.done = true;
                            }
                            continue;
                        }
                        if let Some(stage_idx) = b.stage_slot {
                            r.started = now;
                            mutated = true;
                            let d = self.client.finish(slot).map_err(map_error)?;
                            b.slot = None;
                            if d.status != STATUS_OK {
                                self.release_stage(r.send, b);
                                self.failed = true;
                                return Err(SYSTEM);
                            }
                            if r.send {
                                self.release_stage(true, b);
                                b.offset = b.total;
                                b.done = true;
                            } else {
                                let actual = d.total as usize;
                                if actual > b.capacity {
                                    self.release_stage(false, b);
                                    self.failed = true;
                                    return Err(SYSTEM);
                                }
                                let mr = *self.mrs.get(b.mr).map_err(map_error)?;
                                if mr.kind == 2 {
                                    if actual == 0 {
                                        self.release_stage(false, b);
                                        b.offset = 0;
                                        b.total = 0;
                                        b.done = true;
                                    } else {
                                        #[cfg(any(feature = "rocm", feature = "cuda"))]
                                        {
                                            let stage_ok = if let (Some(hip), Some(pool)) =
                                                (self.hip.as_mut(), self.rx_stage.as_ref())
                                            {
                                                // SAFETY: `rx_stage` is live while `in_use[stage_idx]` and
                                                // `b.address` is a validated writable device allocation.
                                                unsafe {
                                                    hip.launch_stage_h2d(
                                                        stage_idx,
                                                        rid,
                                                        b.address,
                                                        pool.region
                                                            .as_ptr()
                                                            .add(stage_idx * STAGE_SLOT_BYTES)
                                                            .cast(),
                                                        actual,
                                                    )
                                                }
                                                .is_ok()
                                            } else {
                                                false
                                            };
                                            if !stage_ok {
                                                self.release_stage(false, b);
                                                self.failed = true;
                                                return Err(SYSTEM);
                                            }
                                            b.offset = actual;
                                            b.total = actual;
                                            b.h2d_flushing = true;
                                        }
                                        #[cfg(not(any(feature = "rocm", feature = "cuda")))]
                                        {
                                            self.release_stage(false, b);
                                            self.failed = true;
                                            return Err(USAGE);
                                        }
                                    }
                                } else {
                                    let copy_ok = self.rx_stage.as_ref().is_some_and(|pool| {
                                        if actual == 0 {
                                            true
                                        } else {
                                            // SAFETY: valid_buffer verified writable receive host range
                                            // `[b.address .. b.address + b.capacity]` and `actual <= b.capacity`.
                                            let dst = unsafe {
                                                std::slice::from_raw_parts_mut(
                                                    b.address as *mut u8,
                                                    actual,
                                                )
                                            };
                                            pool.region
                                                .read_range(stage_idx * STAGE_SLOT_BYTES, dst)
                                                .is_ok()
                                        }
                                    });
                                    self.release_stage(false, b);
                                    if !copy_ok {
                                        self.failed = true;
                                        return Err(SYSTEM);
                                    }
                                    b.offset = actual;
                                    b.total = actual;
                                    b.done = true;
                                }
                            }
                            continue;
                        }
                        let m = *self.mrs.get(b.mr).map_err(map_error)?;
                        if !r.send {
                            let (payload, inline_d) =
                                self.client.completed_payload(slot).map_err(map_error)?;
                            if inline_d.flags & FLAG_IPC_INLINE_READY != 0 {
                                if inline_d.total > b.capacity as u64
                                    || payload.len() > b.capacity - b.offset
                                {
                                    self.failed = true;
                                    return Err(SYSTEM);
                                }
                                if !payload.is_empty() {
                                    if m.kind == 1 {
                                        // SAFETY: receive MR is writable and pinned by active refcount.
                                        unsafe {
                                            std::ptr::copy_nonoverlapping(
                                                payload.as_ptr(),
                                                (b.address + b.offset) as *mut u8,
                                                payload.len(),
                                            );
                                        }
                                    } else {
                                        #[cfg(any(feature = "rocm", feature = "cuda"))]
                                        {
                                            let Some(hip) = self.hip.as_mut() else {
                                                return Err(USAGE);
                                            };
                                            // SAFETY: request retains the registered device destination.
                                            if !unsafe {
                                                hip.launch_recv(
                                                    b.rx_seq % usb4_gpu_staging::STAGING_SLOTS,
                                                    rid,
                                                    b.address + b.offset,
                                                    payload,
                                                )
                                            }
                                            .map_err(map_error)?
                                            {
                                                continue;
                                            }
                                            b.rx_seq += 1;
                                        }
                                        #[cfg(not(any(feature = "rocm", feature = "cuda")))]
                                        return Err(USAGE);
                                    }
                                }
                                b.offset += payload.len();
                            }
                        }
                        r.started = now;
                        mutated = true;
                        let d = self.client.finish(slot).map_err(map_error)?;
                        b.slot = None;
                        if d.status != STATUS_OK {
                            self.failed = true;
                            return Err(SYSTEM);
                        }
                        if r.send {
                            b.offset += d.length as usize;
                            if b.offset == b.total {
                                b.done = true;
                            }
                        } else {
                            if b.offset != d.total as usize {
                                self.failed = true;
                                return Err(SYSTEM);
                            }
                            b.total = d.total as usize;
                            #[cfg(any(feature = "rocm", feature = "cuda"))]
                            {
                                let m = *self.mrs.get(b.mr).map_err(map_error)?;
                                if m.kind == 1 {
                                    b.done = true;
                                } else {
                                    let Some(hip) = self.hip.as_mut() else {
                                        return Err(USAGE);
                                    };
                                    if hip
                                        .rx_complete(rid, b.total <= 64 * 1024)
                                        .map_err(map_error)?
                                    {
                                        b.done = true;
                                    } else {
                                        b.h2d_flushing = true;
                                    }
                                }
                            }
                            #[cfg(not(any(feature = "rocm", feature = "cuda")))]
                            {
                                b.done = true;
                            }
                        }
                    }
                    FAILED => {
                        let _ = self.client.finish(slot);
                        b.slot = None;
                        self.release_stage(r.send, b);
                        mutated = true;
                        self.failed = true;
                        return Err(SYSTEM);
                    }
                    _ => {}
                }
            }
            Ok(())
        })();
        if mutated {
            if let Ok(slot) = self.requests.get_mut(rid) {
                *slot = r;
            }
        }
        step?;
        Ok(r)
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
