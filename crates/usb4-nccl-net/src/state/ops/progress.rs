use super::*;

impl State {
    pub(in crate::state) fn progress(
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
        if mutated && let Ok(slot) = self.requests.get_mut(rid) {
            *slot = r;
        }
        step?;
        Ok(r)
    }
}
