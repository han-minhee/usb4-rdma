use super::*;

impl State {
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
}
