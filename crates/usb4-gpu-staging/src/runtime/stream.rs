use super::*;

impl Staging {
    fn launch_d2h(
        &mut self,
        slot: usize,
        request: u64,
        address: usize,
        length: usize,
    ) -> Result<()> {
        if address == 0 || length == 0 || length > self.slot_size {
            return Err(Error::InvalidArg("GPU staging range"));
        }
        self.ensure_device()?;
        // SAFETY: caller retains the device pointer and the selected idle host slot is allocated.
        unsafe {
            check((self.f.copy)(
                self.tx_hosts[slot] as *mut c_void,
                address as *const c_void,
                length,
                2,
                self.tx_stream as *mut c_void,
            ))?;
            if let Err(error) = check((self.f.record)(
                self.tx_events[slot] as *mut c_void,
                self.tx_stream as *mut c_void,
            )) {
                (self.f.stream_sync)(self.tx_stream as *mut c_void);
                return Err(error);
            }
        }
        self.tx_pending[slot] = Some(TxPending {
            request,
            address,
            length,
            ready: false,
        });
        Ok(())
    }

    /// Stage a device range for sending.
    ///
    /// # Safety
    /// The range belongs to the device context and must remain live and readable until retired.
    pub unsafe fn prepare_send(
        &mut self,
        request: u64,
        address: usize,
        length: usize,
    ) -> Result<bool> {
        self.active_tx = None;
        if length == 0 {
            return Ok(true);
        }
        if length > self.slot_size {
            return Err(Error::InvalidArg("GPU staging length"));
        }
        self.ensure_device()?;
        let slot = if let Some(slot) = self.tx_pending.iter().position(|state| {
            state
                .is_some_and(|p| p.request == request && p.address == address && p.length == length)
        }) {
            slot
        } else if let Some(slot) = self.tx_pending.iter().position(Option::is_none) {
            self.launch_d2h(slot, request, address, length)?;
            slot
        } else {
            return Ok(false);
        };
        let spins = if length <= SMALL_SPIN_BYTES {
            SMALL_SPIN_ITERS
        } else {
            1
        };
        for _ in 0..spins {
            if self.tx_pending[slot].is_some_and(|p| p.ready) {
                self.active_tx = Some(slot);
                return Ok(true);
            }
            match self.poll_event(self.tx_events[slot], self.tx_stream) {
                Ok(true) => {
                    self.tx_pending[slot]
                        .as_mut()
                        .expect("prepared staging slot")
                        .ready = true;
                    self.active_tx = Some(slot);
                    return Ok(true);
                }
                Ok(false) => {}
                Err(err) => {
                    self.tx_pending[slot] = None;
                    self.active_tx = None;
                    return Err(err);
                }
            }
            std::hint::spin_loop();
        }
        Ok(false)
    }

    pub fn tx_slice(&self, length: usize) -> Result<&[u8]> {
        if length == 0 {
            return Ok(&[]);
        }
        let slot = self
            .active_tx
            .filter(|&i| self.tx_pending[i].is_some_and(|p| p.ready && p.length == length))
            .ok_or(Error::Stale)?;
        // SAFETY: the requested length matches a live slot whose copy has completed.
        Ok(unsafe { std::slice::from_raw_parts(self.tx_hosts[slot] as *const u8, length) })
    }

    /// Consume the ready TX slot and optionally prefetch the next D2H window.
    ///
    /// # Safety
    /// The optional device range must remain live and readable until retired.
    pub unsafe fn finish_send_and_prefetch(
        &mut self,
        request: u64,
        next: Option<(usize, usize)>,
    ) -> Result<()> {
        if let Some(slot) = self.active_tx.take() {
            if self.tx_pending[slot].is_none_or(|pending| pending.request != request) {
                return Err(Error::Stale);
            }
            self.tx_pending[slot] = None;
            if let Some((address, length)) = next {
                self.launch_d2h(slot, request, address, length)?;
            }
        }
        Ok(())
    }

    /// Copy `data` into the pinned `slot_idx` host buffer and launch async H2D copy to GPU.
    /// Returns `Ok(false)` only if `slot_idx` is still occupied by an incomplete GPU H2D copy.
    ///
    /// # Safety
    /// The destination device range must remain live and writable until retired.
    pub unsafe fn launch_recv(
        &mut self,
        slot_idx: usize,
        request: u64,
        address: usize,
        data: &[u8],
    ) -> Result<bool> {
        if data.is_empty() {
            return Ok(true);
        }
        if slot_idx >= STAGING_SLOTS || data.len() > self.slot_size {
            return Err(Error::InvalidArg("GPU receive slot or length"));
        }
        self.ensure_device()?;
        if self.rx_pending[slot_idx].is_some() {
            match self.poll_event(self.rx_events[slot_idx], self.rx_stream) {
                Ok(true) => self.rx_pending[slot_idx] = None,
                Ok(false) => return Ok(false),
                Err(err) => {
                    self.rx_pending[slot_idx] = None;
                    return Err(err);
                }
            }
        }
        // SAFETY: `rx_hosts[slot_idx]` is idle and `WINDOW` bytes; `address` is retained GPU target.
        unsafe {
            std::ptr::copy_nonoverlapping(
                data.as_ptr(),
                self.rx_hosts[slot_idx] as *mut u8,
                data.len(),
            );
            check((self.f.copy)(
                address as *mut c_void,
                self.rx_hosts[slot_idx] as *const c_void,
                data.len(),
                1,
                self.rx_stream as *mut c_void,
            ))?;
            if let Err(e) = check((self.f.record)(
                self.rx_events[slot_idx] as *mut c_void,
                self.rx_stream as *mut c_void,
            )) {
                (self.f.stream_sync)(self.rx_stream as *mut c_void);
                return Err(e);
            }
        }
        self.rx_pending[slot_idx] = Some(RxPending { request });
        Ok(true)
    }

    /// Check whether all async H2D copies launched on behalf of `request` have finished.
    pub fn rx_complete(&mut self, request: u64, allow_short_spin: bool) -> Result<bool> {
        self.ensure_device()?;
        let spins = if allow_short_spin {
            SMALL_SPIN_ITERS
        } else {
            1
        };
        for _ in 0..spins {
            let mut busy = false;
            for i in 0..STAGING_SLOTS {
                if self.rx_pending[i].is_some_and(|p| p.request == request) {
                    match self.poll_event(self.rx_events[i], self.rx_stream) {
                        Ok(true) => self.rx_pending[i] = None,
                        Ok(false) => busy = true,
                        Err(err) => {
                            self.rx_pending[i] = None;
                            return Err(err);
                        }
                    }
                }
            }
            if !busy {
                return Ok(true);
            }
            if allow_short_spin {
                std::hint::spin_loop();
            }
        }
        Ok(false)
    }
}
