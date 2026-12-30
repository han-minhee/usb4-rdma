use super::*;

impl Staging {
    /// Launch an asynchronous D2H copy directly from device memory into a host bulk stage slot.
    ///
    /// # Safety
    /// `dev_addr` and `host_dst` must remain live and non-overlapping for `length` bytes until `poll_stage_d2h` returns `Ok(true)`.
    pub unsafe fn launch_stage_d2h(
        &mut self,
        slot: usize,
        request: u64,
        dev_addr: usize,
        host_dst: *mut c_void,
        length: usize,
    ) -> Result<()> {
        if slot >= STAGE_EVENTS || dev_addr == 0 || host_dst.is_null() || length == 0 {
            return Err(Error::InvalidArg("GPU stage D2H range"));
        }
        if self.stage_tx_pending[slot].is_some() {
            return Err(Error::Exhausted);
        }
        self.ensure_device()?;
        // SAFETY: caller guarantees live device/host ranges for `length` bytes on `tx_stream`.
        unsafe {
            check((self.f.copy)(
                host_dst,
                dev_addr as *const c_void,
                length,
                2,
                self.tx_stream as *mut c_void,
            ))?;
            if let Err(error) = check((self.f.record)(
                self.stage_tx_events[slot] as *mut c_void,
                self.tx_stream as *mut c_void,
            )) {
                (self.f.stream_sync)(self.tx_stream as *mut c_void);
                return Err(error);
            }
        }
        self.stage_tx_pending[slot] = Some(request);
        Ok(())
    }

    /// Poll completion of an asynchronous stage D2H transfer launched for `(slot, request)`.
    pub fn poll_stage_d2h(&mut self, slot: usize, request: u64) -> Result<bool> {
        if slot >= STAGE_EVENTS || self.stage_tx_pending[slot] != Some(request) {
            return Err(Error::Stale);
        }
        self.ensure_device()?;
        match self.poll_event(self.stage_tx_events[slot], self.tx_stream) {
            Ok(true) => {
                self.stage_tx_pending[slot] = None;
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(err) => {
                self.stage_tx_pending[slot] = None;
                Err(err)
            }
        }
    }

    /// Launch an asynchronous H2D copy directly from a host bulk stage slot into device memory.
    ///
    /// # Safety
    /// `host_src` and `dev_addr` must remain live and non-overlapping for `length` bytes until `poll_stage_h2d` returns `Ok(true)`.
    pub unsafe fn launch_stage_h2d(
        &mut self,
        slot: usize,
        request: u64,
        dev_addr: usize,
        host_src: *const c_void,
        length: usize,
    ) -> Result<()> {
        if slot >= STAGE_EVENTS || dev_addr == 0 || host_src.is_null() || length == 0 {
            return Err(Error::InvalidArg("GPU stage H2D range"));
        }
        if self.stage_rx_pending[slot].is_some() {
            return Err(Error::Exhausted);
        }
        self.ensure_device()?;
        // SAFETY: caller guarantees live host/device ranges for `length` bytes on `rx_stream`.
        unsafe {
            check((self.f.copy)(
                dev_addr as *mut c_void,
                host_src,
                length,
                1,
                self.rx_stream as *mut c_void,
            ))?;
            if let Err(error) = check((self.f.record)(
                self.stage_rx_events[slot] as *mut c_void,
                self.rx_stream as *mut c_void,
            )) {
                (self.f.stream_sync)(self.rx_stream as *mut c_void);
                return Err(error);
            }
        }
        self.stage_rx_pending[slot] = Some(request);
        Ok(())
    }

    /// Poll completion of an asynchronous stage H2D transfer launched for `(slot, request)`.
    pub fn poll_stage_h2d(&mut self, slot: usize, request: u64) -> Result<bool> {
        if slot >= STAGE_EVENTS || self.stage_rx_pending[slot] != Some(request) {
            return Err(Error::Stale);
        }
        self.ensure_device()?;
        match self.poll_event(self.stage_rx_events[slot], self.rx_stream) {
            Ok(true) => {
                self.stage_rx_pending[slot] = None;
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(err) => {
                self.stage_rx_pending[slot] = None;
                Err(err)
            }
        }
    }
}
