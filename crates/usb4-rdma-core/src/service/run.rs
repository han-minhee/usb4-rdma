use super::*;

impl Service {
    pub fn run(self, spin_us: u64, stopping: impl Fn() -> bool) -> Result<()> {
        self.run_with_link_failure_report(spin_us, stopping, |_| {})
    }

    /// Runs the service and reports link-specific evidence on terminal failure when available.
    pub fn run_with_link_failure_report(
        self,
        spin_us: u64,
        stopping: impl Fn() -> bool,
        report_failure: impl FnOnce(LinkFailure),
    ) -> Result<()> {
        self.run_with_stop_barrier(
            spin_us,
            stopping,
            report_failure,
            None::<fn() -> Result<()>>,
        )
    }

    /// Runs the private daemon supervisor's stop barrier with link descriptors still held.
    /// A terminal error from the final transport poll takes precedence over the barrier.
    #[doc(hidden)]
    pub fn run_with_stop_barrier(
        mut self,
        spin_us: u64,
        stopping: impl Fn() -> bool,
        report_failure: impl FnOnce(LinkFailure),
        stop_barrier: Option<impl FnOnce() -> Result<()>>,
    ) -> Result<()> {
        #[cfg(target_os = "linux")]
        // SAFETY: PR_SET_TIMERSLACK takes only scalar integer arguments and no pointers.
        unsafe {
            libc::prctl(libc::PR_SET_TIMERSLACK, 1, 0, 0, 0);
        }
        let budget = Duration::from_micros(spin_us);
        let mut active = Instant::now();
        let link_fds = self.fabric.link_port_fds();
        let mut pollfds: Vec<libc::pollfd> = Vec::with_capacity(1 + link_fds.len() + 32);
        let mut ctrlfds: Vec<libc::pollfd> = Vec::with_capacity(1 + 32);
        let mut force_fd_check = true;
        let mut last_ctrl_poll = Instant::now();
        let mut last_expire = last_ctrl_poll;
        let mut last_now = last_expire;
        let mut idle_spins: u32 = 0;
        let mut active_ticks: u32 = 0;
        let mut spinning = true;

        loop {
            if stopping() {
                if let Some(stop_barrier) = stop_barrier {
                    let stop = self.tick(Instant::now(), false, 0, false).and_then(|_| {
                        if !self.fabric.ready() {
                            return Err(Error::Protocol("shutdown barrier requires ready fabric"));
                        }
                        stop_barrier()
                    });
                    if let Err(error) = stop {
                        return self.fail(error, report_failure);
                    }
                }
                for &ci in &self.state.active_clients {
                    if let Some(c) = self.state.clients[ci].as_mut() {
                        c.ipc.fail_all(STATUS_CONNECTION_CLOSED);
                    }
                }
                return self.fabric.shutdown();
            }

            let mut check_accept = false;
            let mut ctrl_mask: u32 = 0;
            if force_fd_check
                || last_now.saturating_duration_since(last_ctrl_poll) >= Duration::from_micros(500)
            {
                force_fd_check = false;
                last_ctrl_poll = last_now;
                ctrlfds.clear();
                ctrlfds.push(libc::pollfd {
                    fd: self.state.server.raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                });
                for &ci in &self.state.active_clients {
                    if let Some(c) = self.state.clients[ci].as_ref() {
                        ctrlfds.push(libc::pollfd {
                            fd: c.ipc.raw_fd(),
                            events: libc::POLLIN,
                            revents: 0,
                        });
                    }
                }
                // SAFETY: ctrlfds points to initialized pollfd entries of length ctrlfds.len().
                let ready = unsafe { libc::poll(ctrlfds.as_mut_ptr(), ctrlfds.len() as _, 0) };
                if ready > 0 {
                    check_accept = (ctrlfds[0].revents & libc::POLLIN) != 0;
                    for (idx, &ci) in self.state.active_clients.iter().enumerate() {
                        if let Some(pfd) = ctrlfds.get(1 + idx)
                            && pfd.revents != 0
                        {
                            ctrl_mask |= 1u32 << ci;
                        }
                    }
                }
            }

            let now = if check_accept || ctrl_mask != 0 || ((idle_spins | active_ticks) & 15) == 0 {
                let t = Instant::now();
                last_now = t;
                t
            } else {
                last_now
            };
            let expire_inbound =
                now.saturating_duration_since(last_expire) >= Duration::from_millis(50);
            if expire_inbound {
                last_expire = now;
            }

            match self.tick(now, check_accept, ctrl_mask, expire_inbound) {
                Ok(true) => {
                    idle_spins = 0;
                    active_ticks = active_ticks.wrapping_add(1);
                    spinning = true;
                    active = now;
                }
                Ok(false)
                    if spinning
                        && ((idle_spins & 15) != 0
                            || now.saturating_duration_since(active) < budget) =>
                {
                    idle_spins = idle_spins.wrapping_add(1);
                    active_ticks = 0;
                    std::hint::spin_loop();
                }
                Ok(false) => {
                    spinning = false;
                    idle_spins = 0;
                    active_ticks = 0;
                    pollfds.clear();
                    pollfds.push(libc::pollfd {
                        fd: self.state.server.raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    });
                    let link_start = pollfds.len();
                    for &(port_idx, fd) in &link_fds {
                        let mut events = libc::POLLIN;
                        if self.fabric.port_has_pending_tx(port_idx) {
                            events |= libc::POLLOUT;
                        }
                        pollfds.push(libc::pollfd {
                            fd,
                            events,
                            revents: 0,
                        });
                    }
                    let link_end = pollfds.len();
                    let wake_start = pollfds.len();
                    for &ci in &self.state.active_clients {
                        if let Some(c) = self.state.clients[ci].as_ref() {
                            pollfds.push(libc::pollfd {
                                fd: c.ipc.wake_fd(),
                                events: libc::POLLIN,
                                revents: 0,
                            });
                            c.ipc.set_daemon_sleeping(true);
                        }
                    }
                    let ctrl_start = pollfds.len();
                    for &ci in &self.state.active_clients {
                        if let Some(c) = self.state.clients[ci].as_ref() {
                            let mut events = libc::POLLIN;
                            if c.ipc.has_pending_control_tx() {
                                events |= libc::POLLOUT;
                            }
                            pollfds.push(libc::pollfd {
                                fd: c.ipc.raw_fd(),
                                events,
                                revents: 0,
                            });
                        }
                    }
                    let ctrl_end = pollfds.len();
                    if let Some(oob) = self.state.oob.as_ref() {
                        pollfds.push(libc::pollfd {
                            fd: oob.device.raw_fd(),
                            events: libc::POLLIN,
                            revents: 0,
                        });
                    }
                    self.fabric.set_consumer_sleeping(true);
                    let client_posted = self.state.active_clients.iter().any(|&ci| {
                        self.state.clients[ci]
                            .as_ref()
                            .is_some_and(|c| c.ipc.has_doorbell())
                    });
                    let link_pending = self.fabric.has_pending_rx();
                    if client_posted || link_pending {
                        self.fabric.set_consumer_sleeping(false);
                        for &ci in &self.state.active_clients {
                            if let Some(c) = self.state.clients[ci].as_ref() {
                                c.ipc.set_daemon_sleeping(false);
                            }
                        }
                        active = Instant::now();
                        last_now = active;
                        spinning = true;
                        continue;
                    }
                    let ready = {
                        let delay = if link_fds.len() == self.fabric.port_count() {
                            self.fabric
                                .next_timer_delay(now)
                                .min(Duration::from_millis(10))
                        } else {
                            Duration::from_micros(25)
                        };
                        usb4_stream_hal::os::wait_fds(&mut pollfds, delay)?
                    };
                    self.fabric.set_consumer_sleeping(false);
                    if ready > 0 {
                        for (&(port_idx, _), pfd) in
                            link_fds.iter().zip(&pollfds[link_start..link_end])
                        {
                            if pfd.revents & libc::POLLIN != 0 {
                                self.fabric.drain_port_wake(port_idx);
                            }
                        }
                    }
                    let mut wake_idx = wake_start;
                    for &ci in &self.state.active_clients {
                        if let Some(c) = self.state.clients[ci].as_ref() {
                            c.ipc.set_daemon_sleeping(false);
                            if ready > 0 && (pollfds[wake_idx].revents & libc::POLLIN) != 0 {
                                c.ipc.drain_wake();
                            }
                            wake_idx += 1;
                        }
                    }
                    if ready > 0 {
                        active = Instant::now();
                        last_now = active;
                        spinning = true;
                        if pollfds[0].revents != 0
                            || pollfds[ctrl_start..ctrl_end].iter().any(|p| p.revents != 0)
                        {
                            force_fd_check = true;
                        }
                    }
                }
                Err(error) => return self.fail(error, report_failure),
            }
        }
    }

    fn fail(&mut self, error: Error, report_failure: impl FnOnce(LinkFailure)) -> Result<()> {
        for &ci in &self.state.active_clients {
            if let Some(client) = self.state.clients[ci].as_mut() {
                client.ipc.fail_all(STATUS_TRANSPORT_ERR);
            }
        }
        let _ = self.fabric.shutdown();
        if let Some(failure) = self.fabric.link_failure() {
            report_failure(failure);
        }
        Err(error)
    }
}
