use super::*;

impl Service {
    pub fn tick(
        &mut self,
        now: Instant,
        check_accept: bool,
        ctrl_mask: u32,
        expire_inbound: bool,
    ) -> Result<bool> {
        let mut progress = {
            let state = &mut self.state;
            self.fabric
                .poll_and_deliver_at(now, |h, payload| state.incoming_raw(h, payload, now))?
        };
        // Push peer responses queued while draining RX (e.g. eager-RTS / RDMA-write ACKs)
        // onto the wire before running client/job bookkeeping for the rest of this tick.
        if !self.state.outgoing.is_empty()
            && Self::flush_outgoing(&mut self.fabric, &mut self.state.outgoing, now)?
        {
            self.fabric.flush_tx()?;
            progress = true;
        }
        if !self.state.read_responders.is_empty()
            && self.state.advance_read_responders(&mut self.fabric, now)?
        {
            self.fabric.flush_tx()?;
            progress = true;
        }
        let mut oob_failed = false;
        if self.fabric.ready()
            && let Some(oob) = self.state.oob.as_mut()
        {
            for _ in 0..16 {
                let n = match oob.device.try_read_packet(&mut oob.scratch) {
                    Ok(Some(n)) => n,
                    Ok(None) => break,
                    Err(_) => {
                        oob_failed = true;
                        break;
                    }
                };
                let Some(dest) =
                    route_ipv4_packet(&oob.scratch[..n], oob.config.prefix, oob.config.local_node)
                else {
                    continue;
                };
                let pkt = &oob.scratch[..n];
                for &peer in &oob.config.peers {
                    if !matches!(dest, OobDest::Broadcast) && dest != OobDest::Node(peer) {
                        continue;
                    }
                    if self.fabric.routes.routes(self.state.node, peer).is_err() {
                        continue;
                    }
                    let h = FrameHeader::control(
                        Kind::OobPacket,
                        self.state.node,
                        peer,
                        self.state.epoch,
                    );
                    match self.fabric.try_send_direct_at(h, n, now, &mut |out| {
                        out.copy_from_slice(pkt);
                        Ok(())
                    }) {
                        Ok(true) => {
                            oob.tx_packets = oob.tx_packets.saturating_add(1);
                            progress = true;
                        }
                        Ok(false) | Err(Error::Exhausted) => {}
                        Err(err) => return Err(err),
                    }
                    if matches!(dest, OobDest::Node(_)) {
                        break;
                    }
                }
            }
        }
        if oob_failed {
            self.state.oob = None;
        }

        if check_accept && let Some(ipc) = self.state.server.accept()? {
            if let Some(i) = self.state.clients.iter().position(Option::is_none) {
                self.state.clients[i] = Some(LocalClient {
                    ipc,
                    jobs: [None; SLOTS],
                    next_seq: 1,
                    active_jobs: 0,
                    pending_dereg_replies: VecDeque::new(),
                    sorted_slots: [0; SLOTS],
                    sorted_len: 0,
                    order_dirty: false,
                });
                self.state.active_clients.push(i);
            }
            progress = true;
        }

        let mut idx = 0;
        while idx < self.state.active_clients.len() {
            let ci = self.state.active_clients[idx];
            if self.state.clients[ci].is_none() {
                idx += 1;
                continue;
            }
            if self.state.clients[ci]
                .as_ref()
                .is_some_and(|c| c.ipc.has_pending_control_tx())
                && self.state.clients[ci]
                    .as_mut()
                    .unwrap()
                    .ipc
                    .flush_control_replies()
                    .is_err()
            {
                self.state.drop_client(ci)?;
                progress = true;
                continue;
            }
            if (ctrl_mask & (1u32 << ci)) != 0 {
                let event = match self.state.clients[ci].as_mut().unwrap().ipc.poll_control() {
                    Ok(ev) => ev,
                    Err(_) => ControlEvent::Disconnected,
                };
                match event {
                    ControlEvent::None => {}
                    ControlEvent::Disconnected => {
                        self.state.drop_client(ci)?;
                        progress = true;
                        continue;
                    }
                    ControlEvent::RegMr { fd, len, access } => {
                        progress = true;
                        let reply = mr_reg_reply(self.state.mrs.register(ci, fd, len, access));
                        if !self.state.reply_or_drop(ci, reply)? {
                            continue;
                        }
                    }
                    ControlEvent::RegDmabufMr { fd, len, access } => {
                        progress = true;
                        let reply =
                            mr_reg_reply(self.state.mrs.register_dmabuf(ci, fd, len, access));
                        if !self.state.reply_or_drop(ci, reply)? {
                            continue;
                        }
                    }
                    ControlEvent::DeregMr { mr_id } => {
                        progress = true;
                        match self.state.mrs.deregister(ci, mr_id) {
                            Ok(true) => {
                                let reply = ControlReply {
                                    status: STATUS_OK,
                                    mr_id,
                                    rkey: 0,
                                };
                                if !self.state.reply_or_drop(ci, reply)? {
                                    continue;
                                }
                            }
                            Ok(false) => {
                                let c = self.state.clients[ci].as_mut().unwrap();
                                if c.pending_dereg_replies.len() >= MAX_CLIENT_MRS {
                                    self.state.drop_client(ci)?;
                                    continue;
                                }
                                c.pending_dereg_replies.push_back(mr_id);
                            }
                            Err(_) => {
                                let reply = ControlReply {
                                    status: STATUS_GENERAL_ERR,
                                    mr_id,
                                    rkey: 0,
                                };
                                if !self.state.reply_or_drop(ci, reply)? {
                                    continue;
                                }
                            }
                        }
                    }
                }
            }

            let mut m = {
                let c = self.state.clients[ci].as_mut().unwrap();
                let _ = c.ipc.poll_doorbell();
                c.ipc.take_posted_mask() & !c.active_jobs
            };
            let mut dropped_client = false;
            while m != 0 {
                let si = m.trailing_zeros() as usize;
                m &= m - 1;
                let claimed = match self.state.clients[ci].as_mut().unwrap().ipc.claim(si) {
                    Ok(opt) => opt,
                    Err(_) => {
                        self.state.drop_client(ci)?;
                        progress = true;
                        dropped_client = true;
                        break;
                    }
                };
                if let Some(mut d) = claimed {
                    progress = true;
                    if d.op == OP_STATS {
                        let mut payload = Vec::new();
                        if d.flags == STATS_LINKS {
                            let count = self.fabric.link_payload_bytes().len();
                            if count > WINDOW / LINK_STATS_BYTES {
                                self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                                continue;
                            }
                            payload.reserve_exact(count * LINK_STATS_BYTES);
                            for (tx, rx) in self.fabric.link_payload_bytes() {
                                payload.extend_from_slice(&tx.to_le_bytes());
                                payload.extend_from_slice(&rx.to_le_bytes());
                            }
                        } else if d.flags == STATS_LINKS_V2 {
                            let stats = self.fabric.link_stats_v2();
                            if stats.len() > WINDOW / LINK_STATS_V2_BYTES {
                                self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                                continue;
                            }
                            payload.reserve_exact(stats.len() * LINK_STATS_V2_BYTES);
                            for stat in &stats {
                                payload.extend_from_slice(&encode_link_stats_v2(stat));
                            }
                        }
                        let (oob_enabled, oob_tx_packets, oob_rx_packets) =
                            match self.state.oob.as_ref() {
                                Some(oob) => (true, oob.tx_packets, oob.rx_packets),
                                None => (false, 0, 0),
                            };
                        let meta = StatsMeta {
                            max_hops: u16::try_from(self.fabric.routes.max_hops())
                                .unwrap_or(u16::MAX),
                            transit_vcs: u16::try_from(self.fabric.routes.transit_vc_count())
                                .unwrap_or(u16::MAX),
                            link_count: u16::try_from(self.fabric.link_count()).unwrap_or(u16::MAX),
                            checksum_full: self.fabric.checksum_mode()
                                == crate::ChecksumMode::FullPayload,
                            oob_enabled,
                        };
                        d.length = payload.len() as u32;
                        d.peer = self.fabric.node;
                        d.connection = self.fabric.transmitted;
                        d.request = self.fabric.received;
                        d.listener = self.fabric.forwarded;
                        d.flags = u32::from(self.fabric.ready());
                        d.total = self.fabric.data_tx_bytes;
                        d.offset = self.fabric.data_rx_bytes;
                        d.rkey = pack_stats_meta(meta);
                        d.remote_offset = oob_tx_packets;
                        d.tag_or_imm = oob_rx_packets;
                        self.state.clients[ci]
                            .as_mut()
                            .unwrap()
                            .ipc
                            .publish(si, d, &payload, COMPLETE)?;
                    } else if d.op == OP_LISTEN {
                        if self.state.listeners.len() >= LIMIT {
                            self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                            continue;
                        }
                        if d.listener >> 32
                            != self.state.clients[ci].as_ref().unwrap().ipc.namespace
                            || self.state.listeners.contains_key(&d.listener)
                        {
                            self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                            continue;
                        }
                        self.state.listeners.insert(d.listener, ci);
                        self.state.clients[ci].as_mut().unwrap().ipc.publish(
                            si,
                            d,
                            &[],
                            COMPLETE,
                        )?;
                    } else {
                        if d.op == OP_CONNECT {
                            if d.peer == self.state.node
                                || self.fabric.routes.routes(self.state.node, d.peer).is_err()
                            {
                                self.state.complete(ci, si, d, STATUS_GENERAL_ERR)?;
                                continue;
                            }
                            d.connection = self.state.next_id()?;
                            d.listener = d.total;
                        }
                        let client = self.state.clients[ci].as_mut().unwrap();
                        let seq = client.next_seq;
                        client.next_seq += 1;
                        client.set_job(
                            si,
                            Some(Job {
                                d,
                                seq,
                                phase: 0,
                                started: now,
                                cursor: 0,
                                progress: 0,
                                limit: 0,
                                received: 0,
                                mr_pinned: false,
                            }),
                        );
                    }
                }
            }
            if !dropped_client {
                idx += 1;
            }
        }

        for _ in 0..128 {
            let Some(p) = self.fabric.receive()? else {
                break;
            };
            self.state.incoming_raw(p.header, p.data(), now)?;
            progress = true;
        }

        if expire_inbound && !self.state.inbound_writes.is_empty() {
            let timeout = self.state.timeout;
            self.state
                .inbound_writes
                .retain(|_, w| now.saturating_duration_since(w.started) <= timeout);
        }

        if !self.state.read_responders.is_empty()
            && self.state.advance_read_responders(&mut self.fabric, now)?
        {
            self.fabric.flush_tx()?;
            progress = true;
        }

        let mut i = 0;
        while i < self.state.active_clients.len() {
            let ci = self.state.active_clients[i];
            let Some(c) = self.state.clients[ci].as_mut() else {
                i += 1;
                continue;
            };
            if c.active_jobs == 0 {
                i += 1;
                continue;
            }
            let mut dropped_client = false;
            if c.active_jobs.is_power_of_two() {
                let si = c.active_jobs.trailing_zeros() as usize;
                if let Some(job) = c.jobs[si] {
                    let (progressed, dropped) = self.step_job(ci, si, job, now, expire_inbound)?;
                    progress |= progressed;
                    dropped_client = dropped;
                }
                if !dropped_client {
                    i += 1;
                }
                continue;
            }
            // Process active jobs in cached deterministic submission order (`op.id` for `OP_RECV`,
            // daemon intake `seq` otherwise) so wrapped IPC slot indices never reorder receives.
            let mut local_slots = [0u8; SLOTS];
            let count = {
                let slice = c.sorted_active_slots();
                let n = slice.len();
                local_slots[..n].copy_from_slice(slice);
                n
            };
            for &si_u8 in &local_slots[..count] {
                let si = si_u8 as usize;
                let Some(job) = self.state.clients[ci].as_ref().and_then(|c| c.jobs[si]) else {
                    continue;
                };
                let (progressed, dropped) = self.step_job(ci, si, job, now, expire_inbound)?;
                progress |= progressed;
                if dropped {
                    dropped_client = true;
                    break;
                }
            }
            if !dropped_client {
                i += 1;
            }
        }

        progress |= Self::flush_outgoing(&mut self.fabric, &mut self.state.outgoing, now)?;

        self.fabric.flush_tx()?;

        Ok(progress)
    }

    fn step_job(
        &mut self,
        ci: usize,
        si: usize,
        job: Job,
        now: Instant,
        expire_inbound: bool,
    ) -> Result<(bool, bool)> {
        let idle_wait = job.d.op == OP_ACCEPT || (job.d.op == OP_RECV && job.phase == 0);
        if !idle_wait
            && expire_inbound
            && now.saturating_duration_since(job.started) > self.state.timeout
        {
            eprintln!(
                "IPC operation timed out (op={}, phase={}, peer={}, connection={})",
                job.d.op, job.phase, job.d.peer, job.d.connection
            );
            self.state.drop_client(ci)?;
            return Ok((true, true));
        }
        Ok((
            self.state.advance(&mut self.fabric, ci, si, job, now)?,
            false,
        ))
    }

    fn flush_outgoing(
        fabric: &mut Fabric,
        outgoing: &mut VecDeque<FrameHeader>,
        now: Instant,
    ) -> Result<bool> {
        if outgoing.is_empty() {
            return Ok(false);
        }
        let mut progress = false;
        let mut blocked = [0u64; 4];
        let mut blocked_overflow = false;
        for _ in 0..outgoing.len() {
            let h = outgoing.pop_front().expect("bounded queue iteration");
            let dst = h.destination as usize;
            let is_blocked =
                blocked_overflow || dst >= 256 || (blocked[dst / 64] & (1u64 << (dst % 64))) != 0;
            if is_blocked {
                outgoing.push_back(h);
            } else if fabric.try_send_direct_at(h, 0, now, &mut |_| Ok(()))? {
                progress = true;
            } else {
                if dst < 256 {
                    blocked[dst / 64] |= 1u64 << (dst % 64);
                } else {
                    blocked_overflow = true;
                }
                outgoing.push_back(h);
            }
        }
        Ok(progress)
    }
}
