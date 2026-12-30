use super::*;

impl Fabric {
    fn enqueue_control(&mut self, port: usize, h: FrameHeader, payload: &[u8]) -> Result<()> {
        let p = &mut self.ports[port];
        if p.link_control.iter().any(|q| {
            q.header.kind == h.kind && q.header.request == h.request && q.header.aux == h.aux
        }) {
            return Ok(());
        }
        if p.link_control.len() >= self.depth.max(16) * 2 {
            return Err(Error::Exhausted);
        }
        p.link_control.push_back(Packet::new(h, payload)?);
        Ok(())
    }

    pub(super) fn handshake(&mut self, i: usize, packet: &Packet, now: Instant) -> Result<()> {
        let num_vcs = self.route_table.num_vcs;
        let p = &mut self.ports[i];
        let h = packet.header;
        if h.source != p.peer
            || h.destination != self.node
            || h.request == 0
            || packet.data() != self.routes.digest
            || (h.kind == Kind::HelloAck && h.aux != p.nonce)
            || p.peer_nonce.is_some_and(|n| n != h.request)
        {
            return Err(Error::Protocol("peer incarnation/identity/topology"));
        }
        if p.peer_nonce.is_none() {
            p.peer_nonce = Some(h.request);
            p.receive_credits[..num_vcs].fill(self.depth);
        }
        if h.kind == Kind::HelloAck && !p.ready {
            p.ready = true;
            p.credits[..num_vcs].fill(self.depth);
            p.last_pong = now;
            p.last_probe = now;
        }
        if h.kind == Kind::Hello {
            let mut ack =
                FrameHeader::control(Kind::HelloAck, self.node, p.peer, self.routes.epoch);
            ack.request = p.nonce;
            ack.aux = h.request;
            let digest = self.routes.digest;
            self.enqueue_control(i, ack, &digest)?;
        }
        Ok(())
    }

    pub(super) fn heartbeat(&mut self, i: usize, h: FrameHeader, now: Instant) -> Result<()> {
        let p = &mut self.ports[i];
        if h.source != p.peer
            || h.destination != self.node
            || Some(h.request) != p.peer_nonce
            || h.offset != p.nonce
            || h.aux == 0
        {
            return Err(Error::Protocol("heartbeat identity"));
        }
        if h.kind == Kind::Pong {
            if p.pending_challenge == Some(h.aux) {
                p.pending_challenge = None;
                p.last_pong = now;
            } else if h.aux > p.challenge {
                return Err(Error::Protocol("unsolicited heartbeat response"));
            }
        } else {
            let mut reply = FrameHeader::control(Kind::Pong, self.node, p.peer, self.routes.epoch);
            reply.request = p.nonce;
            reply.offset = h.request;
            reply.aux = h.aux;
            self.enqueue_control(i, reply, &[])?;
        }
        Ok(())
    }

    pub(super) fn timers(&mut self, now: Instant) -> Result<()> {
        if self.last_timers_check == Some(now) {
            return Ok(());
        }
        self.last_timers_check = Some(now);
        let interval = (self.startup_timeout / 4).max(Duration::from_millis(1));
        for i in 0..self.ports.len() {
            let p = &mut self.ports[i];
            if p.ready && now.saturating_duration_since(p.last_pong) >= self.startup_timeout {
                self.record_link_failure(i, LinkFailureCause::HeartbeatTimeout);
                return Err(Error::Timeout);
            }
            let interval = if p.ready
                && p.last_transfer
                    .is_some_and(|t| now.saturating_duration_since(t) < Duration::from_secs(1))
            {
                interval.min(self.active_probe_interval)
            } else {
                interval
            };
            if now.saturating_duration_since(p.last_probe) < interval {
                continue;
            }
            p.last_probe = now;
            let mut h = FrameHeader::control(
                if p.ready { Kind::Ping } else { Kind::Hello },
                self.node,
                p.peer,
                self.routes.epoch,
            );
            h.request = p.nonce;
            if p.ready {
                if p.pending_challenge.is_none() {
                    p.challenge = p.challenge.checked_add(1).ok_or(Error::Exhausted)?;
                    p.pending_challenge = Some(p.challenge);
                }
                h.aux = p.challenge;
                h.offset = p.peer_nonce.unwrap();
                self.enqueue_control(i, h, &[])?;
            } else {
                let digest = self.routes.digest;
                self.enqueue_control(i, h, &digest)?;
            }
        }
        Ok(())
    }
}
