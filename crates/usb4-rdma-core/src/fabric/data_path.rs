use crate::{
    Error, NodeId, Result,
    protocol::{
        FLAG_HEADER_CRC, FLAG_ROUTING_MASK, FrameHeader, Kind, MAX_VCS, Packet, TRANSPORT_FLAGS,
    },
};
use std::time::Instant;
use usb4_stream_hal::{Event, memory::TxBufferRef};

use super::route_table::*;
use super::*;

impl Fabric {
    fn initial_hops(&self) -> u32 {
        if self.routes.max_hops() < crate::protocol::DEFAULT_HOPS as usize {
            crate::protocol::DEFAULT_HOPS
        } else {
            crate::protocol::MAX_HOPS
        }
    }

    pub fn try_send(&mut self, mut packet: Packet) -> Result<bool> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        if packet.header.source != self.node || packet.header.epoch != self.routes.epoch {
            return Err(Error::Protocol("local identity/epoch"));
        }
        packet.header.hops = self.initial_hops();
        self.queue(packet)
    }

    /// Encode and submit directly into the backend TX buffer when queues allow,
    /// avoiding an intermediate `PacketPool` allocation and payload copy.
    pub fn try_send_direct(
        &mut self,
        header: FrameHeader,
        length: usize,
        fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<bool> {
        self.try_send_direct_at(header, length, Instant::now(), fill)
    }

    /// Encode and submit directly using a caller-supplied timestamp.
    pub fn try_send_direct_at(
        &mut self,
        mut header: FrameHeader,
        length: usize,
        now: Instant,
        fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<bool> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        if header.source != self.node || header.epoch != self.routes.epoch {
            return Err(Error::Protocol("local identity/epoch"));
        }
        header.hops = self.initial_hops();
        header.length = length as u32;
        header.flags &= !FLAG_ROUTING_MASK;
        header.validate()?;

        let Some(SelectedPort {
            port_idx: i,
            vc,
            path_id,
            assigned: assigned_port,
        }) = self.route_table.select_port(
            &self.ports,
            usize::MAX,
            &[],
            self.node,
            &self.routes,
            self.depth,
            &self.assignments,
            &header,
        )?
        else {
            return Ok(false);
        };
        header.set_routing(vc, path_id);
        self.apply_checksum_flag(&mut header);
        let data = header.kind.is_data_plane();
        let num_vcs = self.route_table.num_vcs;
        let p = &mut self.ports[i];
        let direct_ready = if data {
            p.credits[vc] > 0
                && p.tx_vc[vc].is_empty()
                && p.link_control.is_empty()
                && (p.control.is_empty() || p.control_burst >= 16)
        } else {
            p.link_control.is_empty() && p.control.is_empty() && p.control_burst < 16
        };

        if !can_assign_packet(&self.assignments, &header, assigned_port) {
            return Ok(false);
        }
        if direct_ready
            && if data {
                p.backend.can_submit_data()
            } else {
                p.backend.can_submit_control()
            }
            && p.backend.try_submit_with(&header, fill)?.is_some()
        {
            if !matches!(
                header.kind,
                Kind::Hello | Kind::HelloAck | Kind::Ping | Kind::Pong
            ) {
                p.last_transfer = Some(now);
            }
            p.inflight_bytes += header.wire_len() as u64;
            if data {
                p.credits[vc] -= 1;
                p.vc_turn = (vc + 1) % num_vcs;
                p.control_burst = 0;
            } else {
                p.control_burst += 1;
            }
            if header.counts_data_bytes() {
                self.data_tx_bytes += header.length as u64;
                p.data_tx_bytes += header.length as u64;
            }
            self.transmitted += 1;
            update_assignments(
                &mut self.assignments,
                &mut self.assignments_order,
                &header,
                i,
                path_id,
                assigned_port,
            );
            return Ok(true);
        }

        let packet = match self.pool.packet_with(header, length, fill) {
            Ok(p) => p,
            Err(Error::Exhausted) => return Ok(false),
            Err(e) => return Err(e),
        };
        self.enqueue_selected(packet, i, vc, path_id, assigned_port)
    }

    /// Submit a pre-validated MR subrange zero-copy via scatter-gather `writev` when the
    /// link supports it and `FLAG_HEADER_CRC` is active; otherwise fall back to `fallback_fill`.
    pub fn try_send_zero_copy_at(
        &mut self,
        mut header: FrameHeader,
        buf: TxBufferRef,
        now: Instant,
        fallback_fill: &mut dyn FnMut(&mut [u8]) -> Result<()>,
    ) -> Result<bool> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        if header.source != self.node || header.epoch != self.routes.epoch {
            return Err(Error::Protocol("local identity/epoch"));
        }
        let length = buf.len();
        header.hops = self.initial_hops();
        header.length = length as u32;
        header.flags &= !FLAG_ROUTING_MASK;
        header.validate()?;

        let Some(SelectedPort {
            port_idx: i,
            vc,
            path_id,
            assigned: assigned_port,
        }) = self.route_table.select_port(
            &self.ports,
            usize::MAX,
            &[],
            self.node,
            &self.routes,
            self.depth,
            &self.assignments,
            &header,
        )?
        else {
            return Ok(false);
        };
        header.set_routing(vc, path_id);
        self.apply_checksum_flag(&mut header);
        let data = header.kind.is_data_plane();
        let num_vcs = self.route_table.num_vcs;
        let p = &mut self.ports[i];
        let direct_ready = data
            && p.credits[vc] > 0
            && p.tx_vc[vc].is_empty()
            && p.link_control.is_empty()
            && (p.control.is_empty() || p.control_burst >= 16);

        if !can_assign_packet(&self.assignments, &header, assigned_port) {
            return Ok(false);
        }
        if (header.flags & FLAG_HEADER_CRC) != 0
            && direct_ready
            && p.backend.can_submit_data()
            && p.backend.try_submit_zero_copy(&header, buf)?.is_some()
        {
            p.last_transfer = Some(now);
            p.inflight_bytes += header.wire_len() as u64;
            p.credits[vc] -= 1;
            p.vc_turn = (vc + 1) % num_vcs;
            p.control_burst = 0;
            if header.counts_data_bytes() {
                self.data_tx_bytes += header.length as u64;
                p.data_tx_bytes += header.length as u64;
            }
            self.transmitted += 1;
            update_assignments(
                &mut self.assignments,
                &mut self.assignments_order,
                &header,
                i,
                path_id,
                assigned_port,
            );
            return Ok(true);
        }
        self.try_send_direct_at(header, length, now, fallback_fill)
    }

    /// Check admission before copying a payload chunk into a pooled packet.
    pub fn can_send_data(&self, header: &FrameHeader) -> Result<bool> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        Ok(self
            .route_table
            .select_port(
                &self.ports,
                usize::MAX,
                &[],
                self.node,
                &self.routes,
                self.depth,
                &self.assignments,
                header,
            )?
            .is_some())
    }

    fn queue(&mut self, packet: Packet) -> Result<bool> {
        let Some(SelectedPort {
            port_idx: i,
            vc,
            path_id,
            assigned: assigned_port,
        }) = self.route_table.select_port(
            &self.ports,
            usize::MAX,
            &[],
            self.node,
            &self.routes,
            self.depth,
            &self.assignments,
            &packet.header,
        )?
        else {
            return Ok(false);
        };
        self.enqueue_selected(packet, i, vc, path_id, assigned_port)
    }

    fn enqueue_selected(
        &mut self,
        mut packet: Packet,
        port_idx: usize,
        vc: usize,
        path_id: usize,
        assigned_port: Option<(usize, u8)>,
    ) -> Result<bool> {
        if packet.header.source == self.node {
            packet.header.set_routing(vc, path_id);
        }
        self.apply_checksum_flag(&mut packet.header);
        if !can_assign_packet(&self.assignments, &packet.header, assigned_port) {
            return Ok(false);
        }
        update_assignments(
            &mut self.assignments,
            &mut self.assignments_order,
            &packet.header,
            port_idx,
            path_id,
            assigned_port,
        );
        let p = &mut self.ports[port_idx];
        if packet.header.kind.is_data_plane() {
            p.tx_vc[vc].push_back(packet);
        } else {
            p.control.push_back(packet);
        }
        Ok(true)
    }

    fn return_credit(&mut self, port: usize, class: usize, count: usize) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let p = &mut self.ports[port];
        p.pending_credit_return[class] += count;
        if p.pending_credit_return[class] >= p.credit_threshold {
            let flush = std::mem::take(&mut p.pending_credit_return[class]);
            self.credit(port, class, flush)?;
        }
        Ok(())
    }

    fn credit(&mut self, port: usize, class: usize, count: usize) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        if class >= self.route_table.num_vcs {
            return Err(Error::Protocol("invalid virtual channel"));
        }
        let p = &mut self.ports[port];
        if let Some(existing) = p.link_control.iter_mut().rev().find(|q| {
            q.header.kind == Kind::Credit
                && (q.header.flags & !TRANSPORT_FLAGS) == class as u32
                && q.header.aux + count as u64 <= self.depth as u64
        }) {
            p.receive_credits[class] = p.receive_credits[class]
                .checked_add(count)
                .filter(|&n| n <= self.depth)
                .ok_or(Error::Protocol("receive credit overflow"))?;
            existing.header.aux += count as u64;
            return Ok(());
        }
        let next_credits = p.receive_credits[class]
            .checked_add(count)
            .filter(|&n| n <= self.depth)
            .ok_or(Error::Protocol("receive credit overflow"))?;
        p.receive_credits[class] = next_credits;
        let mut h = FrameHeader::control(Kind::Credit, self.node, p.peer, self.routes.epoch);
        h.flags = class as u32;
        h.aux = count as u64;
        p.link_control.push_back(Packet::new(h, &[])?);
        Ok(())
    }

    pub fn receive(&mut self) -> Result<Option<Packet>> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        if let Some(packet) = self.delivered_control.pop_front() {
            return Ok(Some(packet));
        }
        if let Some((port, p)) = self.delivered.pop_front() {
            if p.header.kind.is_data_plane() {
                self.return_credit(port, p.header.virtual_channel(), 1)?;
            }
            return Ok(Some(p));
        }
        Ok(None)
    }

    pub fn poll(&mut self) -> Result<bool> {
        self.poll_at(Instant::now())
    }

    pub fn poll_and_deliver(
        &mut self,
        mut on_local: impl FnMut(FrameHeader, &[u8]) -> Result<()>,
    ) -> Result<bool> {
        self.poll_with(Instant::now(), Some(&mut on_local))
    }

    pub fn poll_and_deliver_at(
        &mut self,
        now: Instant,
        mut on_local: impl FnMut(FrameHeader, &[u8]) -> Result<()>,
    ) -> Result<bool> {
        self.poll_with(now, Some(&mut on_local))
    }

    pub fn poll_at(&mut self, now: Instant) -> Result<bool> {
        self.poll_with(now, None)
    }

    pub fn flush_tx(&mut self) -> Result<()> {
        for p in &mut self.ports {
            p.backend.flush()?;
        }
        Ok(())
    }

    fn poll_with(&mut self, now: Instant, on_local: Option<LocalRxCallback<'_>>) -> Result<bool> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        let result = if !self.ready()
            && now.saturating_duration_since(self.started) >= self.startup_timeout
        {
            if let Some(index) = self.ports.iter().position(|port| !port.ready) {
                self.record_link_failure(index, LinkFailureCause::StartupTimeout);
            }
            Err(Error::Timeout)
        } else {
            self.progress(now, on_local)
        };
        match result {
            Ok(p) => Ok(p),
            Err(e) => {
                self.failed = true;
                for p in &mut self.ports {
                    let _ = p.backend.shutdown();
                }
                Err(e)
            }
        }
    }

    fn try_select_transit(
        &self,
        header: &FrameHeader,
        blocked: &mut BlockedHops,
    ) -> Result<Option<(u32, SelectedPort, Option<NodeId>)>> {
        let next_hop = self
            .route_table
            .tx_route(header.source, header.destination, header.route_path())
            .map(|(n, _)| n);
        if blocked.is_blocked(next_hop) {
            return Ok(None);
        }
        let Some(next_hops) = header.hops.checked_sub(1).filter(|&hops| hops > 0) else {
            return Err(Error::Protocol("expired hop limit"));
        };
        let Some(selected) = self.route_table.select_port(
            &self.ports,
            usize::MAX,
            &[],
            self.node,
            &self.routes,
            self.depth,
            &self.assignments,
            header,
        )?
        else {
            blocked.record(next_hop);
            return Ok(None);
        };
        Ok(Some((next_hops, selected, next_hop)))
    }

    fn progress(
        &mut self,
        now: Instant,
        mut on_local: Option<LocalRxCallback<'_>>,
    ) -> Result<bool> {
        self.timers(now)?;
        let mut progress = false;
        let num_vcs = self.route_table.num_vcs;
        self.forwarded_ports.clear();

        for i in 0..self.ports.len() {
            let completed = self.ports[i].backend.drain_completed_bytes();
            if completed > 0 {
                self.ports[i].inflight_bytes = self.ports[i]
                    .inflight_bytes
                    .checked_sub(completed)
                    .ok_or(Error::Protocol("completion bytes"))?;
                progress = true;
            }
            let mut credit_delta = [0usize; MAX_VCS];
            if !self.pending_events.is_empty() {
                self.pending_events.clear();
            }

            let polled = {
                let (left, rest) = self.ports.split_at_mut(i);
                let (ingress, right) = rest.split_first_mut().unwrap();
                let node = self.node;
                let epoch = self.routes.epoch;
                let depth = self.depth;
                let routes = &self.routes;
                let route_table = &self.route_table;
                let delivered_empty = self.delivered.is_empty();
                let delivered_control_empty = self.delivered_control.is_empty();
                let assignments = &mut self.assignments;
                let assignments_order = &mut self.assignments_order;
                let f_received = &mut self.received;
                let f_forwarded = &mut self.forwarded;
                let f_transmitted = &mut self.transmitted;
                let f_data_rx = &mut self.data_rx_bytes;
                let f_data_tx = &mut self.data_tx_bytes;
                let forwarded_ports = &mut self.forwarded_ports;
                let events = &mut self.pending_events;

                let peer = ingress.peer;
                let peer_nonce = ingress.peer_nonce;
                let rx_credits = &mut ingress.receive_credits;
                let p_data_rx = &mut ingress.data_rx_bytes;
                let p_last_transfer = &mut ingress.last_transfer;
                let mut incoming_vc_empty: [bool; MAX_VCS] =
                    std::array::from_fn(|vc| vc >= num_vcs || ingress.incoming_vc[vc].is_empty());
                let mut incoming_control_empty = ingress.incoming_control.is_empty();

                let mut on_rx = |h: FrameHeader, payload: &[u8]| -> Result<bool> {
                    if matches!(
                        h.kind,
                        Kind::Hello | Kind::HelloAck | Kind::Ping | Kind::Pong | Kind::Credit
                    ) {
                        return Ok(false);
                    }
                    if h.epoch != epoch {
                        return Err(Error::Protocol("epoch mismatch"));
                    }
                    if peer_nonce.is_none() {
                        return Err(Error::Protocol("traffic before hello"));
                    }
                    let path_id = h.route_path();
                    let (expected_prev, expected_vc) =
                        match route_table.rx_route(h.source, h.destination, path_id) {
                            Some(entry) => entry,
                            None => {
                                routes.verify_previous_on_path(
                                    h.source,
                                    h.destination,
                                    path_id,
                                    node,
                                    peer,
                                )?;
                                unreachable!()
                            }
                        };
                    if expected_prev != peer {
                        return Err(Error::Protocol("unexpected previous hop"));
                    }
                    let data_credit = h.kind.is_data_plane();
                    if data_credit && h.virtual_channel() != expected_vc {
                        return Err(Error::Protocol("incorrect traffic class"));
                    }

                    let mark_deferred =
                        |incoming_vc_empty: &mut [bool; MAX_VCS],
                         incoming_control_empty: &mut bool| {
                            if data_credit {
                                incoming_vc_empty[expected_vc] = false;
                            } else {
                                *incoming_control_empty = false;
                            }
                        };
                    if h.destination == node {
                        let Some(cb) = on_local.as_deref_mut() else {
                            mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                            return Ok(false);
                        };
                        let can_deliver = if data_credit {
                            delivered_empty && incoming_vc_empty[expected_vc]
                        } else {
                            delivered_control_empty && incoming_control_empty
                        };
                        if !can_deliver {
                            mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                            return Ok(false);
                        }
                        *p_last_transfer = Some(now);
                        *f_received += 1;
                        if data_credit {
                            rx_credits[expected_vc] = rx_credits[expected_vc]
                                .checked_sub(1)
                                .ok_or(Error::Protocol("data without hop credit"))?;
                            credit_delta[expected_vc] += 1;
                        }
                        if h.counts_data_bytes() {
                            *f_data_rx += h.length as u64;
                            *p_data_rx += h.length as u64;
                        }
                        cb(h, payload)?;
                        return Ok(true);
                    }

                    // Transit cut-through forwarding directly from RX slab into egress TX ring.
                    let next_hops = h
                        .hops
                        .checked_sub(1)
                        .filter(|&hops| hops > 0)
                        .ok_or(Error::Protocol("expired hop limit"))?;
                    let ingress_empty = if data_credit {
                        incoming_vc_empty[expected_vc]
                    } else {
                        incoming_control_empty
                    };
                    if !ingress_empty {
                        return Ok(false);
                    }
                    if data_credit && rx_credits[expected_vc] == 0 {
                        return Err(Error::Protocol("data without hop credit"));
                    }
                    let Some(SelectedPort {
                        port_idx: egress_idx,
                        vc: tx_vc,
                        path_id: tx_path_id,
                        assigned: assigned_port,
                    }) = route_table.select_port(
                        left,
                        i,
                        right,
                        node,
                        routes,
                        depth,
                        assignments,
                        &h,
                    )?
                    else {
                        mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                        return Ok(false);
                    };
                    if tx_vc != expected_vc || tx_path_id != path_id {
                        return Err(Error::Protocol("incorrect traffic class"));
                    }
                    let egress = port_mut(left, i, right, egress_idx)
                        .ok_or(Error::Protocol("routing loop"))?;
                    let direct_ready = if data_credit {
                        egress.credits[tx_vc] > 0
                            && egress.tx_vc[tx_vc].is_empty()
                            && egress.link_control.is_empty()
                            && (egress.control.is_empty() || egress.control_burst >= 16)
                            && egress.backend.can_submit_data()
                    } else {
                        egress.link_control.is_empty()
                            && egress.control.is_empty()
                            && egress.control_burst < 16
                            && egress.backend.can_submit_control()
                    };
                    if !direct_ready || !can_assign_packet(assignments, &h, assigned_port) {
                        mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                        return Ok(false);
                    }
                    let mut fwd_h = h;
                    fwd_h.hops = next_hops;
                    if egress
                        .backend
                        .try_submit_with(&fwd_h, &mut |out| {
                            out.copy_from_slice(payload);
                            Ok(())
                        })?
                        .is_none()
                    {
                        mark_deferred(&mut incoming_vc_empty, &mut incoming_control_empty);
                        return Ok(false);
                    }

                    *p_last_transfer = Some(now);
                    egress.last_transfer = Some(now);
                    *f_received += 1;
                    *f_forwarded += 1;
                    *f_transmitted += 1;
                    egress.inflight_bytes += fwd_h.wire_len() as u64;
                    if data_credit {
                        rx_credits[expected_vc] -= 1;
                        credit_delta[expected_vc] += 1;
                        egress.credits[tx_vc] -= 1;
                        egress.vc_turn = (tx_vc + 1) % num_vcs;
                        egress.control_burst = 0;
                    } else {
                        egress.control_burst += 1;
                    }
                    if fwd_h.counts_data_bytes() {
                        let bytes = fwd_h.length as u64;
                        *f_data_rx += bytes;
                        *p_data_rx += bytes;
                        *f_data_tx += bytes;
                        egress.data_tx_bytes += bytes;
                    }
                    update_assignments(
                        assignments,
                        assignments_order,
                        &fwd_h,
                        egress_idx,
                        tx_path_id,
                        assigned_port,
                    );
                    if !forwarded_ports.contains(&egress_idx) {
                        forwarded_ports.push(egress_idx);
                    }
                    Ok(true)
                };

                ingress
                    .backend
                    .poll_fast_batch(64, &mut on_rx, &mut |ev| {
                        events.push(ev);
                        Ok(())
                    })
                    .map(|n| n > 0)
            };

            let had_activity = polled.inspect_err(|_| {
                self.record_link_failure(i, LinkFailureCause::PollError);
            })?;
            if had_activity {
                progress = true;
            }
            let mut events = std::mem::take(&mut self.pending_events);
            let event_res = (|| -> Result<()> {
                for event in events.drain(..) {
                    match event {
                        Event::Closed => {
                            self.record_link_failure(i, LinkFailureCause::Closed);
                            return Err(Error::Disconnected);
                        }
                        Event::Sent(_, bytes) => {
                            self.ports[i].inflight_bytes = self.ports[i]
                                .inflight_bytes
                                .checked_sub(bytes as u64)
                                .ok_or(Error::Protocol("completion bytes"))?;
                        }
                        Event::Received(packet) => {
                            let h = packet.header;
                            if !matches!(
                                h.kind,
                                Kind::Hello | Kind::HelloAck | Kind::Ping | Kind::Pong
                            ) {
                                self.ports[i].last_transfer = Some(now);
                            }
                            self.received += 1;
                            if h.epoch != self.routes.epoch {
                                return Err(Error::Protocol("epoch mismatch"));
                            }
                            if matches!(h.kind, Kind::Hello | Kind::HelloAck) {
                                self.handshake(i, &packet, now)?;
                            } else if matches!(h.kind, Kind::Ping | Kind::Pong) {
                                self.heartbeat(i, h, now)?;
                            } else if h.kind == Kind::Credit {
                                if self.ports[i].peer_nonce.is_none() {
                                    return Err(Error::Protocol("credit before hello"));
                                }
                                let credit_class = h.flags & !TRANSPORT_FLAGS;
                                if h.source != self.ports[i].peer
                                    || h.destination != self.node
                                    || (credit_class as usize) >= num_vcs
                                    || h.aux == 0
                                {
                                    return Err(Error::Protocol("credit identity"));
                                }
                                let credit = &mut self.ports[i].credits[credit_class as usize];
                                *credit = credit
                                    .checked_add(h.aux as usize)
                                    .filter(|&n| n <= self.depth)
                                    .ok_or(Error::Protocol("credit overflow"))?;
                            } else {
                                if self.ports[i].peer_nonce.is_none() {
                                    return Err(Error::Protocol("traffic before hello"));
                                }
                                let peer = self.ports[i].peer;
                                let path_id = h.route_path();
                                let (expected_prev, expected_vc) = match self.route_table.rx_route(
                                    h.source,
                                    h.destination,
                                    path_id,
                                ) {
                                    Some(entry) => entry,
                                    None => {
                                        self.routes.verify_previous_on_path(
                                            h.source,
                                            h.destination,
                                            path_id,
                                            self.node,
                                            peer,
                                        )?;
                                        unreachable!()
                                    }
                                };
                                if expected_prev != peer {
                                    return Err(Error::Protocol("unexpected previous hop"));
                                }
                                if h.kind.is_data_plane() {
                                    if h.virtual_channel() != expected_vc {
                                        return Err(Error::Protocol("incorrect traffic class"));
                                    }
                                    let available = &mut self.ports[i].receive_credits[expected_vc];
                                    *available = available
                                        .checked_sub(1)
                                        .ok_or(Error::Protocol("data without hop credit"))?;
                                }
                                if h.counts_data_bytes() {
                                    self.data_rx_bytes += h.length as u64;
                                    self.ports[i].data_rx_bytes += h.length as u64;
                                }
                                let port = &mut self.ports[i];
                                let (queue, limit) = if h.kind.is_data_plane() {
                                    (&mut port.incoming_vc[expected_vc], self.depth * 2)
                                } else {
                                    (&mut port.incoming_control, self.depth * 4)
                                };
                                if queue.len() >= limit {
                                    return Err(Error::Exhausted);
                                }
                                queue.push_back(packet);
                            }
                        }
                    }
                }
                Ok(())
            })();
            events.clear();
            self.pending_events = events;
            event_res?;
            for (class, &delta) in credit_delta[..num_vcs].iter().enumerate() {
                if delta > 0 {
                    self.return_credit(i, class, delta)?;
                }
            }
        }

        // Push cut-through forwarded frames onto their egress transports immediately.
        for idx in 0..self.forwarded_ports.len() {
            let egress_idx = self.forwarded_ports[idx];
            self.ports[egress_idx].backend.flush()?;
        }

        // Pass 2: Drain incoming control and per-VC queues without cross-neighbor HOL blocking.
        for i in 0..self.ports.len() {
            // Drain incoming_control
            {
                let mut local_blocked = false;
                let mut blocked = BlockedHops::default();
                let mut idx = 0usize;
                let mut moved = 0usize;
                while moved < 64 && idx < self.ports[i].incoming_control.len() {
                    let header = self.ports[i].incoming_control[idx].header;
                    if header.destination == self.node {
                        if local_blocked {
                            idx += 1;
                            continue;
                        }
                        if let Some(cb) = on_local.as_deref_mut() {
                            let packet = self.ports[i].incoming_control.remove(idx).unwrap();
                            cb(packet.header, packet.data())?;
                            moved += 1;
                            progress = true;
                        } else if self.delivered_control.len() < self.delivered_control.capacity() {
                            let packet = self.ports[i].incoming_control.remove(idx).unwrap();
                            self.delivered_control.push_back(packet);
                            moved += 1;
                            progress = true;
                        } else {
                            local_blocked = true;
                            idx += 1;
                        }
                    } else {
                        let Some((next_hops, selected, _)) =
                            self.try_select_transit(&header, &mut blocked)?
                        else {
                            idx += 1;
                            continue;
                        };
                        let mut packet = self.ports[i].incoming_control.remove(idx).unwrap();
                        packet.header.hops = next_hops;
                        let enqueued = self.enqueue_selected(
                            packet,
                            selected.port_idx,
                            selected.vc,
                            selected.path_id,
                            selected.assigned,
                        )?;
                        debug_assert!(enqueued);
                        self.forwarded += 1;
                        moved += 1;
                        progress = true;
                    }
                }
            }

            // Drain each data VC independently so a stalled transit VC never blocks direct or other VCs.
            for vc in 0..num_vcs {
                let mut local_blocked = false;
                let mut blocked = BlockedHops::default();
                let mut idx = 0usize;
                let mut moved = 0usize;
                while moved < 64 && idx < self.ports[i].incoming_vc[vc].len() {
                    let header = self.ports[i].incoming_vc[vc][idx].header;
                    if header.destination == self.node {
                        if local_blocked {
                            idx += 1;
                            continue;
                        }
                        if let Some(cb) = on_local.as_deref_mut() {
                            let packet = self.ports[i].incoming_vc[vc].remove(idx).unwrap();
                            cb(packet.header, packet.data())?;
                            self.return_credit(i, vc, 1)?;
                            moved += 1;
                            progress = true;
                        } else if self.delivered.len() < self.delivered.capacity() {
                            let packet = self.ports[i].incoming_vc[vc].remove(idx).unwrap();
                            self.delivered.push_back((i, packet));
                            moved += 1;
                            progress = true;
                        } else {
                            local_blocked = true;
                            idx += 1;
                        }
                    } else {
                        let Some((next_hops, selected, next_hop)) =
                            self.try_select_transit(&header, &mut blocked)?
                        else {
                            idx += 1;
                            continue;
                        };
                        if !can_assign_packet(&self.assignments, &header, selected.assigned) {
                            blocked.record(next_hop);
                            idx += 1;
                            continue;
                        }
                        let mut packet = self.ports[i].incoming_vc[vc].remove(idx).unwrap();
                        packet.header.hops = next_hops;
                        if self.enqueue_selected(
                            packet,
                            selected.port_idx,
                            selected.vc,
                            selected.path_id,
                            selected.assigned,
                        )? {
                            self.forwarded += 1;
                            self.return_credit(i, vc, 1)?;
                            moved += 1;
                            progress = true;
                        } else {
                            return Err(Error::Exhausted);
                        }
                    }
                }
            }
        }

        // Pass 3: Drain buffered TX queues round-robin across VCs with control priority.
        for p in &mut self.ports {
            for _ in 0..64 {
                let mut data_choice = (num_vcs, None);
                if p.backend.can_submit_data() {
                    for step in 0..num_vcs {
                        let vc = (p.vc_turn + step) % num_vcs;
                        if p.credits[vc] > 0
                            && let Some(packet) = p.tx_vc[vc].front()
                        {
                            data_choice = (vc, Some(packet));
                            break;
                        }
                    }
                }
                let first = if let Some(packet) = p.link_control.front() {
                    (num_vcs + 1, Some(packet))
                } else if p.control_burst < 16 || data_choice.1.is_none() {
                    p.control
                        .front()
                        .map_or(data_choice, |packet| (num_vcs, Some(packet)))
                } else {
                    data_choice
                };
                let chosen = if let (class, Some(packet)) = first {
                    if p.backend.try_submit(packet)?.is_some() {
                        Some((class, packet.header))
                    } else if class < num_vcs
                        && let Some(ctrl) = p.control.front()
                        && p.backend.try_submit(ctrl)?.is_some()
                    {
                        Some((num_vcs, ctrl.header))
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some((class, header)) = chosen {
                    if !matches!(
                        header.kind,
                        Kind::Hello | Kind::HelloAck | Kind::Ping | Kind::Pong
                    ) {
                        p.last_transfer = Some(now);
                    }
                    p.inflight_bytes += header.wire_len() as u64;
                    if class == num_vcs + 1 {
                        p.link_control.pop_front();
                    } else if class == num_vcs {
                        p.control.pop_front();
                        p.control_burst += 1;
                    } else {
                        p.tx_vc[class].pop_front();
                        p.credits[class] -= 1;
                        p.vc_turn = (class + 1) % num_vcs;
                        p.control_burst = 0;
                    }
                    self.transmitted += 1;
                    if header.counts_data_bytes() {
                        self.data_tx_bytes += header.length as u64;
                        p.data_tx_bytes += header.length as u64;
                    }
                    progress = true;
                } else {
                    break;
                }
            }
        }
        Ok(progress)
    }
}
