use crate::{
    Error, Result,
    protocol::{FLAG_HEADER_CRC, FLAG_ROUTING_MASK, FrameHeader, Kind, Packet, TRANSPORT_FLAGS},
};
use std::time::Instant;
use usb4_stream_hal::memory::TxBufferRef;

use super::super::route_table::*;
use super::super::*;

impl Fabric {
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

    pub(super) fn enqueue_selected(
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

    pub(super) fn return_credit(&mut self, port: usize, class: usize, count: usize) -> Result<()> {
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
}
