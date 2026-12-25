use crate::{
    Error, NodeId, Result,
    fast_hash::FastMap,
    protocol::{CHUNK, FLAG_WITH_IMM, FrameHeader, MAX_ROUTE_PATHS, MAX_VCS, Packet},
};
use std::{collections::VecDeque, time::Instant};
use usb4_stream_hal::StreamTransport;

use super::*;

impl std::fmt::Display for LinkFailureCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::StartupTimeout => "startup-timeout",
            Self::HeartbeatTimeout => "heartbeat-timeout",
            Self::Closed => "closed",
            Self::PollError => "poll-error",
        })
    }
}

pub(super) struct Port {
    pub(super) peer: NodeId,
    pub(super) cost_scale_fp: u64,
    pub(super) backend: Box<dyn StreamTransport>,
    pub(super) ready: bool,
    pub(super) nonce: u64,
    pub(super) peer_nonce: Option<u64>,
    pub(super) last_probe: Instant,
    pub(super) last_pong: Instant,
    pub(super) last_transfer: Option<Instant>,
    pub(super) challenge: u64,
    pub(super) pending_challenge: Option<u64>,
    pub(super) control: VecDeque<Packet>,
    pub(super) link_control: VecDeque<Packet>,
    pub(super) tx_vc: [VecDeque<Packet>; MAX_VCS],
    pub(super) incoming_vc: [VecDeque<Packet>; MAX_VCS],
    pub(super) incoming_control: VecDeque<Packet>,
    pub(super) credits: [usize; MAX_VCS],
    pub(super) receive_credits: [usize; MAX_VCS],
    pub(super) pending_credit_return: [usize; MAX_VCS],
    pub(super) vc_turn: usize,
    pub(super) inflight_bytes: u64,
    pub(super) control_burst: usize,
    pub(super) data_tx_bytes: u64,
    pub(super) data_rx_bytes: u64,
}

impl Port {
    #[inline]
    pub(super) fn weighted_queue_cost(&self, num_vcs: usize) -> u64 {
        let queued = self.tx_vc[..num_vcs]
            .iter()
            .map(|q| q.len() as u64)
            .sum::<u64>()
            * CHUNK as u64
            + self.inflight_bytes;
        if let Some(prod) = queued.checked_mul(self.cost_scale_fp) {
            prod >> 20
        } else {
            ((queued as u128).saturating_mul(self.cost_scale_fp as u128) >> 20) as u64
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct SelectedPort {
    pub(super) port_idx: usize,
    pub(super) vc: usize,
    pub(super) path_id: usize,
    pub(super) assigned: Option<(usize, u8)>,
}

#[derive(Default)]
pub(super) struct BlockedHops {
    pub(super) hops: [NodeId; 16],
    pub(super) count: usize,
    pub(super) overflow: bool,
}

impl BlockedHops {
    #[inline]
    pub(super) fn is_blocked(&self, next_hop: Option<NodeId>) -> bool {
        self.overflow || next_hop.is_some_and(|n| self.hops[..self.count].contains(&n))
    }

    #[inline]
    pub(super) fn record(&mut self, next_hop: Option<NodeId>) {
        if let Some(n) = next_hop
            && self.count < self.hops.len()
        {
            self.hops[self.count] = n;
            self.count += 1;
        } else {
            self.overflow = true;
        }
    }
}

pub(super) type AssignmentKey = (u32, u32, u64, u64, u16);

#[inline]
pub(super) fn can_assign_packet(
    _assignments: &FastMap<AssignmentKey, (usize, u8)>,
    _header: &FrameHeader,
    _assigned_port: Option<(usize, u8)>,
) -> bool {
    true
}

#[inline]
pub(super) fn update_assignments(
    assignments: &mut FastMap<AssignmentKey, (usize, u8)>,
    assignments_order: &mut VecDeque<AssignmentKey>,
    header: &FrameHeader,
    port_idx: usize,
    path_id: usize,
    assigned_port: Option<(usize, u8)>,
) {
    if header.kind.is_data_plane() && header.total <= CHUNK as u64 {
        let key = (
            header.source,
            header.destination,
            header.connection,
            header.request,
            header.kind as u16,
        );
        if header.offset + header.length as u64 == header.total {
            if assigned_port.is_some() {
                assignments.remove(&key);
            }
        } else if assigned_port.is_none() {
            while assignments.len() >= 2048 {
                if let Some(old) = assignments_order.pop_front() {
                    assignments.remove(&old);
                } else {
                    break;
                }
            }
            if assignments.insert(key, (port_idx, path_id as u8)).is_none() {
                assignments_order.push_back(key);
            }
        }
    }
}

pub(super) struct RouteTable {
    pub(super) num_vcs: usize,
    pub(super) peer_ports: FastMap<NodeId, Vec<usize>>,
    pub(super) peer_ports_flat: Vec<Vec<usize>>,
    pub(super) tx_routes: FastMap<(NodeId, NodeId, u8), (NodeId, u8)>,
    pub(super) rx_routes: FastMap<(NodeId, NodeId, u8), (NodeId, u8)>,
    pub(super) tx_path_counts: FastMap<(NodeId, NodeId), u8>,
    pub(super) route_stride: usize,
    pub(super) tx_routes_flat: Vec<Option<(NodeId, u8)>>,
    pub(super) rx_routes_flat: Vec<Option<(NodeId, u8)>>,
    pub(super) tx_path_counts_flat: Vec<u8>,
}

pub(super) fn port_ref<'a>(
    left: &'a [Port],
    ingress_idx: usize,
    right: &'a [Port],
    idx: usize,
) -> Option<&'a Port> {
    if idx < ingress_idx {
        left.get(idx)
    } else if idx > ingress_idx {
        right.get(idx - ingress_idx - 1)
    } else {
        None
    }
}

pub(super) fn port_mut<'a>(
    left: &'a mut [Port],
    ingress_idx: usize,
    right: &'a mut [Port],
    idx: usize,
) -> Option<&'a mut Port> {
    if idx < ingress_idx {
        left.get_mut(idx)
    } else if idx > ingress_idx {
        right.get_mut(idx - ingress_idx - 1)
    } else {
        None
    }
}

impl RouteTable {
    pub(super) fn flat_pair(&self, src: NodeId, dst: NodeId) -> Option<usize> {
        (self.route_stride > 0
            && (src as usize) < self.route_stride
            && (dst as usize) < self.route_stride)
            .then_some(src as usize * self.route_stride + dst as usize)
    }

    pub(super) fn find_route(
        &self,
        flat: &[Option<(NodeId, u8)>],
        map: &FastMap<(NodeId, NodeId, u8), (NodeId, u8)>,
        src: NodeId,
        dst: NodeId,
        path_id: usize,
    ) -> Option<(NodeId, usize)> {
        if path_id >= MAX_ROUTE_PATHS {
            return None;
        }
        let entry = if let Some(pair) = self.flat_pair(src, dst) {
            flat[pair * MAX_ROUTE_PATHS + path_id]
        } else {
            map.get(&(src, dst, path_id as u8)).copied()
        };
        entry.map(|(hop, vc)| (hop, vc as usize))
    }

    pub(super) fn tx_route(
        &self,
        src: NodeId,
        dst: NodeId,
        path_id: usize,
    ) -> Option<(NodeId, usize)> {
        self.find_route(&self.tx_routes_flat, &self.tx_routes, src, dst, path_id)
    }

    pub(super) fn rx_route(
        &self,
        src: NodeId,
        dst: NodeId,
        path_id: usize,
    ) -> Option<(NodeId, usize)> {
        self.find_route(&self.rx_routes_flat, &self.rx_routes, src, dst, path_id)
    }

    pub(super) fn path_count(&self, src: NodeId, dst: NodeId) -> usize {
        if let Some(pair) = self.flat_pair(src, dst) {
            self.tx_path_counts_flat[pair] as usize
        } else {
            self.tx_path_counts.get(&(src, dst)).copied().unwrap_or(0) as usize
        }
    }

    pub(super) fn peer_order(&self, peer: NodeId) -> Result<&[usize]> {
        if (peer as usize) < self.peer_ports_flat.len()
            && !self.peer_ports_flat[peer as usize].is_empty()
        {
            Ok(&self.peer_ports_flat[peer as usize])
        } else {
            self.peer_ports
                .get(&peer)
                .filter(|o| !o.is_empty())
                .map(Vec::as_slice)
                .ok_or(Error::Disconnected)
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn select_port(
        &self,
        left: &[Port],
        ingress_idx: usize,
        right: &[Port],
        node: NodeId,
        routes: &Routes,
        depth: usize,
        assignments: &FastMap<AssignmentKey, (usize, u8)>,
        header: &FrameHeader,
    ) -> Result<Option<SelectedPort>> {
        let data = header.kind.is_data_plane();
        // Keep strictly ordered QP control/immediate frames pinned to one lane, while allowing
        // request-keyed responses/requests (`Ack`, `Grant`, `RdmaWriteAck`, `RdmaReadReq`) to
        // pick the lowest-queue-cost lane and avoid bulk head-of-line blocking.
        let ordered_on_link = header.connection != 0
            && (matches!(
                header.kind,
                crate::protocol::Kind::Open
                    | crate::protocol::Kind::OpenAck
                    | crate::protocol::Kind::Close
                    | crate::protocol::Kind::Rts
                    | crate::protocol::Kind::Error
            ) || (data && (header.flags & FLAG_WITH_IMM) != 0 && header.total <= CHUNK as u64));
        let assigned = if data && header.total <= CHUNK as u64 && !assignments.is_empty() {
            let key = (
                header.source,
                header.destination,
                header.connection,
                header.request,
                header.kind as u16,
            );
            assignments.get(&key).copied()
        } else {
            None
        };

        if header.source == node {
            let path_count = self.path_count(node, header.destination);
            if path_count == 0 {
                let _ = routes
                    .next_on_path(header.source, header.destination, 0, node)?
                    .ok_or(Error::Protocol("cannot send to self"))?;
                unreachable!()
            }
            if !data {
                let path_id = if header.connection != 0 {
                    (header.connection as usize) % path_count
                } else {
                    0
                };
                let (next, vc) = self
                    .tx_route(node, header.destination, path_id)
                    .ok_or_else(|| Error::Config("unknown route".into()))?;
                let order = self.peer_order(next)?;
                let count = order.len();
                let fixed = ordered_on_link.then_some((header.connection % count as u64) as usize);
                let mut selected = None;
                let mut score = (u64::MAX, u64::MAX);
                for (ordinal, &port_idx) in order.iter().enumerate() {
                    if fixed.is_some_and(|x| x != ordinal) {
                        continue;
                    }
                    let p = port_ref(left, ingress_idx, right, port_idx)
                        .ok_or(Error::Protocol("routing loop"))?;
                    if !p.ready || p.control.len() >= depth * 4 {
                        continue;
                    }
                    let cost = p.weighted_queue_cost(self.num_vcs);
                    let candidate = (cost, p.data_tx_bytes);
                    if candidate < score {
                        score = candidate;
                        selected = Some(port_idx);
                    }
                }
                return Ok(selected.map(|port_idx| SelectedPort {
                    port_idx,
                    vc,
                    path_id,
                    assigned,
                }));
            }

            if let Some((assigned_port, assigned_path)) = assigned {
                let (_, vc) = self
                    .tx_route(node, header.destination, assigned_path as usize)
                    .ok_or_else(|| Error::Config("unknown route".into()))?;
                let p = port_ref(left, ingress_idx, right, assigned_port)
                    .ok_or(Error::Protocol("routing loop"))?;
                if p.ready && p.tx_vc[vc].len() < depth {
                    return Ok(Some(SelectedPort {
                        port_idx: assigned_port,
                        vc,
                        path_id: assigned_path as usize,
                        assigned,
                    }));
                }
                return Ok(None);
            }

            let multi = header.total > CHUNK as u64;
            let chunk_idx = if multi {
                header.offset as usize / CHUNK
            } else {
                0
            };
            let pref_path = if multi { chunk_idx % path_count } else { 0 };
            let fixed_path = (!multi && header.connection != 0)
                .then_some((header.connection as usize) % path_count);
            let mut selected = None;
            let mut score = (true, true, true, u64::MAX, u64::MAX);
            for path_id in 0..path_count {
                if fixed_path.is_some_and(|p| p != path_id) {
                    continue;
                }
                let (next, vc) = self
                    .tx_route(node, header.destination, path_id)
                    .ok_or_else(|| Error::Config("unknown route".into()))?;
                let order = self.peer_order(next)?;
                let count = order.len();
                let fixed_link =
                    ordered_on_link.then_some((header.connection % count as u64) as usize);
                let pref_link = if multi {
                    (chunk_idx / path_count) % count
                } else {
                    0
                };
                for (ordinal, &port_idx) in order.iter().enumerate() {
                    if fixed_link.is_some_and(|x| x != ordinal) {
                        continue;
                    }
                    let p = port_ref(left, ingress_idx, right, port_idx)
                        .ok_or(Error::Protocol("routing loop"))?;
                    if !p.ready || p.tx_vc[vc].len() >= depth {
                        continue;
                    }
                    let cost = p.weighted_queue_cost(self.num_vcs);
                    let credit_stalled = p.credits[vc] == 0;
                    let candidate = (
                        credit_stalled,
                        multi && path_id != pref_path,
                        multi && ordinal != pref_link,
                        cost,
                        p.data_tx_bytes,
                    );
                    if candidate < score {
                        score = candidate;
                        selected = Some((port_idx, vc, path_id));
                    }
                }
            }
            return Ok(selected.map(|(port_idx, vc, path_id)| SelectedPort {
                port_idx,
                vc,
                path_id,
                assigned,
            }));
        }

        // Forwarding path: route_path and VC are already determined by the wire header.
        let path_id = header.route_path();
        let (next, vc) = match self.tx_route(header.source, header.destination, path_id) {
            Some(entry) => entry,
            None => {
                let _ = routes
                    .next_on_path(header.source, header.destination, path_id, node)?
                    .ok_or(Error::Protocol("cannot send to self"))?;
                unreachable!()
            }
        };
        if data && header.virtual_channel() != vc {
            return Err(Error::Protocol("incorrect traffic class"));
        }
        let order = self.peer_order(next)?;
        let count = order.len();
        let fixed = ordered_on_link.then_some((header.connection % count as u64) as usize);
        let stripe = (data && header.total > CHUNK as u64)
            .then_some((header.offset as usize / CHUNK) % count);
        let mut selected = None;
        let mut score = (true, true, u64::MAX, u64::MAX);
        for (ordinal, &port_idx) in order.iter().enumerate() {
            if fixed.is_some_and(|x| x != ordinal) || assigned.is_some_and(|(ap, _)| ap != port_idx)
            {
                continue;
            }
            let p = port_ref(left, ingress_idx, right, port_idx)
                .ok_or(Error::Protocol("routing loop"))?;
            if !p.ready
                || (data && p.tx_vc[vc].len() >= depth)
                || (!data && p.control.len() >= depth * 4)
            {
                continue;
            }
            let cost = p.weighted_queue_cost(self.num_vcs);
            let credit_stalled = data && p.credits[vc] == 0;
            let candidate = (
                credit_stalled,
                stripe.is_some_and(|preferred| ordinal != preferred),
                cost,
                p.data_tx_bytes,
            );
            if candidate < score {
                score = candidate;
                selected = Some(port_idx);
            }
        }
        Ok(selected.map(|port_idx| SelectedPort {
            port_idx,
            vc,
            path_id,
            assigned,
        }))
    }
}
