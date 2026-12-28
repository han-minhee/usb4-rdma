use crate::{
    Error, NodeId, Result,
    fast_hash::FastMap,
    protocol::{CHUNK, FLAG_WITH_IMM, FrameHeader, MAX_ROUTE_PATHS, MAX_VCS, Packet},
};
use std::{collections::VecDeque, time::Instant};
use usb4_stream_hal::{StreamTransport, TransportKind};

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
    pub(super) tx_speed_mbps: u32,
    pub(super) rx_speed_mbps: u32,
    pub(super) transport_kind: TransportKind,
    pub(super) controller_group: u64,
    pub(super) credit_threshold: usize,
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

    #[inline]
    pub(super) fn speed_normalized_tx_bytes(&self) -> u64 {
        ((self.data_tx_bytes as u128).saturating_mul(self.cost_scale_fp as u128) >> 20) as u64
    }
}

pub(super) fn gcd_u32(mut a: u32, mut b: u32) -> u32 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

/// Build a deterministic smooth weighted round-robin (SWRR) index schedule.
pub(super) fn build_swrr_schedule(weights: &[u32], max_len: usize) -> Vec<usize> {
    if weights.is_empty() {
        return Vec::new();
    }
    if weights.len() == 1 {
        return vec![0];
    }
    let mut g = 0u32;
    for &w in weights {
        g = gcd_u32(g, w.max(1));
    }
    let mut norm: Vec<i64> = weights
        .iter()
        .map(|&w| (w.max(1) / g.max(1)) as i64)
        .collect();
    let total: i64 = norm.iter().sum();
    if total as usize > max_len {
        let scale = (max_len as f64) / (total as f64);
        norm = norm
            .iter()
            .map(|&w| ((w as f64) * scale).round().max(1.0) as i64)
            .collect();
        while norm.iter().sum::<i64>() as usize > max_len {
            if let Some(idx) = norm
                .iter()
                .enumerate()
                .filter(|&(_, &v)| v > 1)
                .max_by_key(|&(i, &v)| (v, std::cmp::Reverse(i)))
                .map(|(i, _)| i)
            {
                norm[idx] -= 1;
            } else {
                break;
            }
        }
    }
    let weight_sum: i64 = norm.iter().sum();
    let total_len = (weight_sum as usize).max(weights.len());
    let mut current = vec![0i64; norm.len()];
    let mut schedule = Vec::with_capacity(total_len);
    for _ in 0..total_len {
        let mut best = 0usize;
        for i in 0..norm.len() {
            current[i] += norm[i];
            if current[i] > current[best] {
                best = i;
            }
        }
        current[best] -= weight_sum;
        schedule.push(best);
    }
    schedule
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
    bits: [u64; 4],
    overflow: bool,
}

impl BlockedHops {
    #[inline]
    pub(super) fn is_blocked(&self, next_hop: Option<NodeId>) -> bool {
        self.overflow
            || next_hop.is_some_and(|n| {
                let idx = n as usize;
                idx >= 256 || (self.bits[idx / 64] & (1u64 << (idx % 64))) != 0
            })
    }

    #[inline]
    pub(super) fn record(&mut self, next_hop: Option<NodeId>) {
        if let Some(n) = next_hop
            && (n as usize) < 256
        {
            let idx = n as usize;
            self.bits[idx / 64] |= 1u64 << (idx % 64);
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
    pub(super) peer_fast_count: FastMap<NodeId, usize>,
    pub(super) peer_fast_count_flat: Vec<usize>,
    pub(super) peer_stripe_schedule: FastMap<NodeId, Vec<usize>>,
    pub(super) peer_stripe_schedule_flat: Vec<Vec<usize>>,
    pub(super) tx_routes: FastMap<(NodeId, NodeId, u8), (NodeId, u8)>,
    pub(super) rx_routes: FastMap<(NodeId, NodeId, u8), (NodeId, u8)>,
    pub(super) tx_path_counts: FastMap<(NodeId, NodeId), u8>,
    pub(super) path_fast_count: FastMap<(NodeId, NodeId), u8>,
    pub(super) path_stripe_schedule: FastMap<(NodeId, NodeId), Vec<u8>>,
    pub(super) route_stride: usize,
    pub(super) tx_routes_flat: Vec<Option<(NodeId, u8)>>,
    pub(super) rx_routes_flat: Vec<Option<(NodeId, u8)>>,
    pub(super) tx_path_counts_flat: Vec<u8>,
    pub(super) path_fast_count_flat: Vec<u8>,
    pub(super) path_stripe_schedule_flat: Vec<Vec<u8>>,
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

    fn fast_path_count(&self, src: NodeId, dst: NodeId) -> usize {
        let count = if let Some(pair) = self.flat_pair(src, dst) {
            self.path_fast_count_flat[pair] as usize
        } else {
            self.path_fast_count.get(&(src, dst)).copied().unwrap_or(0) as usize
        };
        count.max(1)
    }

    fn path_schedule(&self, src: NodeId, dst: NodeId) -> &[u8] {
        if let Some(pair) = self.flat_pair(src, dst) {
            &self.path_stripe_schedule_flat[pair]
        } else {
            self.path_stripe_schedule
                .get(&(src, dst))
                .map_or(&[], Vec::as_slice)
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

    fn peer_fast_len(&self, peer: NodeId) -> usize {
        let len = if (peer as usize) < self.peer_fast_count_flat.len() {
            self.peer_fast_count_flat[peer as usize]
        } else {
            self.peer_fast_count.get(&peer).copied().unwrap_or(0)
        };
        len.max(1)
    }

    fn peer_schedule(&self, peer: NodeId) -> &[usize] {
        if (peer as usize) < self.peer_stripe_schedule_flat.len() {
            &self.peer_stripe_schedule_flat[peer as usize]
        } else {
            self.peer_stripe_schedule
                .get(&peer)
                .map_or(&[], Vec::as_slice)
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
        // Keep strictly ordered QP control/immediate frames pinned to one fast lane, while
        // allowing request-keyed responses/requests (`Ack`, `Grant`, `RdmaWriteAck`, `RdmaReadReq`)
        // to pick the lowest-queue-cost lane and avoid bulk head-of-line blocking.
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
                let fast_paths = self
                    .fast_path_count(node, header.destination)
                    .min(path_count);
                let path_id = if header.connection != 0 {
                    (header.connection as usize) % fast_paths
                } else {
                    0
                };
                let (next, vc) = self
                    .tx_route(node, header.destination, path_id)
                    .ok_or_else(|| Error::Config("unknown route".into()))?;
                let order = self.peer_order(next)?;
                let fast_count = self.peer_fast_len(next).min(order.len());
                let fixed =
                    ordered_on_link.then_some((header.connection % fast_count as u64) as usize);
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
                    let candidate = (cost, p.speed_normalized_tx_bytes());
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
            let path_sched = self.path_schedule(node, header.destination);
            let pref_path = if multi && !path_sched.is_empty() {
                path_sched[chunk_idx % path_sched.len()] as usize
            } else {
                0
            };
            let fast_paths = self
                .fast_path_count(node, header.destination)
                .min(path_count);
            let fixed_path = (!multi && header.connection != 0)
                .then_some((header.connection as usize) % fast_paths);
            let path_sched_len = path_sched.len().max(1);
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
                let fast_count = self.peer_fast_len(next).min(order.len());
                let fixed_link =
                    ordered_on_link.then_some((header.connection % fast_count as u64) as usize);
                let peer_sched = self.peer_schedule(next);
                let pref_link = if multi && !peer_sched.is_empty() {
                    peer_sched[(chunk_idx / path_sched_len) % peer_sched.len()]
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
                        p.speed_normalized_tx_bytes(),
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
        let fast_count = self.peer_fast_len(next).min(order.len());
        let fixed = ordered_on_link.then_some((header.connection % fast_count as u64) as usize);
        let peer_sched = self.peer_schedule(next);
        let stripe = (data && header.total > CHUNK as u64 && !peer_sched.is_empty())
            .then(|| peer_sched[(header.offset as usize / CHUNK) % peer_sched.len()]);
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
                p.speed_normalized_tx_bytes(),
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
