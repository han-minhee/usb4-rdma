use crate::{
    Error, NodeId, Result,
    fast_hash::FastMap,
    protocol::{CHUNK, FLAG_WITH_IMM, FrameHeader, MAX_ROUTE_PATHS, MAX_VCS, Packet},
};
use std::{collections::VecDeque, time::Instant};
use usb4_stream_hal::{StreamTransport, TransportKind};

use super::*;

mod select;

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
