mod routes;

use crate::{
    Error, NodeId, Result,
    config::Cluster,
    fast_hash::FastMap,
    protocol::{
        CHUNK, FLAG_EAGER, FLAG_HEADER_CRC, FLAG_ROUTING_MASK, FLAG_WITH_IMM, FrameHeader, Kind,
        MAX_ROUTE_PATHS, MAX_VCS, Packet, PacketPool, TRANSPORT_FLAGS,
    },
};
pub use routes::{Route, Routes, USB4_MAX_ROUTERS};
use std::{
    collections::{BTreeMap, VecDeque},
    os::fd::RawFd,
    time::{Duration, Instant},
};
use usb4_stream_hal::{Event, StreamTransport};

type LocalRxCallback<'a> = &'a mut dyn FnMut(FrameHeader, &[u8]) -> Result<()>;

/// Wire CRC32 coverage mode for data-plane and inline payload frames.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum ChecksumMode {
    /// Validate header fields only; rely on USB4 RS-FEC, Transport HEC, and PCIe LCRC for bulk payloads.
    #[default]
    HeaderOnly,
    /// Compute software CRC32 over both header and payload bytes.
    FullPayload,
}

/// The event observed on a link when a fabric epoch failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum LinkFailureCause {
    StartupTimeout,
    HeartbeatTimeout,
    Closed,
    PollError,
}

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

/// Local observation of a terminal link failure in a fabric epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct LinkFailure {
    /// Zero-based position in the link list supplied to the fabric.
    pub port: usize,
    pub peer: NodeId,
    pub cause: LinkFailureCause,
}

struct Port {
    peer: NodeId,
    cost_scale_fp: u64,
    backend: Box<dyn StreamTransport>,
    ready: bool,
    nonce: u64,
    peer_nonce: Option<u64>,
    last_probe: Instant,
    last_pong: Instant,
    last_transfer: Option<Instant>,
    challenge: u64,
    pending_challenge: Option<u64>,
    control: VecDeque<Packet>,
    link_control: VecDeque<Packet>,
    tx_vc: [VecDeque<Packet>; MAX_VCS],
    incoming_vc: [VecDeque<Packet>; MAX_VCS],
    incoming_control: VecDeque<Packet>,
    credits: [usize; MAX_VCS],
    receive_credits: [usize; MAX_VCS],
    pending_credit_return: [usize; MAX_VCS],
    vc_turn: usize,
    inflight_bytes: u64,
    control_burst: usize,
    data_tx_bytes: u64,
    data_rx_bytes: u64,
}

impl Port {
    #[inline]
    fn weighted_queue_cost(&self, num_vcs: usize) -> u64 {
        let queued = self.tx_vc[..num_vcs]
            .iter()
            .map(|q| q.len() as u64)
            .sum::<u64>()
            * CHUNK as u64
            + self.inflight_bytes;
        ((queued as u128).saturating_mul(self.cost_scale_fp as u128) >> 20) as u64
    }
}

#[derive(Clone, Copy)]
struct SelectedPort {
    port_idx: usize,
    vc: usize,
    path_id: usize,
    assigned: Option<(usize, u8)>,
}

#[derive(Default)]
struct BlockedHops {
    hops: [NodeId; 16],
    count: usize,
    overflow: bool,
}

impl BlockedHops {
    #[inline]
    fn is_blocked(&self, next_hop: Option<NodeId>) -> bool {
        self.overflow || next_hop.is_some_and(|n| self.hops[..self.count].contains(&n))
    }

    #[inline]
    fn record(&mut self, next_hop: Option<NodeId>) {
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

type AssignmentKey = (u32, u32, u64, u64, u16);

#[inline]
fn can_assign_packet(
    _assignments: &FastMap<AssignmentKey, (usize, u8)>,
    _header: &FrameHeader,
    _assigned_port: Option<(usize, u8)>,
) -> bool {
    true
}

#[inline]
fn update_assignments(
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

struct RouteTable {
    num_vcs: usize,
    peer_ports: FastMap<NodeId, Vec<usize>>,
    peer_ports_flat: Vec<Vec<usize>>,
    tx_routes: FastMap<(NodeId, NodeId, u8), (NodeId, u8)>,
    rx_routes: FastMap<(NodeId, NodeId, u8), (NodeId, u8)>,
    tx_path_counts: FastMap<(NodeId, NodeId), u8>,
    route_stride: usize,
    tx_routes_flat: Vec<Option<(NodeId, u8)>>,
    rx_routes_flat: Vec<Option<(NodeId, u8)>>,
    tx_path_counts_flat: Vec<u8>,
}

fn port_ref<'a>(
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

fn port_mut<'a>(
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
    fn flat_pair(&self, src: NodeId, dst: NodeId) -> Option<usize> {
        (self.route_stride > 0
            && (src as usize) < self.route_stride
            && (dst as usize) < self.route_stride)
            .then_some(src as usize * self.route_stride + dst as usize)
    }

    fn find_route(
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

    fn tx_route(&self, src: NodeId, dst: NodeId, path_id: usize) -> Option<(NodeId, usize)> {
        self.find_route(&self.tx_routes_flat, &self.tx_routes, src, dst, path_id)
    }

    fn rx_route(&self, src: NodeId, dst: NodeId, path_id: usize) -> Option<(NodeId, usize)> {
        self.find_route(&self.rx_routes_flat, &self.rx_routes, src, dst, path_id)
    }

    fn path_count(&self, src: NodeId, dst: NodeId) -> usize {
        if let Some(pair) = self.flat_pair(src, dst) {
            self.tx_path_counts_flat[pair] as usize
        } else {
            self.tx_path_counts.get(&(src, dst)).copied().unwrap_or(0) as usize
        }
    }

    fn peer_order(&self, peer: NodeId) -> Result<&[usize]> {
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
    fn select_port(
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
        let ordered_on_link = header.connection != 0
            && (!data || ((header.flags & FLAG_WITH_IMM) != 0 && header.total <= CHUNK as u64));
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

pub struct Fabric {
    pool: PacketPool,
    pub node: NodeId,
    pub routes: Routes,
    route_table: RouteTable,
    ports: Vec<Port>,
    depth: usize,
    credit_threshold: usize,
    delivered: VecDeque<(usize, Packet)>,
    delivered_control: VecDeque<Packet>,
    failed: bool,
    link_failure: Option<LinkFailure>,
    started: Instant,
    startup_timeout: Duration,
    active_probe_interval: Duration,
    last_timers_check: Option<Instant>,
    assignments: FastMap<AssignmentKey, (usize, u8)>,
    assignments_order: VecDeque<AssignmentKey>,
    pending_events: Vec<Event>,
    forwarded_ports: Vec<usize>,
    checksum_mode: ChecksumMode,
    pub transmitted: u64,
    pub received: u64,
    pub forwarded: u64,
    pub data_tx_bytes: u64,
    pub data_rx_bytes: u64,
}

impl Fabric {
    pub fn new(c: &Cluster, node: NodeId, links: Vec<Box<dyn StreamTransport>>) -> Result<Self> {
        c.node(node)?;
        let routes = Routes::new(c)?;
        let num_vcs = routes.vc_count().clamp(1, MAX_VCS);
        let depth = c.queue_depth;
        // A partially opened bond must never silently shrink the fabric.
        let mut expected = BTreeMap::new();
        for link in &c.links {
            let peer = if link.a == node {
                Some(link.b)
            } else if link.b == node {
                Some(link.a)
            } else {
                None
            };
            if let Some(peer) = peer {
                *expected.entry(peer).or_insert(0usize) += 1;
            }
        }
        let mut actual = BTreeMap::new();
        for link in &links {
            *actual.entry(link.capabilities().peer).or_insert(0usize) += 1;
        }
        if actual != expected {
            return Err(Error::Config(
                "physical links do not match configured peer multiplicity".into(),
            ));
        }
        let mut ports = Vec::new();
        let now = Instant::now();
        for backend in links {
            let caps = backend.capabilities();
            let peer = caps.peer;
            if !c
                .links
                .iter()
                .any(|l| (l.a == node && l.b == peer) || (l.b == node && l.a == peer))
            {
                return Err(Error::Config("unconfigured physical peer".into()));
            }
            let control = VecDeque::with_capacity(depth * 4);
            use std::io::Read;
            let mut link_control = VecDeque::with_capacity(16);
            let mut bytes = [0u8; 8];
            std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
            let nonce = u64::from_le_bytes(bytes).max(1);
            let mut hello = FrameHeader::control(Kind::Hello, node, peer, c.epoch);
            hello.request = nonce;
            link_control.push_back(Packet::new(hello, &routes.digest)?);
            let speed_mbps = caps.speed_mbps.max(1) as u64;
            let tier_num: u128 = match caps.transport_kind {
                usb4_stream_hal::TransportKind::Usb4Ip => 2_000_000,
                usb4_stream_hal::TransportKind::ThunderboltRdma
                | usb4_stream_hal::TransportKind::Usb4Stream
                | usb4_stream_hal::TransportKind::Emulated
                | _ => 1_000_000,
            };
            let cost_scale_fp = ((tier_num << 20) / speed_mbps as u128).max(1) as u64;
            ports.push(Port {
                peer,
                cost_scale_fp,
                backend,
                ready: false,
                nonce,
                peer_nonce: None,
                last_probe: now,
                last_pong: now,
                last_transfer: None,
                challenge: 0,
                pending_challenge: None,
                control,
                link_control,
                tx_vc: std::array::from_fn(|vc| {
                    if vc < num_vcs {
                        VecDeque::with_capacity(depth)
                    } else {
                        VecDeque::new()
                    }
                }),
                incoming_vc: std::array::from_fn(|vc| {
                    if vc < num_vcs {
                        VecDeque::with_capacity(depth)
                    } else {
                        VecDeque::new()
                    }
                }),
                incoming_control: VecDeque::with_capacity(depth * 4),
                credits: [0; MAX_VCS],
                receive_credits: [0; MAX_VCS],
                pending_credit_return: [0; MAX_VCS],
                vc_turn: 0,
                inflight_bytes: 0,
                control_burst: 0,
                data_tx_bytes: 0,
                data_rx_bytes: 0,
            });
        }
        if ports.is_empty() {
            return Err(Error::Config("node has no links".into()));
        }
        // Interleave controllers and order higher-priority transports first so even
        // single-message control and small transfers prefer native RDMA/USB4STREAM links.
        let mut peer_ports: FastMap<NodeId, Vec<usize>> =
            FastMap::with_capacity_and_hasher(16, Default::default());
        let mut by_peer: BTreeMap<NodeId, Vec<(std::cmp::Reverse<u8>, u64, usize)>> =
            BTreeMap::new();
        for (i, p) in ports.iter().enumerate() {
            let caps = p.backend.capabilities();
            by_peer.entry(p.peer).or_default().push((
                std::cmp::Reverse(caps.transport_kind.priority()),
                caps.controller_group,
                i,
            ));
        }
        for (peer, mut entries) in by_peer {
            entries.sort_by_key(|&(prio, group, idx)| (prio, group, idx));
            let mut ordered = Vec::with_capacity(entries.len());
            let mut tiers: BTreeMap<std::cmp::Reverse<u8>, Vec<(u64, VecDeque<usize>)>> =
                BTreeMap::new();
            for (prio, group, idx) in entries {
                let groups = tiers.entry(prio).or_default();
                if let Some((_, q)) = groups.iter_mut().find(|(g, _)| *g == group) {
                    q.push_back(idx);
                } else {
                    groups.push((group, VecDeque::from([idx])));
                }
            }
            for groups in tiers.values_mut() {
                loop {
                    let mut pushed = false;
                    for (_, q) in groups.iter_mut() {
                        if let Some(idx) = q.pop_front() {
                            ordered.push(idx);
                            pushed = true;
                        }
                    }
                    if !pushed {
                        break;
                    }
                }
            }
            peer_ports.insert(peer, ordered);
        }
        let mut tx_routes = FastMap::with_capacity_and_hasher(128, Default::default());
        let mut rx_routes = FastMap::with_capacity_and_hasher(128, Default::default());
        let mut tx_path_counts = FastMap::with_capacity_and_hasher(64, Default::default());
        for (&(src, dst), list) in routes.iter_routes() {
            if src == node && dst != node {
                tx_path_counts.insert((src, dst), list.len() as u8);
            }
            for (path_id, route) in list.iter().enumerate() {
                if let Some(pos) = route.nodes.iter().position(|&n| n == node) {
                    if pos + 1 < route.nodes.len() {
                        tx_routes.insert(
                            (src, dst, path_id as u8),
                            (route.nodes[pos + 1], route.vc as u8),
                        );
                    }
                    if pos > 0 {
                        rx_routes.insert(
                            (src, dst, path_id as u8),
                            (route.nodes[pos - 1], route.vc as u8),
                        );
                    }
                }
            }
        }
        let max_node = c
            .nodes
            .iter()
            .map(|n| n.id as usize)
            .max()
            .unwrap_or(0)
            .max(node as usize);
        let flat_len = if max_node < 64 { max_node + 1 } else { 0 };
        let mut peer_ports_flat = vec![Vec::new(); flat_len];
        for (peer, ordered) in &peer_ports {
            if (*peer as usize) < flat_len {
                peer_ports_flat[*peer as usize] = ordered.clone();
            }
        }
        let route_stride = flat_len;
        let mut tx_routes_flat = vec![None; route_stride * route_stride * MAX_ROUTE_PATHS];
        let mut rx_routes_flat = vec![None; route_stride * route_stride * MAX_ROUTE_PATHS];
        let mut tx_path_counts_flat = vec![0u8; route_stride * route_stride];
        if route_stride > 0 {
            for (&(src, dst, pid), &val) in &tx_routes {
                if (src as usize) < route_stride
                    && (dst as usize) < route_stride
                    && (pid as usize) < MAX_ROUTE_PATHS
                {
                    tx_routes_flat[(src as usize * route_stride + dst as usize)
                        * MAX_ROUTE_PATHS
                        + pid as usize] = Some(val);
                }
            }
            for (&(src, dst, pid), &val) in &rx_routes {
                if (src as usize) < route_stride
                    && (dst as usize) < route_stride
                    && (pid as usize) < MAX_ROUTE_PATHS
                {
                    rx_routes_flat[(src as usize * route_stride + dst as usize)
                        * MAX_ROUTE_PATHS
                        + pid as usize] = Some(val);
                }
            }
            for (&(src, dst), &count) in &tx_path_counts {
                if (src as usize) < route_stride && (dst as usize) < route_stride {
                    tx_path_counts_flat[src as usize * route_stride + dst as usize] = count;
                }
            }
        }
        let vc_scale = num_vcs.max(2);
        let capacity = ports.len() * depth * vc_scale;
        let control_capacity = ports.len() * depth * 4;
        let credit_threshold = (depth / 4).clamp(1, 16);
        let port_count = ports.len();
        Ok(Self {
            pool: PacketPool::new(ports.len() * (depth * (vc_scale + 4)) + 32),
            node,
            routes,
            route_table: RouteTable {
                num_vcs,
                peer_ports,
                peer_ports_flat,
                tx_routes,
                rx_routes,
                tx_path_counts,
                route_stride,
                tx_routes_flat,
                rx_routes_flat,
                tx_path_counts_flat,
            },
            ports,
            depth,
            credit_threshold,
            delivered: VecDeque::with_capacity(capacity),
            delivered_control: VecDeque::with_capacity(control_capacity),
            failed: false,
            link_failure: None,
            started: now,
            startup_timeout: Duration::from_millis(c.timeout_ms),
            active_probe_interval: Duration::from_millis(1),
            last_timers_check: None,
            assignments: FastMap::with_capacity_and_hasher(2048, Default::default()),
            assignments_order: VecDeque::with_capacity(2048),
            pending_events: Vec::with_capacity(64),
            forwarded_ports: Vec::with_capacity(port_count),
            checksum_mode: ChecksumMode::FullPayload,
            transmitted: 0,
            received: 0,
            forwarded: 0,
            data_tx_bytes: 0,
            data_rx_bytes: 0,
        })
    }

    /// Limit the idle gap between progress probes after a recent transfer.
    /// The failure deadline and fully idle heartbeat cadence are independent.
    pub fn with_active_probe_interval(mut self, interval: Duration) -> Self {
        self.active_probe_interval =
            interval.clamp(Duration::from_micros(50), Duration::from_millis(1));
        self
    }

    /// Select whether bulk data-plane and inline frames use header-only or full-payload CRC32.
    pub fn with_checksum_mode(mut self, mode: ChecksumMode) -> Self {
        self.checksum_mode = mode;
        self
    }

    pub fn checksum_mode(&self) -> ChecksumMode {
        self.checksum_mode
    }

    pub fn link_count(&self) -> usize {
        self.ports.len()
    }

    #[inline]
    fn apply_checksum_flag(&self, header: &mut FrameHeader) {
        if self.checksum_mode == ChecksumMode::HeaderOnly
            && (header.kind.is_data_plane()
                || (header.kind == Kind::Rts && (header.flags & FLAG_EAGER) != 0)
                || header.kind == Kind::OobPacket)
        {
            header.flags |= FLAG_HEADER_CRC;
        }
    }

    pub fn packet_with(
        &mut self,
        h: FrameHeader,
        length: usize,
        fill: impl FnOnce(&mut [u8]) -> Result<()>,
    ) -> Result<Packet> {
        self.pool.packet_with(h, length, fill)
    }

    pub fn ready(&self) -> bool {
        !self.failed && self.ports.iter().all(|p| p.ready)
    }

    pub fn failed(&self) -> bool {
        self.failed
    }

    /// Returns link-specific evidence when fabric polling observed a terminal link failure.
    pub fn link_failure(&self) -> Option<LinkFailure> {
        self.link_failure
    }

    fn record_link_failure(&mut self, port: usize, cause: LinkFailureCause) {
        self.link_failure = Some(LinkFailure {
            port,
            peer: self.ports[port].peer,
            cause,
        });
    }

    /// Data counters in the order the caller supplied the link backends.
    pub fn link_payload_bytes(&self) -> impl ExactSizeIterator<Item = (u64, u64)> + '_ {
        self.ports
            .iter()
            .map(|p| (p.data_tx_bytes, p.data_rx_bytes))
    }

    pub fn link_fds(&self) -> Vec<RawFd> {
        self.ports
            .iter()
            .filter_map(|p| p.backend.raw_fd())
            .collect()
    }

    pub fn link_port_fds(&self) -> Vec<(usize, RawFd)> {
        self.ports
            .iter()
            .enumerate()
            .filter_map(|(idx, p)| p.backend.raw_fd().map(|fd| (idx, fd)))
            .collect()
    }

    pub fn try_send(&mut self, mut packet: Packet) -> Result<bool> {
        if self.failed {
            return Err(Error::Disconnected);
        }
        if packet.header.source != self.node || packet.header.epoch != self.routes.epoch {
            return Err(Error::Protocol("local identity/epoch"));
        }
        packet.header.hops = 64;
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
        header.hops = 64;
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
                p.backend.can_submit_direct()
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
        if p.pending_credit_return[class] >= self.credit_threshold {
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

    pub fn shutdown(&mut self) -> Result<()> {
        self.failed = true;
        let mut error = None;
        for port in &mut self.ports {
            if let Err(e) = port.backend.shutdown() {
                error = Some(e);
            }
        }
        error.map_or(Ok(()), Err)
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

    pub fn set_consumer_sleeping(&self, sleeping: bool) {
        for p in &self.ports {
            p.backend.set_consumer_sleeping(sleeping);
        }
    }

    pub fn port_count(&self) -> usize {
        self.ports.len()
    }

    pub fn has_pending_rx(&self) -> bool {
        self.ports.iter().any(|p| p.backend.has_pending_rx())
    }

    pub fn port_has_pending_tx(&self, index: usize) -> bool {
        self.ports
            .get(index)
            .is_some_and(|p| p.backend.has_pending_tx())
    }

    pub fn drain_port_wake(&self, index: usize) {
        if let Some(p) = self.ports.get(index) {
            p.backend.drain_wake_fd();
        }
    }

    pub fn next_timer_delay(&self, now: Instant) -> Duration {
        let base_interval = (self.startup_timeout / 4).max(Duration::from_millis(1));
        let mut min_delay = base_interval;
        for p in &self.ports {
            if p.ready {
                let hb_rem = self
                    .startup_timeout
                    .saturating_sub(now.saturating_duration_since(p.last_pong));
                min_delay = min_delay.min(hb_rem);
                let recent = p
                    .last_transfer
                    .is_some_and(|t| now.saturating_duration_since(t) < Duration::from_secs(1));
                let probe_interval = if recent {
                    base_interval.min(self.active_probe_interval)
                } else {
                    base_interval
                };
                let probe_rem =
                    probe_interval.saturating_sub(now.saturating_duration_since(p.last_probe));
                min_delay = min_delay.min(probe_rem);
                if let Some(last) = p.last_transfer
                    && recent
                {
                    let active_rem =
                        Duration::from_secs(1).saturating_sub(now.saturating_duration_since(last));
                    min_delay = min_delay.min(active_rem);
                }
            } else {
                let startup_rem = self
                    .startup_timeout
                    .saturating_sub(now.saturating_duration_since(self.started));
                let probe_rem =
                    base_interval.saturating_sub(now.saturating_duration_since(p.last_probe));
                min_delay = min_delay.min(startup_rem).min(probe_rem);
            }
        }
        min_delay.max(Duration::from_micros(25))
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

    fn handshake(&mut self, i: usize, packet: &Packet, now: Instant) -> Result<()> {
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

    fn heartbeat(&mut self, i: usize, h: FrameHeader, now: Instant) -> Result<()> {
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

    fn timers(&mut self, now: Instant) -> Result<()> {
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
                            && egress.backend.can_submit_direct()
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Link, Node};
    use std::os::unix::net::UnixStream;
    use usb4_stream_hal::{LinkCapabilities, TransportKind, stream::StreamLink};

    fn link_pair() -> (StreamLink, StreamLink) {
        let (a, b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        b.set_nonblocking(true).unwrap();
        let caps = |peer| LinkCapabilities {
            peer,
            speed_mbps: 40000,
            controller_group: 0,
            transport_kind: TransportKind::Emulated,
            kernel_copies: false,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        (
            StreamLink::new(Box::new(a), caps(1)),
            StreamLink::new(Box::new(b), caps(0)),
        )
    }

    fn link_pair_between(a_peer: NodeId, b_peer: NodeId, group: u64) -> (StreamLink, StreamLink) {
        let (a, b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        b.set_nonblocking(true).unwrap();
        let caps = |peer| LinkCapabilities {
            peer,
            speed_mbps: 40000,
            controller_group: group,
            transport_kind: TransportKind::Emulated,
            kernel_copies: false,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        (
            StreamLink::new(Box::new(a), caps(b_peer)),
            StreamLink::new(Box::new(b), caps(a_peer)),
        )
    }

    fn build_cluster_fabrics(c: &Cluster) -> Vec<Fabric> {
        let n = c.nodes.len();
        let mut per_node: Vec<Vec<Box<dyn StreamTransport>>> = (0..n).map(|_| Vec::new()).collect();
        for (idx, l) in c.links.iter().enumerate() {
            let (la, lb) = link_pair_between(l.a, l.b, idx as u64);
            per_node[l.a as usize].push(Box::new(la));
            per_node[l.b as usize].push(Box::new(lb));
        }
        let mut fabrics: Vec<Fabric> = c
            .nodes
            .iter()
            .zip(per_node)
            .map(|(node, links)| Fabric::new(c, node.id, links).unwrap())
            .collect();
        let base = Instant::now();
        for step in 0..200 {
            let t = base + Duration::from_millis(step);
            for f in &mut fabrics {
                f.poll_at(t).unwrap();
                f.flush_tx().unwrap();
            }
            if fabrics.iter().all(Fabric::ready) {
                break;
            }
        }
        assert!(fabrics.iter().all(Fabric::ready));
        fabrics
    }

    fn pair_cluster(timeout_ms: u64) -> Cluster {
        Cluster {
            epoch: 7,
            nodes: vec![
                Node {
                    id: 0,
                    name: "n0".into(),
                },
                Node {
                    id: 1,
                    name: "n1".into(),
                },
            ],
            links: vec![Link {
                id: "l0".into(),
                a: 0,
                b: 1,
                endpoint_a: "e0".into(),
                endpoint_b: "e1".into(),
                controller_a: "c0".into(),
                controller_b: "c1".into(),
                speed_mbps: 40000,
            }],
            queue_depth: 4,
            timeout_ms,
        }
    }

    fn bonded_pair_cluster(timeout_ms: u64) -> Cluster {
        let mut c = pair_cluster(timeout_ms);
        c.links.push(Link {
            id: "l1".into(),
            a: 0,
            b: 1,
            endpoint_a: "e2".into(),
            endpoint_b: "e3".into(),
            controller_a: "c1".into(),
            controller_b: "c1".into(),
            speed_mbps: 40000,
        });
        c
    }

    #[test]
    fn startup_timeout_reports_unready_link() {
        let (link, _peer) = link_pair();
        let mut fabric = Fabric::new(&pair_cluster(100), 0, vec![Box::new(link)]).unwrap();
        let expired = fabric.started + Duration::from_millis(100);
        assert!(matches!(fabric.poll_at(expired), Err(Error::Timeout)));
        assert_eq!(
            fabric.link_failure(),
            Some(LinkFailure {
                port: 0,
                peer: 1,
                cause: LinkFailureCause::StartupTimeout,
            })
        );
    }

    #[test]
    fn handshake_and_liveness_timeout_with_injected_time() {
        let c = pair_cluster(100);
        let (a, b) = link_pair();
        let mut f0 = Fabric::new(&c, 0, vec![Box::new(a)]).unwrap();
        let mut f1 = Fabric::new(&c, 1, vec![Box::new(b)]).unwrap();
        let base = Instant::now();
        for step in 0..200 {
            let t = base + Duration::from_millis(step);
            f0.poll_at(t).unwrap();
            f1.poll_at(t).unwrap();
            if f0.ready() && f1.ready() {
                break;
            }
        }
        assert!(f0.ready() && f1.ready());
        let expired = base + Duration::from_secs(5);
        assert!(matches!(f0.poll_at(expired), Err(Error::Timeout)));
        assert!(f0.failed());
        assert_eq!(
            f0.link_failure(),
            Some(LinkFailure {
                port: 0,
                peer: 1,
                cause: LinkFailureCause::HeartbeatTimeout,
            })
        );
    }

    fn ready_bonded_pair(cluster: &Cluster) -> (Fabric, Fabric, Instant) {
        let (a0, b0) = link_pair();
        let (a1, b1) = link_pair();
        let mut f0 = Fabric::new(cluster, 0, vec![Box::new(a0), Box::new(a1)]).unwrap();
        let mut f1 = Fabric::new(cluster, 1, vec![Box::new(b0), Box::new(b1)]).unwrap();
        let now = Instant::now();
        for _ in 0..10 {
            f0.poll_at(now).unwrap();
            f1.poll_at(now).unwrap();
            if f0.ready() && f1.ready() {
                break;
            }
        }
        assert!(f0.ready() && f1.ready());
        (f0, f1, now)
    }

    #[test]
    fn bond_peer_close_reports_the_local_link_and_stays_terminal() {
        let cluster = bonded_pair_cluster(1000);
        let (mut f0, mut f1, now) = ready_bonded_pair(&cluster);
        assert!(f0.link_failure().is_none());

        drop(f1.ports.remove(1));
        assert!(matches!(f0.poll_at(now), Err(Error::Disconnected)));
        assert!(f0.failed() && !f0.ready());
        let failure = Some(LinkFailure {
            port: 1,
            peer: 1,
            cause: LinkFailureCause::Closed,
        });
        assert_eq!(f0.link_failure(), failure);
        assert!(matches!(f0.poll_at(now), Err(Error::Disconnected)));
        assert_eq!(f0.link_failure(), failure);
    }

    #[test]
    fn observed_bond_eof_takes_precedence_over_the_stop_barrier() {
        let cluster = bonded_pair_cluster(1000);
        let path =
            std::env::temp_dir().join(format!("u4rd-stop-boundary-{}.sock", std::process::id()));
        let server = crate::ipc::Server::bind(
            &path,
            crate::ipc::Welcome {
                node: 0,
                epoch: cluster.epoch,
                digest: cluster.digest(),
                client: 0,
            },
        )
        .unwrap();
        // Binding syncs the epoch journal to disk. Start the heartbeat clock afterward.
        let (local, mut peer, _) = ready_bonded_pair(&cluster);
        // Closing an actual Unix transport delivers EOF before the local stop boundary.
        drop(peer.ports.remove(1));
        let mut failure = None;
        let result = crate::Service::with_max_mr_bytes(local, server, cluster.timeout_ms, 1024)
            .run_with_stop_barrier(
                0,
                || true,
                |error| failure = Some(error),
                Some(|| panic!("a terminal peer EOF must prevent PREPARED")),
            );
        assert!(matches!(result, Err(Error::Disconnected)), "{result:?}");
        assert_eq!(
            failure,
            Some(LinkFailure {
                port: 1,
                peer: 1,
                cause: LinkFailureCause::Closed
            })
        );
        assert!(!path.exists());
        std::fs::remove_file(path.with_extension("sock.lock")).unwrap();
    }

    #[test]
    fn probe_interval_applies_only_after_recent_transfer() {
        let (link, _peer) = link_pair();
        let mut fabric = Fabric::new(&pair_cluster(100), 0, vec![Box::new(link)])
            .unwrap()
            .with_active_probe_interval(Duration::from_micros(100));
        let start = fabric.started;
        let port = &mut fabric.ports[0];
        port.control.clear();
        port.link_control.clear();
        port.ready = true;
        port.peer_nonce = Some(9);

        fabric.timers(start + Duration::from_micros(100)).unwrap();
        assert!(fabric.ports[0].link_control.is_empty());

        fabric.ports[0].last_transfer = Some(start);
        fabric.timers(start + Duration::from_micros(99)).unwrap();
        assert!(fabric.ports[0].link_control.is_empty());
        fabric.timers(start + Duration::from_micros(100)).unwrap();
        assert_eq!(fabric.ports[0].link_control.len(), 1);
        assert_eq!(fabric.ports[0].link_control[0].header.kind, Kind::Ping);
    }

    #[test]
    fn small_messages_balance_across_equal_parallel_links() {
        let c = bonded_pair_cluster(1000);
        let (a0, b0) = link_pair();
        let (a1, b1) = link_pair();
        let mut f0 = Fabric::new(&c, 0, vec![Box::new(a0), Box::new(a1)]).unwrap();
        let mut f1 = Fabric::new(&c, 1, vec![Box::new(b0), Box::new(b1)]).unwrap();
        let base = Instant::now();
        for step in 0..200 {
            let t = base + Duration::from_millis(step);
            f0.poll_at(t).unwrap();
            f1.poll_at(t).unwrap();
            if f0.ready() && f1.ready() {
                break;
            }
        }
        assert!(f0.ready() && f1.ready());

        for req in 1..=4u64 {
            let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 1, 7);
            h.connection = 1;
            h.request = req;
            h.total = 4096;
            let pkt = f0
                .packet_with(h, 4096, |b| {
                    b.fill(req as u8);
                    Ok(())
                })
                .unwrap();
            assert!(f0.try_send(pkt).unwrap());
            for step in 0..20 {
                let t = base + Duration::from_millis(200 + req * 20 + step);
                f0.poll_at(t).unwrap();
                f1.poll_at(t).unwrap();
            }
            while f1.receive().unwrap().is_some() {}
        }
        let counts: Vec<(u64, u64)> = f0.link_payload_bytes().collect();
        assert_eq!(counts[0].0, 8192);
        assert_eq!(counts[1].0, 8192);
    }

    #[test]
    fn rts_waits_for_its_configured_link_and_preserves_order() {
        let c = bonded_pair_cluster(1000);
        let (a0, b0) = link_pair();
        let (a1, b1) = link_pair();
        let mut f0 = Fabric::new(&c, 0, vec![Box::new(a0), Box::new(a1)]).unwrap();
        let mut f1 = Fabric::new(&c, 1, vec![Box::new(b0), Box::new(b1)]).unwrap();
        let base = Instant::now();
        for step in 0..200 {
            let t = base + Duration::from_millis(step);
            f0.poll_at(t).unwrap();
            f1.poll_at(t).unwrap();
            if f0.ready() && f1.ready() {
                break;
            }
        }
        assert!(f0.ready() && f1.ready());

        let mut h = FrameHeader::control(Kind::Rts, 0, 1, 7);
        h.connection = 1;
        h.tag_or_imm = 42;
        // Only link 1 (connection % 2) is eligible even when just link 0 is ready.
        f0.ports[1].ready = false;
        let pkt = f0.packet_with(h, 0, |_| Ok(())).unwrap();
        assert!(!f0.try_send(pkt).unwrap());
        assert!(f0.ports.iter().all(|p| p.control.is_empty()));
        f0.ports[1].ready = true;

        for req in 1..=6u64 {
            h.request = req;
            h.remote_offset = req;
            let pkt = f0.packet_with(h, 0, |_| Ok(())).unwrap();
            assert!(f0.try_send(pkt).unwrap());
        }
        assert!(f0.ports[0].control.is_empty());
        assert_eq!(f0.ports[1].control.len(), 6);
        for step in 0..40 {
            let t = base + Duration::from_millis(250 + step);
            f0.poll_at(t).unwrap();
            f1.poll_at(t).unwrap();
        }
        let mut seqs = Vec::new();
        while let Some(pkt) = f1.receive().unwrap() {
            if pkt.header.kind == Kind::Rts {
                seqs.push(pkt.header.remote_offset);
            }
        }
        assert_eq!(seqs, vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn stripes_64k_across_two_controllers() {
        let mut c = bonded_pair_cluster(1000);
        c.queue_depth = 8;
        c.links.push(Link {
            id: "l2".into(),
            a: 0,
            b: 1,
            endpoint_a: "e4".into(),
            endpoint_b: "e5".into(),
            controller_a: "c0".into(),
            controller_b: "c0".into(),
            speed_mbps: 40000,
        });
        c.links.push(Link {
            id: "l3".into(),
            a: 0,
            b: 1,
            endpoint_a: "e6".into(),
            endpoint_b: "e7".into(),
            controller_a: "c1".into(),
            controller_b: "c1".into(),
            speed_mbps: 40000,
        });
        // Reorder c.links so same-controller links sit adjacent: [c0, c0, c1, c1] -> ports [0, 1, 2, 3].
        c.links.swap(1, 2);
        let mk = |peer, group| -> (Box<dyn StreamTransport>, Box<dyn StreamTransport>) {
            let (a, b) = UnixStream::pair().unwrap();
            a.set_nonblocking(true).unwrap();
            b.set_nonblocking(true).unwrap();
            let caps = |p, g| LinkCapabilities {
                peer: p,
                speed_mbps: 40000,
                controller_group: g,
                transport_kind: TransportKind::Emulated,
                kernel_copies: false,
                fixed_buffers: false,
                sqpoll: false,
                zero_copy_dma: false,
            };
            (
                Box::new(StreamLink::new(Box::new(a), caps(1, group))),
                Box::new(StreamLink::new(Box::new(b), caps(0, peer))),
            )
        };
        let (a0, b0) = mk(0, 100);
        let (a1, b1) = mk(0, 100);
        let (a2, b2) = mk(0, 200);
        let (a3, b3) = mk(0, 200);
        let mut f0 = Fabric::new(&c, 0, vec![a0, a1, a2, a3]).unwrap();
        let mut f1 = Fabric::new(&c, 1, vec![b0, b1, b2, b3]).unwrap();
        let base = Instant::now();
        for step in 0..200 {
            let t = base + Duration::from_millis(step);
            f0.poll_at(t).unwrap();
            f1.poll_at(t).unwrap();
            if f0.ready() && f1.ready() {
                break;
            }
        }
        assert!(f0.ready() && f1.ready());

        for chunk in 0..2u64 {
            let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 1, 7);
            h.connection = 1;
            h.request = 99;
            h.offset = chunk * CHUNK as u64;
            h.total = (2 * CHUNK) as u64;
            assert!(
                f0.try_send_direct_at(h, CHUNK, base + Duration::from_millis(210), &mut |b| {
                    b.fill(0x5A);
                    Ok(())
                })
                .unwrap()
            );
        }
        let counts: Vec<(u64, u64)> = f0.link_payload_bytes().collect();
        // Port 0 is on controller_group 100 and Port 2 is on controller_group 200.
        assert_eq!(counts[0].0, CHUNK as u64);
        assert_eq!(counts[1].0, 0);
        assert_eq!(counts[2].0, CHUNK as u64);
        assert_eq!(counts[3].0, 0);
    }

    #[test]
    fn coalesced_credits_avoid_single_frame_ack_and_never_stall() {
        let mut c = pair_cluster(1000);
        c.queue_depth = 128;
        let (a, b) = link_pair();
        let mut f0 = Fabric::new(&c, 0, vec![Box::new(a)]).unwrap();
        let mut f1 = Fabric::new(&c, 1, vec![Box::new(b)]).unwrap();
        let now = Instant::now();
        for step in 0..20 {
            let t = now + Duration::from_millis(step);
            f0.poll_at(t).unwrap();
            f1.poll_at(t).unwrap();
            if f0.ready() && f1.ready() {
                break;
            }
        }
        assert!(f0.ready() && f1.ready());

        // A single frame should leave its credit pending.
        let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 1, 7);
        h.connection = 1;
        h.request = 1;
        h.total = 64;
        assert!(
            f0.try_send_direct_at(h, 64, now, &mut |buf| {
                buf.fill(0x11);
                Ok(())
            })
            .unwrap()
        );
        for _ in 0..5 {
            f0.poll_and_deliver_at(now, |_, _| Ok(())).unwrap();
            f1.poll_and_deliver_at(now, |_, _| Ok(())).unwrap();
        }
        assert_eq!(f1.ports[0].pending_credit_return[0], 1);
        assert!(f1.ports[0].control.is_empty());

        // Stream > 2 * depth frames; coalesced credits must return and never stall.
        let mut delivered = 1usize;
        for req in 2..=300u64 {
            h.request = req;
            let t = now + Duration::from_millis(req);
            while !f0
                .try_send_direct_at(h, 64, t, &mut |buf| {
                    buf.fill(req as u8);
                    Ok(())
                })
                .unwrap()
            {
                f0.poll_and_deliver_at(t, |_, _| Ok(())).unwrap();
                f1.poll_and_deliver_at(t, |_, _| {
                    delivered += 1;
                    Ok(())
                })
                .unwrap();
            }
            f0.poll_and_deliver_at(t, |_, _| Ok(())).unwrap();
            f1.poll_and_deliver_at(t, |_, _| {
                delivered += 1;
                Ok(())
            })
            .unwrap();
        }
        let settle = now + Duration::from_millis(400);
        for _ in 0..32 {
            f0.poll_and_deliver_at(settle, |_, _| Ok(())).unwrap();
            f1.poll_and_deliver_at(settle, |_, _| {
                delivered += 1;
                Ok(())
            })
            .unwrap();
            if delivered == 300 {
                break;
            }
        }
        assert_eq!(delivered, 300);
    }

    #[test]
    fn cut_through_forwards_multi_hop_chain_without_queuing() {
        let c = Cluster {
            epoch: 11,
            nodes: (0..4)
                .map(|id| Node {
                    id,
                    name: format!("n{id}"),
                })
                .collect(),
            links: (0..3)
                .map(|i| Link {
                    id: format!("l{i}"),
                    a: i,
                    b: i + 1,
                    endpoint_a: format!("e{i}a"),
                    endpoint_b: format!("e{i}b"),
                    controller_a: "c0".into(),
                    controller_b: "c1".into(),
                    speed_mbps: 40000,
                })
                .collect(),
            queue_depth: 16,
            timeout_ms: 2000,
        };
        let mut fabrics = build_cluster_fabrics(&c);
        let now = Instant::now();

        let mut data_hdr = FrameHeader::control(Kind::RdmaWrite, 0, 3, 11);
        data_hdr.connection = 1;
        data_hdr.request = 7;
        data_hdr.total = 256;
        assert!(
            fabrics[0]
                .try_send_direct_at(data_hdr, 256, now, &mut |b| {
                    b.fill(0xAB);
                    Ok(())
                })
                .unwrap()
        );
        fabrics[0].flush_tx().unwrap();

        let mut ctrl_hdr = FrameHeader::control(Kind::Rts, 0, 3, 11);
        ctrl_hdr.connection = 1;
        ctrl_hdr.request = 8;
        assert!(
            fabrics[0]
                .try_send_direct_at(ctrl_hdr, 0, now, &mut |_| Ok(()))
                .unwrap()
        );
        fabrics[0].flush_tx().unwrap();

        let mut got_data = Vec::new();
        let mut got_ctrl = Vec::new();
        for step in 0..16 {
            let t = now + Duration::from_millis(step);
            for (idx, fabric) in fabrics.iter_mut().enumerate() {
                if idx == 3 {
                    fabric
                        .poll_and_deliver_at(t, |h, payload| {
                            if h.kind == Kind::RdmaWrite {
                                got_data.push((h.hops, payload.to_vec()));
                            } else {
                                got_ctrl.push(h.hops);
                            }
                            Ok(())
                        })
                        .unwrap();
                } else {
                    fabric.poll_at(t).unwrap();
                    for p in &fabric.ports {
                        assert!(
                            p.incoming_vc.iter().all(VecDeque::is_empty),
                            "relay node {idx} buffered transit data instead of cut-through"
                        );
                        assert!(
                            p.incoming_control.is_empty(),
                            "relay node {idx} buffered transit control instead of cut-through"
                        );
                    }
                }
                fabric.flush_tx().unwrap();
            }
            if got_data.len() == 1 && got_ctrl.len() == 1 {
                break;
            }
        }
        assert_eq!(got_data.len(), 1);
        assert_eq!(got_data[0].0, 62);
        assert_eq!(got_data[0].1, vec![0xAB; 256]);
        assert_eq!(got_ctrl, vec![62]);
        assert!(fabrics[1].forwarded >= 2);
        assert!(fabrics[2].forwarded >= 2);
    }

    #[test]
    fn expired_hop_limit_rejected_on_relay() {
        let c = Cluster {
            epoch: 12,
            nodes: (0..3)
                .map(|id| Node {
                    id,
                    name: format!("n{id}"),
                })
                .collect(),
            links: (0..2)
                .map(|i| Link {
                    id: format!("l{i}"),
                    a: i,
                    b: i + 1,
                    endpoint_a: format!("e{i}a"),
                    endpoint_b: format!("e{i}b"),
                    controller_a: "c0".into(),
                    controller_b: "c1".into(),
                    speed_mbps: 40000,
                })
                .collect(),
            queue_depth: 8,
            timeout_ms: 2000,
        };
        let mut fabrics = build_cluster_fabrics(&c);
        let now = Instant::now();
        let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 2, 12);
        h.connection = 1;
        h.request = 1;
        h.hops = 1;
        h.total = 32;
        h.set_routing(1, 0);
        let pkt = Packet::new(h, &[0x55; 32]).unwrap();
        assert!(
            fabrics[0].ports[0]
                .backend
                .try_submit(&pkt)
                .unwrap()
                .is_some()
        );
        fabrics[0].flush_tx().unwrap();

        let err = fabrics[1].poll_at(now).unwrap_err();
        assert!(matches!(err, Error::Protocol("expired hop limit")));
    }

    #[test]
    fn stalled_transit_vc_never_blocks_direct_vc() {
        let c = Cluster {
            epoch: 13,
            nodes: (0..3)
                .map(|id| Node {
                    id,
                    name: format!("n{id}"),
                })
                .collect(),
            links: (0..2)
                .map(|i| Link {
                    id: format!("l{i}"),
                    a: i,
                    b: i + 1,
                    endpoint_a: format!("e{i}a"),
                    endpoint_b: format!("e{i}b"),
                    controller_a: "c0".into(),
                    controller_b: "c1".into(),
                    speed_mbps: 40000,
                })
                .collect(),
            queue_depth: 4,
            timeout_ms: 2000,
        };
        let mut fabrics = build_cluster_fabrics(&c);
        let now = Instant::now();

        // Stall node 1's egress port toward node 2 on transit VC 1.
        let egress_to_2 = fabrics[1].ports.iter().position(|p| p.peer == 2).unwrap();
        fabrics[1].ports[egress_to_2].credits[1] = 0;

        // First fill node 1's egress tx_vc[1] (depth = 4), then fill ingress incoming_vc[1] (depth = 4).
        for req in 1..=4u64 {
            let mut th = FrameHeader::control(Kind::RdmaWrite, 0, 2, 13);
            th.connection = 1;
            th.request = req;
            th.total = 64;
            assert!(
                fabrics[0]
                    .try_send_direct_at(th, 64, now, &mut |b| {
                        b.fill(0x22);
                        Ok(())
                    })
                    .unwrap()
            );
        }
        fabrics[0].flush_tx().unwrap();
        for step in 0..8 {
            let t = now + Duration::from_millis(step);
            fabrics[1].poll_at(t).unwrap();
            fabrics[1].flush_tx().unwrap();
            fabrics[0].poll_at(t).unwrap();
        }
        assert_eq!(fabrics[1].ports[egress_to_2].tx_vc[1].len(), 4);

        for req in 5..=8u64 {
            let mut th = FrameHeader::control(Kind::RdmaWrite, 0, 2, 13);
            th.connection = 1;
            th.request = req;
            th.total = 64;
            assert!(
                fabrics[0]
                    .try_send_direct_at(th, 64, now + Duration::from_millis(10), &mut |b| {
                        b.fill(0x22);
                        Ok(())
                    })
                    .unwrap()
            );
        }
        fabrics[0].flush_tx().unwrap();
        for step in 10..18 {
            fabrics[1]
                .poll_at(now + Duration::from_millis(step))
                .unwrap();
        }
        let ingress_from_0 = fabrics[1].ports.iter().position(|p| p.peer == 0).unwrap();
        assert_eq!(fabrics[1].ports[ingress_from_0].incoming_vc[1].len(), 4);

        // Now send direct 0 -> 1 frames on VC 0; they must deliver without blocking behind VC 1.
        let direct_t = now + Duration::from_millis(20);
        for req in 10..=12u64 {
            let mut dh = FrameHeader::control(Kind::RdmaWrite, 0, 1, 13);
            dh.connection = 2;
            dh.request = req;
            dh.total = 64;
            assert!(
                fabrics[0]
                    .try_send_direct_at(dh, 64, direct_t, &mut |b| {
                        b.fill(0x77);
                        Ok(())
                    })
                    .unwrap()
            );
        }
        fabrics[0].flush_tx().unwrap();

        let mut direct_received = 0usize;
        for step in 20..36 {
            let t = now + Duration::from_millis(step);
            fabrics[0].poll_at(t).unwrap();
            fabrics[0].flush_tx().unwrap();
            fabrics[1]
                .poll_and_deliver_at(t, |h, payload| {
                    assert_eq!(h.destination, 1);
                    assert_eq!(payload, &[0x77; 64]);
                    direct_received += 1;
                    Ok(())
                })
                .unwrap();
            fabrics[1].flush_tx().unwrap();
            if direct_received == 3 {
                break;
            }
        }
        assert_eq!(direct_received, 3);
        assert_eq!(fabrics[1].ports[egress_to_2].tx_vc[1].len(), 4);
        assert_eq!(fabrics[1].ports[ingress_from_0].incoming_vc[1].len(), 4);
    }

    #[test]
    fn four_node_ring_ecmp_stripes_both_halves_without_deadlock() {
        let c = Cluster {
            epoch: 14,
            nodes: (0..4)
                .map(|id| Node {
                    id,
                    name: format!("n{id}"),
                })
                .collect(),
            links: vec![(0, 1), (1, 2), (2, 3), (3, 0)]
                .into_iter()
                .enumerate()
                .map(|(i, (a, b))| Link {
                    id: format!("r{i}"),
                    a,
                    b,
                    endpoint_a: format!("ea{i}"),
                    endpoint_b: format!("eb{i}"),
                    controller_a: "c0".into(),
                    controller_b: "c1".into(),
                    speed_mbps: 40000,
                })
                .collect(),
            queue_depth: 4,
            timeout_ms: 4000,
        };
        let mut fabrics = build_cluster_fabrics(&c);
        let base = Instant::now();

        let chunks = 8usize;
        let total = (chunks * CHUNK) as u64;
        let flows = [(0u32, 2u32, 1u64), (2, 0, 2), (1, 3, 3), (3, 1, 4)];
        let mut next_chunk = [0usize; 4];
        let mut delivered = [0usize; 4];

        for step in 0..1000 {
            let t = base + Duration::from_millis(step);
            for (fi, &(src, dst, req)) in flows.iter().enumerate() {
                while next_chunk[fi] < chunks {
                    let mut h = FrameHeader::control(Kind::RdmaWrite, src, dst, 14);
                    h.connection = req;
                    h.request = req;
                    h.offset = (next_chunk[fi] * CHUNK) as u64;
                    h.total = total;
                    let fill_byte = (fi as u8) + 1;
                    if fabrics[src as usize]
                        .try_send_direct_at(h, CHUNK, t, &mut |b| {
                            b.fill(fill_byte);
                            Ok(())
                        })
                        .unwrap()
                    {
                        next_chunk[fi] += 1;
                    } else {
                        break;
                    }
                }
            }
            for fabric in fabrics.iter_mut().take(4) {
                fabric
                    .poll_and_deliver_at(t, |h, payload| {
                        assert_eq!(payload.len(), CHUNK);
                        let fi = flows
                            .iter()
                            .position(|f| f.0 == h.source && f.1 == h.destination)
                            .unwrap();
                        assert!(payload.iter().all(|&b| b == (fi as u8) + 1));
                        delivered[fi] += 1;
                        Ok(())
                    })
                    .unwrap();
                fabric.flush_tx().unwrap();
            }
            if delivered.iter().all(|&d| d == chunks) {
                break;
            }
        }
        assert_eq!(delivered, [chunks; 4]);
        let node0_tx: Vec<(u64, u64)> = fabrics[0].link_payload_bytes().collect();
        assert!(node0_tx[0].0 > 0 && node0_tx[1].0 > 0);
    }

    #[test]
    fn bonded_chain_stripes_across_parallel_links_per_hop() {
        let mut links = Vec::new();
        for hop in 0..2u32 {
            for lane in 0..2u32 {
                links.push(Link {
                    id: format!("h{hop}-l{lane}"),
                    a: hop,
                    b: hop + 1,
                    endpoint_a: format!("ea{hop}{lane}"),
                    endpoint_b: format!("eb{hop}{lane}"),
                    controller_a: format!("ctrl{lane}"),
                    controller_b: format!("ctrl{lane}"),
                    speed_mbps: 40000,
                });
            }
        }
        let c = Cluster {
            epoch: 15,
            nodes: (0..3)
                .map(|id| Node {
                    id,
                    name: format!("n{id}"),
                })
                .collect(),
            links,
            queue_depth: 8,
            timeout_ms: 4000,
        };
        let mut fabrics = build_cluster_fabrics(&c);
        let base = Instant::now();

        let chunks = 8usize;
        let total = (chunks * CHUNK) as u64;
        let mut sent = 0usize;
        let mut recv = 0usize;
        for step in 0..400 {
            let t = base + Duration::from_millis(step);
            while sent < chunks {
                let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 2, 15);
                h.connection = 1;
                h.request = 77;
                h.offset = (sent * CHUNK) as u64;
                h.total = total;
                if fabrics[0]
                    .try_send_direct_at(h, CHUNK, t, &mut |b| {
                        b.fill(0x3C);
                        Ok(())
                    })
                    .unwrap()
                {
                    sent += 1;
                } else {
                    break;
                }
            }
            for (idx, fabric) in fabrics.iter_mut().enumerate().take(3) {
                if idx == 2 {
                    fabric
                        .poll_and_deliver_at(t, |_, payload| {
                            assert_eq!(payload, &[0x3C; CHUNK]);
                            recv += 1;
                            Ok(())
                        })
                        .unwrap();
                } else {
                    fabric.poll_at(t).unwrap();
                }
                fabric.flush_tx().unwrap();
            }
            if recv == chunks {
                break;
            }
        }
        assert_eq!(recv, chunks);
        let f0_counts: Vec<(u64, u64)> = fabrics[0].link_payload_bytes().collect();
        assert_eq!(f0_counts[0].0, 4 * CHUNK as u64);
        assert_eq!(f0_counts[1].0, 4 * CHUNK as u64);
        let f1_counts: Vec<(u64, u64)> = fabrics[1].link_payload_bytes().collect();
        // Ports 2 and 3 on node 1 connect to node 2.
        assert_eq!(f1_counts[2].0, 4 * CHUNK as u64);
        assert_eq!(f1_counts[3].0, 4 * CHUNK as u64);
    }

    #[test]
    fn ring_ecmp_keeps_per_connection_ack_and_write_imm_on_same_path() {
        let c = Cluster {
            epoch: 16,
            nodes: (0..4)
                .map(|id| Node {
                    id,
                    name: format!("n{id}"),
                })
                .collect(),
            links: vec![(0, 1), (1, 2), (2, 3), (3, 0)]
                .into_iter()
                .enumerate()
                .map(|(i, (a, b))| Link {
                    id: format!("r{i}"),
                    a,
                    b,
                    endpoint_a: format!("ea{i}"),
                    endpoint_b: format!("eb{i}"),
                    controller_a: "c0".into(),
                    controller_b: "c1".into(),
                    speed_mbps: 40000,
                })
                .collect(),
            queue_depth: 16,
            timeout_ms: 4000,
        };
        let mut fabrics = build_cluster_fabrics(&c);
        let base = Instant::now();

        let mut ack = FrameHeader::control(Kind::RdmaWriteAck, 0, 2, 16);
        ack.connection = 1;
        ack.request = 9;
        assert!(
            fabrics[0]
                .try_send_direct_at(ack, 0, base, &mut |_| Ok(()))
                .unwrap()
        );
        for req in [10u64, 11u64] {
            let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 2, 16);
            h.connection = 1;
            h.request = req;
            h.flags = FLAG_WITH_IMM;
            h.total = 4096;
            assert!(
                fabrics[0]
                    .try_send_direct_at(h, 4096, base, &mut |b| {
                        b.fill(req as u8);
                        Ok(())
                    })
                    .unwrap()
            );
        }

        let mut arrived = Vec::new();
        for step in 0..200 {
            let t = base + Duration::from_millis(step);
            for (idx, fabric) in fabrics.iter_mut().enumerate().take(4) {
                if idx == 2 {
                    fabric
                        .poll_and_deliver_at(t, |h, _| {
                            arrived.push((h.kind, h.request, h.route_path()));
                            Ok(())
                        })
                        .unwrap();
                } else {
                    fabric.poll_at(t).unwrap();
                }
                fabric.flush_tx().unwrap();
            }
            if arrived.len() == 3 {
                break;
            }
        }
        assert_eq!(
            arrived,
            vec![
                (Kind::RdmaWriteAck, 9, 1),
                (Kind::RdmaWrite, 10, 1),
                (Kind::RdmaWrite, 11, 1),
            ]
        );
        let relay1_before = fabrics[1].forwarded;
        let relay3_before = fabrics[3].forwarded;
        assert_eq!(relay1_before, 0);
        assert!(relay3_before >= 2);

        // Multi-chunk bulk data on the same connection still stripes across both ECMP ring paths.
        let mut sent = 0usize;
        let mut bulk_delivered = 0usize;
        for step in 200..600 {
            let t = base + Duration::from_millis(step);
            while sent < 4 {
                let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 2, 16);
                h.connection = 1;
                h.request = 100;
                h.offset = (sent * CHUNK) as u64;
                h.total = (4 * CHUNK) as u64;
                if fabrics[0]
                    .try_send_direct_at(h, CHUNK, t, &mut |b| {
                        b.fill(0x7A);
                        Ok(())
                    })
                    .unwrap()
                {
                    sent += 1;
                } else {
                    break;
                }
            }
            for (idx, fabric) in fabrics.iter_mut().enumerate().take(4) {
                if idx == 2 {
                    fabric
                        .poll_and_deliver_at(t, |_, payload| {
                            assert_eq!(payload.len(), CHUNK);
                            bulk_delivered += 1;
                            Ok(())
                        })
                        .unwrap();
                } else {
                    fabric.poll_at(t).unwrap();
                }
                fabric.flush_tx().unwrap();
            }
            if bulk_delivered == 4 {
                break;
            }
        }
        assert_eq!(bulk_delivered, 4);
        assert!(fabrics[1].forwarded > relay1_before);
        assert!(fabrics[3].forwarded > relay3_before);
    }

    #[test]
    fn hybrid_transport_priority_orders_native_before_usb4_ip() {
        let cluster = Cluster {
            epoch: 99,
            nodes: vec![
                Node {
                    id: 0,
                    name: "n0".into(),
                },
                Node {
                    id: 1,
                    name: "n1".into(),
                },
            ],
            links: vec![
                Link {
                    id: "ip0".into(),
                    a: 0,
                    b: 1,
                    endpoint_a: "usb4-ip://127.0.0.1:19401".into(),
                    endpoint_b: "usb4-ip://127.0.0.1:0".into(),
                    controller_a: "ip".into(),
                    controller_b: "ip".into(),
                    speed_mbps: 40_000,
                },
                Link {
                    id: "rdma0".into(),
                    a: 0,
                    b: 1,
                    endpoint_a: "rdma://127.0.0.1:19402".into(),
                    endpoint_b: "rdma://127.0.0.1:0".into(),
                    controller_a: "rdma".into(),
                    controller_b: "rdma".into(),
                    speed_mbps: 40_000,
                },
            ],
            queue_depth: 16,
            timeout_ms: 2000,
        };
        let (sa0, _sb0) = UnixStream::pair().unwrap();
        let (sa1, _sb1) = UnixStream::pair().unwrap();
        let caps_ip = LinkCapabilities {
            peer: 1,
            speed_mbps: 40_000,
            controller_group: 1,
            transport_kind: TransportKind::Usb4Ip,
            kernel_copies: true,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        let caps_rdma = LinkCapabilities {
            peer: 1,
            speed_mbps: 40_000,
            controller_group: 2,
            transport_kind: TransportKind::ThunderboltRdma,
            kernel_copies: false,
            fixed_buffers: true,
            sqpoll: false,
            zero_copy_dma: true,
        };
        let fabric = Fabric::new(
            &cluster,
            0,
            vec![
                Box::new(StreamLink::new(Box::new(sa0), caps_ip)),
                Box::new(StreamLink::new(Box::new(sa1), caps_rdma)),
            ],
        )
        .unwrap();
        // Port 1 (ThunderboltRdma) must be ordered ahead of port 0 (Usb4Ip).
        assert_eq!(fabric.route_table.peer_ports[&1], vec![1, 0]);
        assert!(fabric.ports[1].cost_scale_fp < fabric.ports[0].cost_scale_fp);
    }
}
