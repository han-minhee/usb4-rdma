use super::*;

impl Fabric {
    pub fn new(c: &Cluster, node: NodeId, links: Vec<Box<dyn StreamTransport>>) -> Result<Self> {
        let routes = Routes::new(c)?;
        Self::new_with_routes(c, node, routes, links)
    }

    pub(crate) fn new_with_routes(
        c: &Cluster,
        node: NodeId,
        routes: Routes,
        links: Vec<Box<dyn StreamTransport>>,
    ) -> Result<Self> {
        c.node(node)?;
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
            let tx_speed_mbps = caps.tx_speed_mbps().max(1);
            let rx_speed_mbps = caps.effective_rx_speed_mbps().max(1);
            let tier_num: u128 = match caps.transport_kind {
                usb4_stream_hal::TransportKind::Usb4Ip => 2_000_000,
                usb4_stream_hal::TransportKind::ThunderboltRdma
                | usb4_stream_hal::TransportKind::WindowsNd2
                | usb4_stream_hal::TransportKind::Usb4Stream
                | usb4_stream_hal::TransportKind::Emulated
                | _ => 1_000_000,
            };
            let cost_scale_fp = ((tier_num << 20) / tx_speed_mbps as u128).max(1) as u64;
            let credit_threshold = if caps.transport_kind == usb4_stream_hal::TransportKind::Usb4Ip
            {
                (depth / 8).clamp(1, 8)
            } else {
                (depth / 4).clamp(1, 16)
            };
            ports.push(Port {
                peer,
                tx_speed_mbps,
                rx_speed_mbps,
                transport_kind: caps.transport_kind,
                controller_group: caps.controller_group,
                credit_threshold,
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
        // Order higher-priority transports and top speed tiers first, interleaving controllers
        // within each speed tier so equal-speed bonds spread across controllers while slow backup
        // links never capture ordered control traffic.
        let mut peer_ports: FastMap<NodeId, Vec<usize>> =
            FastMap::with_capacity_and_hasher(16, Default::default());
        let mut peer_fast_count: FastMap<NodeId, usize> =
            FastMap::with_capacity_and_hasher(16, Default::default());
        let mut peer_stripe_schedule: FastMap<NodeId, Vec<usize>> =
            FastMap::with_capacity_and_hasher(16, Default::default());
        type PeerPortEntry = (std::cmp::Reverse<u8>, u32, u64, usize);
        type TierKey = (std::cmp::Reverse<u8>, u8);
        type ControllerGroupQueues = Vec<(u64, VecDeque<usize>)>;
        let mut by_peer: BTreeMap<NodeId, Vec<PeerPortEntry>> = BTreeMap::new();
        for (i, p) in ports.iter().enumerate() {
            by_peer.entry(p.peer).or_default().push((
                std::cmp::Reverse(p.transport_kind.priority()),
                p.tx_speed_mbps,
                p.controller_group,
                i,
            ));
        }
        for (peer, mut entries) in by_peer {
            entries.sort_by_key(|&(prio, speed, group, idx)| {
                (prio, std::cmp::Reverse(speed), group, idx)
            });
            let top_prio = entries[0].0;
            let top_speed = entries
                .iter()
                .filter(|e| e.0 == top_prio)
                .map(|e| e.1)
                .max()
                .unwrap_or(1);
            let mut ordered = Vec::with_capacity(entries.len());
            let mut tiers: BTreeMap<TierKey, ControllerGroupQueues> = BTreeMap::new();
            for (prio, speed, group, idx) in entries {
                let tier_max = if prio == top_prio { top_speed } else { speed };
                let speed_bucket = if u64::from(speed) * 2 > u64::from(tier_max) {
                    0u8
                } else {
                    1u8
                };
                let groups = tiers.entry((prio, speed_bucket)).or_default();
                if let Some((_, q)) = groups.iter_mut().find(|(g, _)| *g == group) {
                    q.push_back(idx);
                } else {
                    groups.push((group, VecDeque::from([idx])));
                }
            }
            let fast_count = tiers
                .get(&(top_prio, 0))
                .map_or(1, |groups| groups.iter().map(|(_, q)| q.len()).sum());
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
            let weights: Vec<u32> = ordered
                .iter()
                .map(|&idx| {
                    let p = &ports[idx];
                    let div = if p.transport_kind == usb4_stream_hal::TransportKind::Usb4Ip {
                        2u32
                    } else {
                        1u32
                    };
                    (p.tx_speed_mbps / div).max(1)
                })
                .collect();
            let sched = build_swrr_schedule(&weights, 32);
            peer_fast_count.insert(peer, fast_count.max(1));
            peer_stripe_schedule.insert(peer, sched);
            peer_ports.insert(peer, ordered);
        }
        let mut tx_routes = FastMap::with_capacity_and_hasher(128, Default::default());
        let mut rx_routes = FastMap::with_capacity_and_hasher(128, Default::default());
        let mut tx_path_counts = FastMap::with_capacity_and_hasher(64, Default::default());
        let mut path_fast_count = FastMap::with_capacity_and_hasher(64, Default::default());
        let mut path_stripe_schedule = FastMap::with_capacity_and_hasher(64, Default::default());
        for (&(src, dst), list) in routes.iter_routes() {
            if src == node && dst != node {
                tx_path_counts.insert((src, dst), list.len() as u8);
                let best_bw = list
                    .iter()
                    .map(|r| r.bottleneck_mbps)
                    .max()
                    .unwrap_or(1)
                    .max(1);
                let fast_paths = list
                    .iter()
                    .filter(|r| r.bottleneck_mbps.saturating_mul(2) > best_bw)
                    .count()
                    .max(1) as u8;
                let path_weights: Vec<u32> = list
                    .iter()
                    .map(|r| r.bottleneck_mbps.clamp(1, u32::MAX as u64) as u32)
                    .collect();
                let path_sched: Vec<u8> = build_swrr_schedule(&path_weights, 32)
                    .into_iter()
                    .map(|i| i as u8)
                    .collect();
                path_fast_count.insert((src, dst), fast_paths);
                path_stripe_schedule.insert((src, dst), path_sched);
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
        let mut peer_fast_count_flat = vec![1usize; flat_len];
        let mut peer_stripe_schedule_flat = vec![Vec::new(); flat_len];
        for (peer, ordered) in &peer_ports {
            if (*peer as usize) < flat_len {
                peer_ports_flat[*peer as usize] = ordered.clone();
                peer_fast_count_flat[*peer as usize] =
                    peer_fast_count.get(peer).copied().unwrap_or(1);
                peer_stripe_schedule_flat[*peer as usize] =
                    peer_stripe_schedule.get(peer).cloned().unwrap_or_default();
            }
        }
        let route_stride = flat_len;
        let mut tx_routes_flat = vec![None; route_stride * route_stride * MAX_ROUTE_PATHS];
        let mut rx_routes_flat = vec![None; route_stride * route_stride * MAX_ROUTE_PATHS];
        let mut tx_path_counts_flat = vec![0u8; route_stride * route_stride];
        let mut path_fast_count_flat = vec![1u8; route_stride * route_stride];
        let mut path_stripe_schedule_flat = vec![Vec::new(); route_stride * route_stride];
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
                    let pair = src as usize * route_stride + dst as usize;
                    tx_path_counts_flat[pair] = count;
                    path_fast_count_flat[pair] =
                        path_fast_count.get(&(src, dst)).copied().unwrap_or(1);
                    path_stripe_schedule_flat[pair] = path_stripe_schedule
                        .get(&(src, dst))
                        .cloned()
                        .unwrap_or_default();
                }
            }
        }
        let vc_scale = num_vcs.max(2);
        let capacity = (ports.len() * depth * vc_scale).min(8192);
        let control_capacity = (ports.len() * depth * 4).min(8192);
        let pool_cap = (ports.len() * (depth * (vc_scale + 4)) + 32).min(4096);
        let port_count = ports.len();
        Ok(Self {
            pool: PacketPool::new(pool_cap),
            node,
            routes,
            route_table: RouteTable {
                num_vcs,
                peer_ports,
                peer_ports_flat,
                peer_fast_count,
                peer_fast_count_flat,
                peer_stripe_schedule,
                peer_stripe_schedule_flat,
                tx_routes,
                rx_routes,
                tx_path_counts,
                path_fast_count,
                path_stripe_schedule,
                route_stride,
                tx_routes_flat,
                rx_routes_flat,
                tx_path_counts_flat,
                path_fast_count_flat,
                path_stripe_schedule_flat,
            },
            ports,
            depth,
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
}
