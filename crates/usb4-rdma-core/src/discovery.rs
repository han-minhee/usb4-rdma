//! Zero-config multi-node link-state topology discovery (`U4LS` / `U4LC` / `U4LA`).
//!
//! Runs over raw `StreamTransport` links using `Kind::Hello` frames before handing the
//! transports cleanly to `Fabric::new()`. Each port stops calling `poll()` once its
//! `U4LA` exchange completes so any subsequent `Fabric` `Kind::Hello` stays untouched.

use crate::{
    Error, NodeId, Result,
    config::{Cluster, Link, Node, RoutingPolicy},
    ipc::{transport_kind_from_u8, transport_kind_to_u8},
    protocol::{CHUNK, DEFAULT_HOPS, FrameHeader, Kind, Packet},
};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};
use usb4_stream_hal::{Event, StreamTransport, TransportKind};

const MAGIC_LSA: &[u8; 4] = b"U4LS";
const MAGIC_COMMIT: &[u8; 4] = b"U4LC";
const MAGIC_ACK: &[u8; 4] = b"U4LA";
const LSA_VERSION: u8 = 1;
const REFLOOD_INTERVAL: Duration = Duration::from_millis(25);
const DIGEST_BYTES: usize = 32;

#[derive(Clone, Debug)]
pub struct LocalLinkInfo {
    pub peer: NodeId,
    pub controller: String,
    pub tx_speed_mbps: u32,
    pub rx_speed_mbps: u32,
    pub transport_kind: TransportKind,
    pub endpoint_label: String,
}

#[derive(Clone, Debug)]
pub struct DiscoveryConfig {
    pub node: NodeId,
    pub node_name: String,
    pub epoch: u64,
    pub queue_depth: usize,
    pub timeout_ms: u64,
    pub routing: RoutingPolicy,
    pub expect_nodes: Option<usize>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct LinkAd {
    peer: NodeId,
    ordinal_to_peer: u16,
    tx_speed_mbps: u32,
    rx_speed_mbps: u32,
    transport_code: u8,
    controller: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct NodeAd {
    node: NodeId,
    name: String,
    links: Vec<LinkAd>,
}

fn build_local_ad(cfg: &DiscoveryConfig, local_links: &[LocalLinkInfo]) -> Result<NodeAd> {
    if cfg.node_name.len() > u16::MAX as usize {
        return Err(Error::Config("discovery node name too long".into()));
    }
    let mut by_peer: BTreeMap<NodeId, Vec<&LocalLinkInfo>> = BTreeMap::new();
    for link in local_links {
        if link.peer == cfg.node {
            return Err(Error::Config("discovery link references local node".into()));
        }
        if link.controller.len() > u8::MAX as usize {
            return Err(Error::Config(
                "discovery controller label exceeds 255 bytes".into(),
            ));
        }
        by_peer.entry(link.peer).or_default().push(link);
    }
    let mut links = Vec::with_capacity(local_links.len());
    for (peer, mut group) in by_peer {
        // Canonical ordering per peer guarantees mixed-speed parallel rails (e.g. 80G + 20G)
        // and mixed transports pair identically even if nodes enumerate links in different orders.
        group.sort_by_key(|l| {
            let max_s = l.tx_speed_mbps.max(l.rx_speed_mbps);
            let min_s = l.tx_speed_mbps.min(l.rx_speed_mbps);
            (
                transport_kind_to_u8(l.transport_kind),
                Reverse(max_s),
                Reverse(min_s),
            )
        });
        for (ord, l) in group.into_iter().enumerate() {
            let ordinal_to_peer = u16::try_from(ord)
                .map_err(|_| Error::Config("too many parallel links to single peer".into()))?;
            links.push(LinkAd {
                peer,
                ordinal_to_peer,
                tx_speed_mbps: l.tx_speed_mbps,
                rx_speed_mbps: l.rx_speed_mbps,
                transport_code: transport_kind_to_u8(l.transport_kind),
                controller: l.controller.clone(),
            });
        }
    }
    Ok(NodeAd {
        node: cfg.node,
        name: cfg.node_name.clone(),
        links,
    })
}

fn encode_lsa(ad: &NodeAd) -> Result<Vec<u8>> {
    let name = ad.name.as_bytes();
    let link_count =
        u16::try_from(ad.links.len()).map_err(|_| Error::Config("too many links in LSA".into()))?;
    let mut out = Vec::with_capacity(13 + name.len() + ad.links.len() * 16);
    out.extend_from_slice(MAGIC_LSA);
    out.push(LSA_VERSION);
    out.extend_from_slice(&ad.node.to_le_bytes());
    out.extend_from_slice(&(name.len() as u16).to_le_bytes());
    out.extend_from_slice(name);
    out.extend_from_slice(&link_count.to_le_bytes());
    for l in &ad.links {
        let ctrl = l.controller.as_bytes();
        let ctrl_len = u8::try_from(ctrl.len())
            .map_err(|_| Error::Config("controller label exceeds 255 bytes".into()))?;
        out.extend_from_slice(&l.peer.to_le_bytes());
        out.extend_from_slice(&l.ordinal_to_peer.to_le_bytes());
        out.extend_from_slice(&l.tx_speed_mbps.to_le_bytes());
        out.extend_from_slice(&l.rx_speed_mbps.to_le_bytes());
        out.push(l.transport_code);
        out.push(ctrl_len);
        out.extend_from_slice(ctrl);
    }
    if out.len() > CHUNK {
        return Err(Error::Config("discovery LSA exceeds frame limit".into()));
    }
    Ok(out)
}

fn decode_lsa(data: &[u8]) -> Result<NodeAd> {
    if data.len() < 13 || &data[0..4] != MAGIC_LSA {
        return Err(Error::Protocol("invalid discovery LSA header"));
    }
    if data[4] != LSA_VERSION {
        return Err(Error::Protocol("unsupported discovery LSA version"));
    }
    let node = u32::from_le_bytes(data[5..9].try_into().unwrap());
    let name_len = u16::from_le_bytes(data[9..11].try_into().unwrap()) as usize;
    let mut pos = 11usize;
    if pos + name_len + 2 > data.len() {
        return Err(Error::Protocol("truncated discovery LSA name"));
    }
    let name = std::str::from_utf8(&data[pos..pos + name_len])
        .map_err(|_| Error::Protocol("invalid UTF-8 in discovery node name"))?
        .to_string();
    pos += name_len;
    let link_count = u16::from_le_bytes(data[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    let mut links = Vec::with_capacity(link_count);
    for _ in 0..link_count {
        if pos + 16 > data.len() {
            return Err(Error::Protocol("truncated discovery LSA link"));
        }
        let peer = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
        let ordinal_to_peer = u16::from_le_bytes(data[pos + 4..pos + 6].try_into().unwrap());
        let tx_speed_mbps = u32::from_le_bytes(data[pos + 6..pos + 10].try_into().unwrap());
        let rx_speed_mbps = u32::from_le_bytes(data[pos + 10..pos + 14].try_into().unwrap());
        let transport_code = data[pos + 14];
        let ctrl_len = data[pos + 15] as usize;
        pos += 16;
        if pos + ctrl_len > data.len() {
            return Err(Error::Protocol("truncated discovery LSA controller"));
        }
        let controller = std::str::from_utf8(&data[pos..pos + ctrl_len])
            .map_err(|_| Error::Protocol("invalid UTF-8 in discovery controller"))?
            .to_string();
        pos += ctrl_len;
        links.push(LinkAd {
            peer,
            ordinal_to_peer,
            tx_speed_mbps,
            rx_speed_mbps,
            transport_code,
            controller,
        });
    }
    if pos != data.len() {
        return Err(Error::Protocol("trailing bytes in discovery LSA"));
    }
    Ok(NodeAd { node, name, links })
}

fn encode_digest_msg(magic: &[u8; 4], digest: &[u8; DIGEST_BYTES]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + DIGEST_BYTES);
    out.extend_from_slice(magic);
    out.extend_from_slice(digest);
    out
}

fn decode_digest_msg(data: &[u8], expected_magic: &[u8; 4]) -> Option<[u8; DIGEST_BYTES]> {
    if data.len() == 4 + DIGEST_BYTES && &data[0..4] == expected_magic {
        let mut digest = [0u8; DIGEST_BYTES];
        digest.copy_from_slice(&data[4..]);
        Some(digest)
    } else {
        None
    }
}

fn min_nonzero(a: u32, b: u32) -> u32 {
    match (a, b) {
        (0, 0) => 40_000,
        (x, 0) => x,
        (0, y) => y,
        (x, y) => x.min(y),
    }
}

fn is_closed(ads: &BTreeMap<NodeId, NodeAd>, expect_nodes: Option<usize>) -> bool {
    let min_nodes = expect_nodes.unwrap_or(2).max(2);
    if ads.len() < min_nodes {
        return false;
    }
    let mut counts: BTreeMap<(NodeId, NodeId), usize> = BTreeMap::new();
    for (&u, ad) in ads {
        for l in &ad.links {
            if !ads.contains_key(&l.peer) {
                return false;
            }
            *counts.entry((u, l.peer)).or_insert(0) += 1;
        }
    }
    for (&(u, v), &cnt) in &counts {
        if counts.get(&(v, u)).copied().unwrap_or(0) != cnt {
            return false;
        }
    }
    // Check connectivity from the lowest node ID.
    let mut iter = ads.keys().copied();
    let Some(root) = iter.next() else {
        return false;
    };
    let mut seen = BTreeSet::from([root]);
    let mut stack = vec![root];
    while let Some(u) = stack.pop() {
        for l in &ads[&u].links {
            if seen.insert(l.peer) {
                stack.push(l.peer);
            }
        }
    }
    seen.len() == ads.len()
}

fn synthesize_cluster(cfg: &DiscoveryConfig, ads: &BTreeMap<NodeId, NodeAd>) -> Result<Cluster> {
    let nodes: Vec<Node> = ads
        .values()
        .map(|ad| Node {
            id: ad.node,
            name: ad.name.clone(),
        })
        .collect();
    let mut by_dir: BTreeMap<(NodeId, NodeId), Vec<&LinkAd>> = BTreeMap::new();
    for (&u, ad) in ads {
        for l in &ad.links {
            by_dir.entry((u, l.peer)).or_default().push(l);
        }
    }
    for group in by_dir.values_mut() {
        group.sort_by_key(|l| l.ordinal_to_peer);
    }
    let mut pairs = BTreeSet::new();
    for &(u, v) in by_dir.keys() {
        if u < v {
            pairs.insert((u, v));
        }
    }
    let mut links = Vec::new();
    for (a, b) in pairs {
        let la = by_dir
            .get(&(a, b))
            .ok_or(Error::Protocol("missing forward discovery link"))?;
        let lb = by_dir
            .get(&(b, a))
            .ok_or(Error::Protocol("missing reverse discovery link"))?;
        if la.len() != lb.len() {
            return Err(Error::Protocol("asymmetric discovery link multiplicity"));
        }
        for (k, (ad_a, ad_b)) in la.iter().zip(lb.iter()).enumerate() {
            let speed_a_to_b = min_nonzero(ad_a.tx_speed_mbps, ad_b.rx_speed_mbps);
            let speed_b_to_a = min_nonzero(ad_b.tx_speed_mbps, ad_a.rx_speed_mbps);
            let speed_mbps = speed_a_to_b.min(speed_b_to_a);
            let (speed_a_to_b_mbps, speed_b_to_a_mbps) = if speed_a_to_b != speed_b_to_a {
                (Some(speed_a_to_b), Some(speed_b_to_a))
            } else {
                (None, None)
            };
            let kind_a = transport_kind_from_u8(ad_a.transport_code).label();
            let kind_b = transport_kind_from_u8(ad_b.transport_code).label();
            let endpoint_a = format!("{kind_a}://u4ls/{a}/{b}/{k}");
            let endpoint_b = format!("{kind_b}://u4ls/{b}/{a}/{k}");
            links.push(Link {
                id: format!("link-{a}-{b}-{k}"),
                a,
                b,
                endpoint_a,
                endpoint_b,
                controller_a: ad_a.controller.clone(),
                controller_b: ad_b.controller.clone(),
                speed_mbps,
                speed_a_to_b_mbps,
                speed_b_to_a_mbps,
                streams: None,
                express: None,
            });
        }
    }
    let cluster = Cluster {
        epoch: cfg.epoch,
        nodes,
        links,
        queue_depth: cfg.queue_depth,
        timeout_ms: cfg.timeout_ms,
        routing: cfg.routing,
    };
    cluster.validate()?;
    Ok(cluster)
}

fn make_hello_packet(cfg: &DiscoveryConfig, peer: NodeId, payload: &[u8]) -> Result<Packet> {
    let mut h = FrameHeader::control(Kind::Hello, cfg.node, peer, cfg.epoch);
    h.hops = DEFAULT_HOPS;
    Packet::new(h, payload)
}

fn try_submit_counted(
    transport: &mut dyn StreamTransport,
    pkt: &Packet,
    pending_tx_bytes: &mut u64,
) -> Result<bool> {
    if transport.try_submit(pkt)?.is_some() {
        *pending_tx_bytes = pending_tx_bytes
            .checked_add(pkt.header.wire_len() as u64)
            .ok_or(Error::Protocol("discovery tx byte overflow"))?;
        Ok(true)
    } else {
        Ok(false)
    }
}

/// Converge a connected multi-node topology using link-state flooding (`U4LS`) followed by a
/// two-phase digest commit barrier (`U4LC` / `U4LA`).
///
/// Transports are returned ready for `Fabric::new()` with zero leaked discovery frames and
/// zero pending discovery TX bytes.
pub fn converge_topology(
    cfg: &DiscoveryConfig,
    local_links: &[LocalLinkInfo],
    transports: &mut [Box<dyn StreamTransport>],
) -> Result<Cluster> {
    if local_links.is_empty() || local_links.len() != transports.len() {
        return Err(Error::Config(
            "discovery requires matching non-empty local_links and transports".into(),
        ));
    }
    let n_ports = transports.len();
    let local_ad = build_local_ad(cfg, local_links)?;
    let mut ads: BTreeMap<NodeId, NodeAd> = BTreeMap::new();
    let mut encoded_ads: BTreeMap<NodeId, Vec<u8>> = BTreeMap::new();
    encoded_ads.insert(cfg.node, encode_lsa(&local_ad)?);
    ads.insert(cfg.node, local_ad);

    let mut pending_tx_bytes = vec![0u64; n_ports];
    let mut tx_commit = vec![false; n_ports];
    let mut rx_commit_digest: Vec<Option<[u8; DIGEST_BYTES]>> = vec![None; n_ports];
    let mut tx_ack = vec![false; n_ports];
    let mut rx_ack = vec![false; n_ports];
    // Per-port pending LSA payloads waiting for try_submit space.
    let mut pending_lsas: Vec<Vec<NodeId>> = vec![vec![cfg.node]; n_ports];

    let mut committed: Option<(Cluster, [u8; DIGEST_BYTES])> = None;
    let deadline = Instant::now() + Duration::from_millis(cfg.timeout_ms.max(100));
    let mut last_flood = Instant::now();

    loop {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }

        // Phase 1: check closure once every advertised neighbor is known and matched.
        if committed.is_none() && is_closed(&ads, cfg.expect_nodes) {
            let cluster = synthesize_cluster(cfg, &ads)?;
            let digest = cluster.digest();
            for (i, peer_digest) in rx_commit_digest.iter().enumerate() {
                if let Some(d) = peer_digest
                    && *d != digest
                {
                    return Err(Error::Protocol("topology digest mismatch during discovery"));
                }
                let _ = i;
            }
            committed = Some((cluster, digest));
        }

        let mut progress = false;

        // Re-flood known LSAs periodically until all ports have committed.
        if committed.is_none() && last_flood.elapsed() >= REFLOOD_INTERVAL {
            let known_ids: Vec<NodeId> = ads.keys().copied().collect();
            for (i, q) in pending_lsas.iter_mut().enumerate() {
                if !tx_commit[i] {
                    for &nid in &known_ids {
                        if !q.contains(&nid) {
                            q.push(nid);
                        }
                    }
                }
            }
            last_flood = Instant::now();
        }

        for i in 0..n_ports {
            let peer = local_links[i].peer;
            // Drain any TX completions tracked outside Event::Sent.
            let done_tx = transports[i].drain_tx_completions();
            if done_tx > 0 {
                pending_tx_bytes[i] = pending_tx_bytes[i]
                    .checked_sub(done_tx)
                    .ok_or(Error::Protocol("discovery tx completion underflow"))?;
                progress = true;
            }

            // Submit pending LSAs before committing.
            if !tx_commit[i] {
                let mut sent_count = 0usize;
                for &nid in &pending_lsas[i] {
                    let pkt = make_hello_packet(cfg, peer, &encoded_ads[&nid])?;
                    if try_submit_counted(transports[i].as_mut(), &pkt, &mut pending_tx_bytes[i])? {
                        sent_count += 1;
                        progress = true;
                    } else {
                        break;
                    }
                }
                if sent_count > 0 {
                    pending_lsas[i].drain(0..sent_count);
                }
            }

            if let Some((_, digest)) = &committed {
                if !tx_commit[i] && pending_lsas[i].is_empty() {
                    let pkt =
                        make_hello_packet(cfg, peer, &encode_digest_msg(MAGIC_COMMIT, digest))?;
                    if try_submit_counted(transports[i].as_mut(), &pkt, &mut pending_tx_bytes[i])? {
                        tx_commit[i] = true;
                        progress = true;
                    }
                }
                if tx_commit[i] && rx_commit_digest[i] == Some(*digest) && !tx_ack[i] {
                    let pkt = make_hello_packet(cfg, peer, &encode_digest_msg(MAGIC_ACK, digest))?;
                    if try_submit_counted(transports[i].as_mut(), &pkt, &mut pending_tx_bytes[i])? {
                        tx_ack[i] = true;
                        progress = true;
                    }
                }
            }

            transports[i].flush()?;

            // Once U4LA is received on port i, stop calling poll() so any subsequent
            // Fabric Kind::Hello stays untouched for Fabric::new().
            if rx_ack[i] {
                continue;
            }

            for _ in 0..64 {
                match transports[i].poll()? {
                    Some(Event::Closed) => return Err(Error::Disconnected),
                    Some(Event::Sent(_, bytes)) => {
                        pending_tx_bytes[i] = pending_tx_bytes[i]
                            .checked_sub(bytes as u64)
                            .ok_or(Error::Protocol("discovery tx completion underflow"))?;
                        progress = true;
                    }
                    Some(Event::Received(pkt)) => {
                        progress = true;
                        let h = pkt.header;
                        if h.epoch != cfg.epoch
                            || h.kind != Kind::Hello
                            || h.source != peer
                            || h.destination != cfg.node
                        {
                            return Err(Error::Protocol("unexpected frame during discovery"));
                        }
                        let data = pkt.data();
                        if data.starts_with(MAGIC_LSA) {
                            let ad = decode_lsa(data)?;
                            let nid = ad.node;
                            match ads.get(&nid) {
                                Some(existing) if existing == &ad => {}
                                Some(_) => {
                                    return Err(Error::Protocol(
                                        "conflicting discovery LSA for node",
                                    ));
                                }
                                None => {
                                    let encoded = data.to_vec();
                                    ads.insert(nid, ad);
                                    encoded_ads.insert(nid, encoded);
                                    for (j, q) in pending_lsas.iter_mut().enumerate() {
                                        if j != i && !tx_commit[j] && !q.contains(&nid) {
                                            q.push(nid);
                                        }
                                    }
                                }
                            }
                        } else if let Some(d) = decode_digest_msg(data, MAGIC_COMMIT) {
                            if let Some((_, local_digest)) = &committed
                                && d != *local_digest
                            {
                                return Err(Error::Protocol(
                                    "topology digest mismatch during discovery",
                                ));
                            }
                            if let Some(prev) = rx_commit_digest[i]
                                && prev != d
                            {
                                return Err(Error::Protocol(
                                    "topology digest mismatch during discovery",
                                ));
                            }
                            rx_commit_digest[i] = Some(d);
                        } else if let Some(d) = decode_digest_msg(data, MAGIC_ACK) {
                            let Some((_, local_digest)) = &committed else {
                                return Err(Error::Protocol(
                                    "unexpected discovery ack before commit",
                                ));
                            };
                            if d != *local_digest {
                                return Err(Error::Protocol(
                                    "topology digest mismatch during discovery",
                                ));
                            }
                            rx_ack[i] = true;
                            break;
                        } else {
                            return Err(Error::Protocol("unknown discovery frame payload"));
                        }
                    }
                    None => break,
                }
            }
        }

        if let Some((cluster, _)) = &committed
            && (0..n_ports).all(|i| tx_ack[i] && rx_ack[i] && pending_tx_bytes[i] == 0)
        {
            return Ok(cluster.clone());
        }

        if !progress {
            std::thread::sleep(Duration::from_micros(200));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Fabric,
        protocol::{FrameHeader, Kind},
    };
    use std::os::unix::net::UnixStream;
    use usb4_stream_hal::{LinkCapabilities, stream::StreamLink};

    struct LinkSpec {
        a: NodeId,
        b: NodeId,
        a_tx: u32,
        a_rx: u32,
        b_tx: u32,
        b_rx: u32,
        kind: TransportKind,
    }

    fn run_discovery_and_handoff(
        n_nodes: usize,
        specs: Vec<LinkSpec>,
        routing: RoutingPolicy,
        expect_nodes: Option<usize>,
    ) -> Vec<Cluster> {
        let mut local_links: Vec<Vec<LocalLinkInfo>> = (0..n_nodes).map(|_| Vec::new()).collect();
        let mut transports: Vec<Vec<Box<dyn StreamTransport>>> =
            (0..n_nodes).map(|_| Vec::new()).collect();
        for (idx, s) in specs.iter().enumerate() {
            let (sa, sb) = UnixStream::pair().unwrap();
            sa.set_nonblocking(true).unwrap();
            sb.set_nonblocking(true).unwrap();
            let caps_a = LinkCapabilities {
                peer: s.b,
                speed_mbps: s.a_tx,
                rx_speed_mbps: s.a_rx,
                controller_group: idx as u64,
                transport_kind: s.kind,
                kernel_copies: false,
                fixed_buffers: false,
                sqpoll: false,
                zero_copy_dma: false,
            };
            let caps_b = LinkCapabilities {
                peer: s.a,
                speed_mbps: s.b_tx,
                rx_speed_mbps: s.b_rx,
                controller_group: idx as u64,
                transport_kind: s.kind,
                kernel_copies: false,
                fixed_buffers: false,
                sqpoll: false,
                zero_copy_dma: false,
            };
            local_links[s.a as usize].push(LocalLinkInfo {
                peer: s.b,
                controller: format!("c{idx}a"),
                tx_speed_mbps: s.a_tx,
                rx_speed_mbps: s.a_rx,
                transport_kind: s.kind,
                endpoint_label: format!("e{idx}a"),
            });
            local_links[s.b as usize].push(LocalLinkInfo {
                peer: s.a,
                controller: format!("c{idx}b"),
                tx_speed_mbps: s.b_tx,
                rx_speed_mbps: s.b_rx,
                transport_kind: s.kind,
                endpoint_label: format!("e{idx}b"),
            });
            transports[s.a as usize].push(Box::new(StreamLink::new(Box::new(sa), caps_a)));
            transports[s.b as usize].push(Box::new(StreamLink::new(Box::new(sb), caps_b)));
        }

        // Reverse node 1's link ordering to prove canonical mixed-speed rail matching.
        if n_nodes > 1 && local_links[1].len() > 1 {
            local_links[1].reverse();
            transports[1].reverse();
        }

        let results: Vec<(Cluster, Vec<Box<dyn StreamTransport>>)> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..n_nodes)
                .zip(local_links)
                .zip(transports)
                .map(|((id, info), mut links)| {
                    scope.spawn(move || {
                        let cfg = DiscoveryConfig {
                            node: id as NodeId,
                            node_name: format!("node{id}"),
                            epoch: 42,
                            queue_depth: 16,
                            timeout_ms: 4000,
                            routing,
                            expect_nodes,
                        };
                        let cluster = converge_topology(&cfg, &info, &mut links).unwrap();
                        (cluster, links)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let digest = results[0].0.digest();
        for (c, _) in &results {
            assert_eq!(c.digest(), digest);
        }

        // Hand off directly into Fabric::new() and prove clean end-to-end delivery from 0 to last.
        let mut fabrics: Vec<Fabric> = Vec::with_capacity(n_nodes);
        let mut clusters = Vec::with_capacity(n_nodes);
        for (id, (c, links)) in results.into_iter().enumerate() {
            fabrics.push(Fabric::new(&c, id as NodeId, links).unwrap());
            clusters.push(c);
        }
        let base = Instant::now();
        for step in 0..300 {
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

        let dst = (n_nodes - 1) as NodeId;
        let mut h = FrameHeader::control(Kind::RdmaWrite, 0, dst, 42);
        h.connection = 1;
        h.request = 7;
        h.total = 128;
        assert!(
            fabrics[0]
                .try_send_direct_at(h, 128, base + Duration::from_millis(300), &mut |b| {
                    b.fill(0xCD);
                    Ok(())
                })
                .unwrap()
        );
        let mut delivered = false;
        for step in 300..500 {
            let t = base + Duration::from_millis(step);
            for (idx, f) in fabrics.iter_mut().enumerate() {
                if idx == dst as usize {
                    f.poll_and_deliver_at(t, |hdr, data| {
                        assert_eq!(hdr.source, 0);
                        assert_eq!(data, &[0xCD; 128]);
                        delivered = true;
                        Ok(())
                    })
                    .unwrap();
                } else {
                    f.poll_at(t).unwrap();
                }
                f.flush_tx().unwrap();
            }
            if delivered {
                break;
            }
        }
        assert!(delivered, "end-to-end delivery after discovery failed");
        clusters
    }

    #[test]
    fn converges_chains_ring_star_and_mixed_asymmetric_rails() {
        // 3-node chain
        let chain3 = (0..2)
            .map(|i| LinkSpec {
                a: i,
                b: i + 1,
                a_tx: 40_000,
                a_rx: 40_000,
                b_tx: 40_000,
                b_rx: 40_000,
                kind: TransportKind::Emulated,
            })
            .collect();
        run_discovery_and_handoff(3, chain3, RoutingPolicy::Ecmp, Some(3));

        // 6-node chain
        let chain6 = (0..5)
            .map(|i| LinkSpec {
                a: i,
                b: i + 1,
                a_tx: 40_000,
                a_rx: 40_000,
                b_tx: 40_000,
                b_rx: 40_000,
                kind: TransportKind::Emulated,
            })
            .collect();
        run_discovery_and_handoff(6, chain6, RoutingPolicy::Ecmp, Some(6));

        // 4-node ring
        let ring4 = vec![(0, 1), (1, 2), (2, 3), (3, 0)]
            .into_iter()
            .map(|(a, b)| LinkSpec {
                a,
                b,
                a_tx: 40_000,
                a_rx: 40_000,
                b_tx: 40_000,
                b_rx: 40_000,
                kind: TransportKind::Emulated,
            })
            .collect();
        run_discovery_and_handoff(4, ring4, RoutingPolicy::Wcmp, None);

        // 5-node star
        let star5 = (1..5)
            .map(|i| LinkSpec {
                a: 0,
                b: i,
                a_tx: 80_000,
                a_rx: 80_000,
                b_tx: 80_000,
                b_rx: 80_000,
                kind: TransportKind::Usb4Stream,
            })
            .collect();
        run_discovery_and_handoff(5, star5, RoutingPolicy::Ecmp, Some(5));

        // Dual-rail mixed-speed (80G + 20G) and asymmetric (120G/40G) between 2 nodes
        let mixed = vec![
            LinkSpec {
                a: 0,
                b: 1,
                a_tx: 80_000,
                a_rx: 80_000,
                b_tx: 80_000,
                b_rx: 80_000,
                kind: TransportKind::ThunderboltRdma,
            },
            LinkSpec {
                a: 0,
                b: 1,
                a_tx: 20_000,
                a_rx: 20_000,
                b_tx: 20_000,
                b_rx: 20_000,
                kind: TransportKind::Usb4Ip,
            },
            LinkSpec {
                a: 0,
                b: 1,
                a_tx: 120_000,
                a_rx: 40_000,
                b_tx: 40_000,
                b_rx: 120_000,
                kind: TransportKind::Usb4Stream,
            },
        ];
        let clusters = run_discovery_and_handoff(2, mixed, RoutingPolicy::Wcmp, None);
        let c = &clusters[0];
        assert_eq!(c.links.len(), 3);
        let asym = c.links.iter().find(|l| l.is_asymmetric()).unwrap();
        assert_eq!(asym.speed_a_to_b(), 120_000);
        assert_eq!(asym.speed_b_to_a(), 40_000);
        assert!(c.links.iter().any(|l| l.speed_mbps == 80_000));
        assert!(c.links.iter().any(|l| l.speed_mbps == 20_000));
    }
}
