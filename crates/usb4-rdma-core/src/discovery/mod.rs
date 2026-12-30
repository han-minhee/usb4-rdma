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
#[cfg(test)]
mod tests;
mod wire;

use wire::*;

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
