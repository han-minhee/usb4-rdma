use super::super::*;
use super::{build_cluster_fabrics, test_topology};
use crate::config::{Link, Node};
use crate::protocol::{CHUNK, FLAG_WITH_IMM};

#[test]
fn all_pairs_deliver_data_and_writes_under_credit_pressure() {
    for edges in [
        vec![(0, 1)],
        vec![(0, 1), (0, 1)],
        vec![(0, 1), (1, 2)],
        vec![(0, 1), (1, 2), (2, 3), (3, 0)],
        vec![(0, 1), (0, 2), (0, 3), (1, 2), (1, 3), (2, 3)],
    ] {
        let cluster = test_topology(edges);
        let mut fabrics = build_cluster_fabrics(&cluster);
        let n = fabrics.len() as u32;
        let mut flows = (0..n)
            .flat_map(|src| {
                (0..n)
                    .filter(move |&dst| src != dst)
                    .map(move |dst| (src, dst, 0u64))
            })
            .collect::<Vec<_>>();
        let mut seen = std::collections::BTreeSet::new();
        let base = Instant::now();
        // Each flow offers twice the queue depth. Retry only unaccepted frames.
        for step in 0..1000 {
            let now = base + Duration::from_millis(step);
            for (src, dst, next) in &mut flows {
                while *next < 8 {
                    let kind = if *next % 2 == 0 {
                        Kind::Data
                    } else {
                        Kind::RdmaWrite
                    };
                    let mut h = FrameHeader::control(kind, *src, *dst, cluster.epoch);
                    h.connection = u64::from(*src * n + *dst) + 1;
                    h.request = *next + 1;
                    h.total = 4093;
                    if !fabrics[*src as usize]
                        .try_send_direct_at(h, 4093, now, &mut |buf| {
                            buf.fill((h.connection * 8 + h.request) as u8);
                            Ok(())
                        })
                        .unwrap()
                    {
                        break;
                    }
                    *next += 1;
                }
            }
            for (id, fabric) in fabrics.iter_mut().enumerate() {
                fabric
                    .poll_and_deliver_at(now, |h, bytes| {
                        assert_eq!(h.destination as usize, id);
                        assert!(h.source < n && h.source != h.destination);
                        assert!((1..=8).contains(&h.request));
                        assert_eq!(
                            h.kind,
                            if h.request % 2 == 1 {
                                Kind::Data
                            } else {
                                Kind::RdmaWrite
                            }
                        );
                        assert_eq!(h.connection, u64::from(h.source * n + h.destination) + 1);
                        assert_eq!(bytes.len(), 4093);
                        assert!(
                            bytes
                                .iter()
                                .all(|&b| b == (h.connection * 8 + h.request) as u8)
                        );
                        assert!(seen.insert((h.source, h.destination, h.request)));
                        Ok(())
                    })
                    .unwrap();
                fabric.flush_tx().unwrap();
            }
            if seen.len() == flows.len() * 8 {
                break;
            }
        }
        assert_eq!(seen.len(), flows.len() * 8, "links: {:?}", cluster.links);
    }
}

#[test]
fn four_node_ring_ecmp_stripes_both_halves_without_deadlock() {
    let c = test_topology(vec![(0, 1), (1, 2), (2, 3), (3, 0)]);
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
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
            })
            .collect(),
        queue_depth: 16,
        timeout_ms: 4000,
        routing: crate::config::RoutingPolicy::Ecmp,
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
fn wcmp_unequal_speed_ring_stripes_proportionally_without_deadlock() {
    let mut c = Cluster::ring(4, 1, 80_000, 16, 4000, 21).unwrap();
    c.routing = crate::config::RoutingPolicy::Wcmp;
    // Lower half (0-3-2) runs at 40G while upper half (0-1-2) runs at 80G.
    c.links[2].speed_mbps = 40_000;
    c.links[3].speed_mbps = 40_000;
    let mut fabrics = build_cluster_fabrics(&c);
    let base = Instant::now();

    // Control stays pinned to the 80G primary path (path 0).
    let mut rts = FrameHeader::control(Kind::Rts, 0, 2, c.epoch);
    rts.connection = 1;
    rts.request = 1;
    assert!(
        fabrics[0]
            .try_send_direct_at(rts, 0, base, &mut |_| Ok(()))
            .unwrap()
    );
    assert!(fabrics[0].ports[0].data_tx_bytes == 0);

    let chunks = 12usize;
    let total = (chunks * CHUNK) as u64;
    let mut sent = 0usize;
    let mut recv = 0usize;
    let mut path_hits = [0usize; 2];
    for step in 0..800 {
        let t = base + Duration::from_millis(step);
        while sent < chunks {
            let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 2, c.epoch);
            h.connection = 5;
            h.request = 50;
            h.offset = (sent * CHUNK) as u64;
            h.total = total;
            if fabrics[0]
                .try_send_direct_at(h, CHUNK, t, &mut |b| {
                    b.fill(0x55);
                    Ok(())
                })
                .unwrap()
            {
                sent += 1;
            } else {
                break;
            }
        }
        for (idx, f) in fabrics.iter_mut().enumerate() {
            if idx == 2 {
                f.poll_and_deliver_at(t, |h, _| {
                    if h.request == 50 {
                        path_hits[h.route_path()] += 1;
                        recv += 1;
                    }
                    Ok(())
                })
                .unwrap();
            } else {
                f.poll_at(t).unwrap();
            }
            f.flush_tx().unwrap();
        }
        if recv == chunks {
            break;
        }
    }
    assert_eq!(recv, chunks);
    assert_eq!(
        path_hits,
        [8, 4],
        "expected 2:1 WCMP split on 80G vs 40G ring halves"
    );
}

#[test]
fn daisy_chains_16_and_70_nodes_deliver_end_to_end() {
    for nodes in [16usize, 70usize] {
        let c = Cluster::chain(nodes, 1, 40_000, 8, 60_000, 30 + nodes as u64).unwrap();
        let mut fabrics = build_cluster_fabrics(&c);
        let dst = (nodes - 1) as NodeId;
        let base = Instant::now();
        let mut h = FrameHeader::control(Kind::RdmaWrite, 0, dst, c.epoch);
        h.connection = 1;
        h.request = 7;
        h.total = 128;
        assert!(
            fabrics[0]
                .try_send_direct_at(h, 128, base, &mut |b| {
                    b.fill(0x9A);
                    Ok(())
                })
                .unwrap()
        );
        let expected_initial_hops = if nodes - 1 < 64 { 64 } else { 255 };
        let mut got_hops = None;
        for step in 0..(nodes * 6 + 100) {
            let t = base + Duration::from_millis(step as u64);
            for (idx, f) in fabrics.iter_mut().enumerate() {
                if idx == dst as usize {
                    f.poll_and_deliver_at(t, |hdr, data| {
                        assert_eq!(hdr.source, 0);
                        assert_eq!(data, &[0x9A; 128]);
                        got_hops = Some(hdr.hops);
                        Ok(())
                    })
                    .unwrap();
                } else {
                    f.poll_at(t).unwrap();
                }
                f.flush_tx().unwrap();
            }
            if got_hops.is_some() {
                break;
            }
        }
        // Only intermediate relays (nodes - 2) decrement hops; origin does not.
        assert_eq!(
            got_hops,
            Some(expected_initial_hops - (nodes as u32 - 2)),
            "nodes={nodes}"
        );
    }
}

#[test]
fn star_20_leaf_hub_forwards_under_credit_pressure() {
    let c = Cluster::star(21, 1, 40_000, 4, 10_000, 55).unwrap();
    let mut fabrics = build_cluster_fabrics(&c);
    let base = Instant::now();
    // Each leaf i in 1..=20 sends 2 frames to leaf ((i % 20) + 1) through hub 0.
    let mut sent = [0usize; 21];
    let mut recv = 0usize;
    for step in 0..800 {
        let t = base + Duration::from_millis(step);
        for src in 1..=20u32 {
            let dst = (src % 20) + 1;
            while sent[src as usize] < 2 {
                let mut h = FrameHeader::control(Kind::RdmaWrite, src, dst, c.epoch);
                h.connection = u64::from(src);
                h.request = (sent[src as usize] + 1) as u64;
                h.total = 1024;
                if fabrics[src as usize]
                    .try_send_direct_at(h, 1024, t, &mut |b| {
                        b.fill(src as u8);
                        Ok(())
                    })
                    .unwrap()
                {
                    sent[src as usize] += 1;
                } else {
                    break;
                }
            }
        }
        for (idx, f) in fabrics.iter_mut().enumerate() {
            if idx == 0 {
                f.poll_at(t).unwrap();
            } else {
                f.poll_and_deliver_at(t, |hdr, data| {
                    assert_eq!(hdr.destination as usize, idx);
                    assert_eq!(data.len(), 1024);
                    assert!(data.iter().all(|&b| b == hdr.source as u8));
                    recv += 1;
                    Ok(())
                })
                .unwrap();
            }
            f.flush_tx().unwrap();
        }
        if recv == 40 {
            break;
        }
    }
    assert_eq!(recv, 40);
}
