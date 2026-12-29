use super::super::*;
use super::build_cluster_fabrics;
use crate::config::{Link, Node};
use crate::protocol::CHUNK;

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
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
            })
            .collect(),
        queue_depth: 16,
        timeout_ms: 2000,
        routing: crate::config::RoutingPolicy::Ecmp,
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
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
            })
            .collect(),
        queue_depth: 8,
        timeout_ms: 2000,
        routing: crate::config::RoutingPolicy::Ecmp,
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
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
            })
            .collect(),
        queue_depth: 4,
        timeout_ms: 2000,
        routing: crate::config::RoutingPolicy::Ecmp,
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
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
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
        routing: crate::config::RoutingPolicy::Ecmp,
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
