use super::super::*;
use super::{
    bonded_pair_cluster, build_cluster_fabrics, link_pair, pair_cluster, ready_bonded_pair,
};
use crate::config::{Link, Node};
use crate::protocol::{CHUNK, FLAG_WITH_IMM};
use std::os::unix::net::UnixStream;
use usb4_stream_hal::{
    LinkCapabilities, TransportKind,
    memory::{DUAL_STRIPE_CHUNK, DUAL_STRIPE_THRESHOLD, StripeSchedule},
    stream::StreamLink,
};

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
        speed_a_to_b_mbps: None,
        speed_b_to_a_mbps: None,
        streams: None,
        express: None,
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
        speed_a_to_b_mbps: None,
        speed_b_to_a_mbps: None,
        streams: None,
        express: None,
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
            rx_speed_mbps: 0,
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
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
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
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
            },
        ],
        queue_depth: 16,
        timeout_ms: 2000,
        routing: crate::config::RoutingPolicy::Ecmp,
    };
    let (sa0, _sb0) = UnixStream::pair().unwrap();
    let (sa1, _sb1) = UnixStream::pair().unwrap();
    let caps_ip = LinkCapabilities {
        peer: 1,
        speed_mbps: 40_000,
        rx_speed_mbps: 0,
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
        rx_speed_mbps: 0,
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

#[test]
fn mixed_speed_bond_stripes_proportionally_and_pins_ordered_control() {
    let mut c = pair_cluster(2000);
    c.queue_depth = 24;
    c.links[0].speed_mbps = 80_000;
    c.links.push(Link {
        id: "slow".into(),
        a: 0,
        b: 1,
        endpoint_a: "e2".into(),
        endpoint_b: "e3".into(),
        controller_a: "c1".into(),
        controller_b: "c1".into(),
        speed_mbps: 20_000,
        speed_a_to_b_mbps: None,
        speed_b_to_a_mbps: None,
        streams: None,
        express: None,
    });
    let mut fabrics = build_cluster_fabrics(&c);
    let base = Instant::now();

    // Ordered RTS and small immediate writes must pin strictly to the 80G fast link (port 0).
    for req in 1..=6u64 {
        let mut rts = FrameHeader::control(Kind::Rts, 0, 1, c.epoch);
        rts.connection = req;
        rts.request = req;
        assert!(
            fabrics[0]
                .try_send_direct_at(rts, 0, base, &mut |_| Ok(()))
                .unwrap()
        );
        let mut imm = FrameHeader::control(Kind::RdmaWrite, 0, 1, c.epoch);
        imm.connection = req;
        imm.request = 100 + req;
        imm.flags = FLAG_WITH_IMM;
        imm.total = 256;
        assert!(
            fabrics[0]
                .try_send_direct_at(imm, 256, base, &mut |b| {
                    b.fill(req as u8);
                    Ok(())
                })
                .unwrap()
        );
    }
    assert_eq!(fabrics[0].ports[1].data_tx_bytes, 0);
    assert!(fabrics[0].ports[1].control.is_empty());

    // Settle the ordered immediate writes before measuring proportional bulk SWRR striping.
    let mut imm_recv = 0usize;
    for step in 0..40 {
        let t = base + Duration::from_millis(step);
        fabrics[0].poll_at(t).unwrap();
        fabrics[0].flush_tx().unwrap();
        fabrics[1]
            .poll_and_deliver_at(t, |h, _| {
                if h.kind == Kind::RdmaWrite {
                    imm_recv += 1;
                }
                Ok(())
            })
            .unwrap();
        fabrics[1].flush_tx().unwrap();
        if imm_recv == 6 && fabrics[0].ports[0].credits[0] >= 20 {
            break;
        }
    }
    assert_eq!(imm_recv, 6);

    // Multi-chunk bulk transfer should stripe roughly 4:1 across 80G vs 20G via SWRR.
    let chunks = 20usize;
    let total = (chunks * CHUNK) as u64;
    let mut sent = 0usize;
    let mut recv = 0usize;
    for step in 0..800 {
        let t = base + Duration::from_millis(step);
        while sent < chunks {
            let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 1, c.epoch);
            h.connection = 99;
            h.request = 99;
            h.offset = (sent * CHUNK) as u64;
            h.total = total;
            if fabrics[0]
                .try_send_direct_at(h, CHUNK, t, &mut |b| {
                    b.fill(0x42);
                    Ok(())
                })
                .unwrap()
            {
                sent += 1;
            } else {
                break;
            }
        }
        fabrics[0].poll_at(t).unwrap();
        fabrics[0].flush_tx().unwrap();
        fabrics[1]
            .poll_and_deliver_at(t, |h, _| {
                if h.request == 99 {
                    recv += 1;
                }
                Ok(())
            })
            .unwrap();
        fabrics[1].flush_tx().unwrap();
        if recv == chunks {
            break;
        }
    }
    assert_eq!(recv, chunks);
    let counts: Vec<(u64, u64)> = fabrics[0].link_payload_bytes().collect();
    assert!(
        counts[0].0 >= counts[1].0 * 3,
        "expected ~4:1 striping across 80G/20G, got {counts:?}"
    );
    assert!(
        counts[1].0 > 0,
        "slow link should carry proportional bulk chunks"
    );
}

#[test]
fn single_one_mib_write_stripes_64k_round_robin_across_dual_links() {
    let mut c = bonded_pair_cluster(2000);
    c.queue_depth = 24;
    let (mut f0, mut f1, base) = ready_bonded_pair(&c);
    let total = DUAL_STRIPE_THRESHOLD;
    let schedule = StripeSchedule::new(total, 2);
    assert!(schedule.is_striped());
    assert_eq!(schedule.chunk_count(), 16);

    let mut sent = 0usize;
    let mut received = 0usize;
    let mut reconstructed = vec![0u8; total];
    let mut seen = [false; 16];
    let mut imm_values = Vec::new();
    for step in 0..4000 {
        let t = base + Duration::from_millis(200 + step);
        while sent < schedule.chunk_count() {
            let chunk = schedule.chunk_at(sent).unwrap();
            assert_eq!(chunk.len, DUAL_STRIPE_CHUNK);
            assert_eq!(chunk.link, sent % 2);
            let mut h = FrameHeader::control(Kind::RdmaWrite, 0, 1, c.epoch);
            h.connection = 7;
            h.request = 77;
            h.offset = chunk.offset as u64;
            h.total = total as u64;
            h.flags = FLAG_WITH_IMM;
            h.aux = total as u64;
            h.tag_or_imm = 0xABCD_1234;
            let off = chunk.offset;
            if f0
                .try_send_direct_at(h, chunk.len, t, &mut |b| {
                    for (i, byte) in b.iter_mut().enumerate() {
                        *byte = ((off + i) % 251) as u8;
                    }
                    Ok(())
                })
                .unwrap()
            {
                sent += 1;
            } else {
                break;
            }
        }
        f0.poll_at(t).unwrap();
        f0.flush_tx().unwrap();
        f1.poll_and_deliver_at(t, |h, payload| {
            assert_eq!(h.total, total as u64);
            assert_eq!(h.flags & FLAG_WITH_IMM, FLAG_WITH_IMM);
            assert_eq!(h.aux, total as u64);
            assert_eq!(h.tag_or_imm, 0xABCD_1234);
            let off = h.offset as usize;
            assert_eq!(payload.len(), DUAL_STRIPE_CHUNK);
            assert_eq!(off % DUAL_STRIPE_CHUNK, 0);
            let idx = off / DUAL_STRIPE_CHUNK;
            assert!(!seen[idx], "duplicate stripe chunk {idx}");
            seen[idx] = true;
            reconstructed[off..off + payload.len()].copy_from_slice(payload);
            imm_values.push(h.tag_or_imm);
            received += 1;
            Ok(())
        })
        .unwrap();
        f1.flush_tx().unwrap();
        if received == schedule.chunk_count() {
            break;
        }
    }
    assert_eq!(received, schedule.chunk_count());
    assert!(seen.iter().all(|&s| s));
    assert_eq!(imm_values.len(), schedule.chunk_count());
    assert!(imm_values.iter().all(|&imm| imm == 0xABCD_1234));
    for (i, byte) in reconstructed.iter().enumerate() {
        assert_eq!(*byte, (i % 251) as u8, "byte mismatch at {i}");
    }
    let tx: Vec<(u64, u64)> = f0.link_payload_bytes().collect();
    assert_eq!(tx[0].0, (total / 2) as u64);
    assert_eq!(tx[1].0, (total / 2) as u64);
}
