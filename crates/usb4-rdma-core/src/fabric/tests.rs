use super::*;
use crate::config::{Link, Node};
use crate::protocol::{CHUNK, FLAG_WITH_IMM};
use std::os::unix::net::UnixStream;
use usb4_stream_hal::{LinkCapabilities, TransportKind, stream::StreamLink};

fn link_pair() -> (StreamLink, StreamLink) {
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    b.set_nonblocking(true).unwrap();
    let caps = |peer| LinkCapabilities {
        peer,
        speed_mbps: 40000,
        rx_speed_mbps: 0,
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

fn build_cluster_fabrics(c: &Cluster) -> Vec<Fabric> {
    let n = c.nodes.len();
    let mut per_node: Vec<Vec<Box<dyn StreamTransport>>> = (0..n).map(|_| Vec::new()).collect();
    for (idx, l) in c.links.iter().enumerate() {
        let (sa, sb) = UnixStream::pair().unwrap();
        sa.set_nonblocking(true).unwrap();
        sb.set_nonblocking(true).unwrap();
        let caps_a = LinkCapabilities {
            peer: l.b,
            speed_mbps: l.speed_a_to_b(),
            rx_speed_mbps: l.speed_b_to_a(),
            controller_group: idx as u64,
            transport_kind: TransportKind::Emulated,
            kernel_copies: false,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        let caps_b = LinkCapabilities {
            peer: l.a,
            speed_mbps: l.speed_b_to_a(),
            rx_speed_mbps: l.speed_a_to_b(),
            controller_group: idx as u64,
            transport_kind: TransportKind::Emulated,
            kernel_copies: false,
            fixed_buffers: false,
            sqpoll: false,
            zero_copy_dma: false,
        };
        per_node[l.a as usize].push(Box::new(StreamLink::new(Box::new(sa), caps_a)));
        per_node[l.b as usize].push(Box::new(StreamLink::new(Box::new(sb), caps_b)));
    }
    let routes = Routes::new(c).unwrap();
    let mut fabrics: Vec<Fabric> = c
        .nodes
        .iter()
        .zip(per_node)
        .map(|(node, links)| Fabric::new_with_routes(c, node.id, routes.clone(), links).unwrap())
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
            speed_a_to_b_mbps: None,
            speed_b_to_a_mbps: None,
            streams: None,
            express: None,
        }],
        queue_depth: 4,
        timeout_ms,
        routing: crate::config::RoutingPolicy::Ecmp,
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
        speed_a_to_b_mbps: None,
        speed_b_to_a_mbps: None,
        streams: None,
        express: None,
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
    let path = std::env::temp_dir().join(format!("u4rd-stop-boundary-{}.sock", std::process::id()));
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

fn test_topology(edges: Vec<(NodeId, NodeId)>) -> Cluster {
    let last = *edges.iter().flat_map(|(a, b)| [a, b]).max().unwrap();
    Cluster {
        epoch: 14,
        nodes: (0..=last)
            .map(|id| Node {
                id,
                name: format!("n{id}"),
            })
            .collect(),
        links: edges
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
        queue_depth: 4,
        timeout_ms: 4000,
        routing: crate::config::RoutingPolicy::Ecmp,
    }
}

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
