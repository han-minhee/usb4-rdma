use super::*;

fn ipv4_packet(dst: [u8; 4], payload: &[u8]) -> Vec<u8> {
    let mut pkt = vec![0u8; 20 + payload.len()];
    pkt[0] = 0x45;
    let total = pkt.len() as u16;
    pkt[2..4].copy_from_slice(&total.to_be_bytes());
    pkt[12..16].copy_from_slice(&[10, 254, 0, 1]);
    pkt[16..20].copy_from_slice(&dst);
    pkt[20..].copy_from_slice(payload);
    pkt
}

#[test]
fn parses_subnet_and_routes_ipv4() {
    let prefix = OobConfig::parse_subnet("10.254.0").unwrap();
    assert_eq!(prefix, [10, 254, 0]);
    assert!(OobConfig::parse_subnet("10.254").is_err());
    assert!(OobConfig::parse_subnet("10.254.0.1").is_err());
    assert!(OobConfig::parse_subnet("10.256.0").is_err());

    assert_eq!(node_ipv4(prefix, 0).unwrap(), [10, 254, 0, 1]);
    assert_eq!(node_ipv4(prefix, 1).unwrap(), [10, 254, 0, 2]);
    assert_eq!(node_ipv4(prefix, 253).unwrap(), [10, 254, 0, 254]);
    assert!(node_ipv4(prefix, 254).is_err());
    assert!(node_ipv4(prefix, 255).is_err());

    let node1_ip = node_ipv4(prefix, 1).unwrap();
    assert_eq!(
        route_ipv4_packet(&ipv4_packet(node1_ip, b"hi"), prefix, 0),
        Some(OobDest::Node(1))
    );
    assert_eq!(
        route_ipv4_packet(&ipv4_packet([10, 254, 0, 1], b"self"), prefix, 0),
        None
    );
    assert_eq!(
        route_ipv4_packet(&ipv4_packet([10, 254, 0, 255], b"bc"), prefix, 0),
        Some(OobDest::Broadcast)
    );
    assert_eq!(
        route_ipv4_packet(&ipv4_packet([192, 168, 1, 2], b"other"), prefix, 0),
        None
    );
    assert_eq!(route_ipv4_packet(&[0x60; 40], prefix, 0), None);
}

#[test]
fn datagram_oob_round_trip() {
    let (mut dev, peer) = DatagramOobDevice::pair().unwrap();
    let pkt = ipv4_packet([10, 254, 0, 2], b"oob-hello");
    assert!(peer.send_packet(&pkt).is_ok());
    let mut buf = [0u8; 256];
    assert_eq!(dev.try_read_packet(&mut buf).unwrap(), Some(pkt.len()));
    assert_eq!(&buf[..pkt.len()], pkt.as_slice());
    assert!(dev.try_write_packet(&pkt).unwrap());
    assert_eq!(peer.recv_packet(&mut buf).unwrap(), Some(pkt.len()));
}

#[test]
fn service_forwards_oob_packets_and_drops_unknown_peers() {
    use crate::{
        ChecksumMode, Fabric, Service,
        config::{Cluster, Link, Node},
        ipc::{Server, Welcome},
    };
    use std::{
        os::unix::net::UnixStream,
        time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    };
    use usb4_stream_hal::{LinkCapabilities, TransportKind, stream::StreamLink};

    let tmp = std::env::temp_dir().join(format!(
        "u4rd-oob-svc-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp).unwrap();
    let cluster = Cluster {
        epoch: 11,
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
            speed_mbps: 40_000,
            speed_a_to_b_mbps: None,
            speed_b_to_a_mbps: None,
            streams: None,
            express: None,
        }],
        queue_depth: 16,
        timeout_ms: 2000,
        routing: crate::config::RoutingPolicy::Ecmp,
    };
    let (sa, sb) = UnixStream::pair().unwrap();
    sa.set_nonblocking(true).unwrap();
    sb.set_nonblocking(true).unwrap();
    let caps = |peer| LinkCapabilities {
        peer,
        speed_mbps: 40_000,
        rx_speed_mbps: 0,
        controller_group: 0,
        transport_kind: TransportKind::Emulated,
        kernel_copies: false,
        fixed_buffers: false,
        sqpoll: false,
        zero_copy_dma: false,
    };
    let f0 = Fabric::new(
        &cluster,
        0,
        vec![Box::new(StreamLink::new(Box::new(sa), caps(1)))],
    )
    .unwrap()
    .with_checksum_mode(ChecksumMode::HeaderOnly);
    let f1 = Fabric::new(
        &cluster,
        1,
        vec![Box::new(StreamLink::new(Box::new(sb), caps(0)))],
    )
    .unwrap()
    .with_checksum_mode(ChecksumMode::HeaderOnly);

    let srv0 = Server::bind(
        &tmp.join("n0.sock"),
        Welcome {
            node: 0,
            epoch: 11,
            digest: cluster.digest(),
            client: 0,
        },
    )
    .unwrap();
    let srv1 = Server::bind(
        &tmp.join("n1.sock"),
        Welcome {
            node: 1,
            epoch: 11,
            digest: cluster.digest(),
            client: 0,
        },
    )
    .unwrap();

    let (oob0, peer0) = DatagramOobDevice::pair().unwrap();
    let (oob1, peer1) = DatagramOobDevice::pair().unwrap();
    let mut s0 = Service::with_max_mr_bytes(f0, srv0, 2000, 1024 * 1024)
        .with_oob(Box::new(oob0), OobConfig::new(0, vec![1]));
    let mut s1 = Service::with_max_mr_bytes(f1, srv1, 2000, 1024 * 1024)
        .with_oob(Box::new(oob1), OobConfig::new(1, vec![0]));

    let unknown_pkt = ipv4_packet([10, 254, 0, 99], b"drop-me");
    peer0.send_packet(&unknown_pkt).unwrap();
    let valid_pkt = ipv4_packet([10, 254, 0, 2], b"pmix-bootstrap");
    peer0.send_packet(&valid_pkt).unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut buf = [0u8; 256];
    let mut got = None;
    while Instant::now() < deadline {
        let now = Instant::now();
        s0.tick(now, false, 0, false).unwrap();
        s1.tick(now, false, 0, false).unwrap();
        if let Some(n) = peer1.recv_packet(&mut buf).unwrap() {
            got = Some(buf[..n].to_vec());
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(got.as_deref(), Some(valid_pkt.as_slice()));

    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let done = Arc::new(AtomicBool::new(false));
    let done_bg = Arc::clone(&done);
    let sock0 = tmp.join("n0.sock");
    let sock1 = tmp.join("n1.sock");
    let stats_handle = std::thread::spawn(move || {
        let ctx0 = crate::Context::open(&sock0).unwrap();
        let ctx1 = crate::Context::open(&sock1).unwrap();
        let st0 = ctx0.stats().unwrap();
        let st1 = ctx1.stats().unwrap();
        done_bg.store(true, Ordering::Release);
        (st0, st1)
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while !done.load(Ordering::Acquire) && Instant::now() < deadline {
        let now = Instant::now();
        s0.tick(now, true, 0, false).unwrap();
        s1.tick(now, true, 0, false).unwrap();
        std::thread::yield_now();
    }
    assert!(done.load(Ordering::Acquire), "OOB stats check timed out");
    let (st0, st1) = stats_handle.join().unwrap();
    assert!(st0.oob_enabled && st1.oob_enabled);
    assert_eq!(st0.oob_tx_packets, 1);
    assert_eq!(st1.oob_rx_packets, 1);
    assert_eq!(st0.checksum_mode, ChecksumMode::HeaderOnly);
    assert_eq!(st0.link_count, 1);

    let _ = std::fs::remove_dir_all(&tmp);
}
