use super::{
    addr::bind_reuse_listener_on_iface,
    beacon::{decode_beacon, encode_beacon},
    lanes::{LANE_FLAG_EXPRESS, encode_lane_header},
    *,
};
use crate::StreamTransport;
use std::{
    io::Write,
    net::{IpAddr, Ipv4Addr, TcpStream},
    time::{Duration, Instant},
};
use usb4_proto::protocol::{FrameHeader, Kind, Packet};

#[test]
fn parses_macos_networksetup_thunderbolt_ports() {
    let sample = "\
Hardware Port: Ethernet Adapter (en3)
Device: en3
Ethernet Address: 32:67:7c:3f:a9:0a

Hardware Port: Thunderbolt Bridge
Device: bridge0
Ethernet Address: 36:8b:6e:2f:ce:00

Hardware Port: Wi-Fi
Device: en0
Ethernet Address: a0:9a:8e:18:56:fb

Hardware Port: Thunderbolt 1
Device: en1
Ethernet Address: 36:8b:6e:2f:ce:00

Hardware Port: Thunderbolt 2
Device: en2
Ethernet Address: 36:8b:6e:2f:ce:04
";
    let ports = parse_macos_hardware_ports(sample);
    assert_eq!(
        ports,
        vec![
            ("Thunderbolt Bridge".to_string(), "bridge0".to_string()),
            ("Thunderbolt 1".to_string(), "en1".to_string()),
            ("Thunderbolt 2".to_string(), "en2".to_string()),
        ]
    );
}

#[test]
fn parses_macos_ifconfig_active_status() {
    let sample = "\
en0: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500
\tinet 192.168.1.42 netmask 0xffff0000 broadcast 192.168.255.255
\tstatus: active
en1: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 9000
\tstatus: inactive
bridge0: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500
\tstatus: inactive
";
    let (active, mtus) = parse_macos_ifconfig_info(sample);
    assert!(active.contains("en0"));
    assert!(!active.contains("en1"));
    assert!(!active.contains("bridge0"));
    assert_eq!(mtus.get("en1"), Some(&9000));
    assert_eq!(mtus.get("bridge0"), Some(&1500));
}

#[test]
fn parses_macos_tb_speeds_and_sub_lanes() {
    let sample = "\
Thunderbolt/USB4:
    Thunderbolt/USB4 Bus 1:
      Port:
          Status: No device connected
          Speed: Up to 40 Gb/s
          Receptacle: 2
    Thunderbolt/USB4 Bus 0:
      Port:
          Status: Device connected
          Speed: 20 Gb/s
          Receptacle: 1
";
    let speeds = parse_macos_thunderbolt_speeds(sample);
    assert_eq!(speeds.get(&1), Some(&20_000));
    assert_eq!(speeds.get(&2), None);

    let listener = bind_listener_for_peer(Some("127.0.0.1:0")).unwrap();
    let addr = listener.local_addr().unwrap();
    let l2 = listener.try_clone().unwrap();
    let srv = std::thread::spawn(move || {
        accept_tcp_sub_lanes(
            &l2,
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
            77,
            3,
            Duration::from_secs(3),
        )
        .unwrap()
    });
    let cli_lanes = connect_tcp_sub_lanes(addr, None, 77, 3, Duration::from_secs(3)).unwrap();
    let srv_lanes = srv.join().unwrap();
    assert_eq!(cli_lanes.len(), 2);
    assert_eq!(srv_lanes.len(), 2);

    // Verify express lane negotiation for total_lanes=1 and total_lanes=2 (out-of-order arrival).
    for total_lanes in [1usize, 2] {
        let l3 = listener.try_clone().unwrap();
        let srv_e = std::thread::spawn(move || {
            accept_tcp_lanes(
                &l3,
                Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                99,
                total_lanes,
                true,
                Duration::from_secs(3),
            )
            .unwrap()
        });
        // Send express lanes in reverse order before bulk sub-lanes.
        let mut cli_expr: Vec<Option<TcpStream>> = (0..total_lanes).map(|_| None).collect();
        for lane_idx in (0..total_lanes).rev() {
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_nonblocking(false).unwrap();
            s.write_all(&encode_lane_header(
                99,
                LANE_FLAG_EXPRESS | lane_idx as u8,
                total_lanes as u8,
            ))
            .unwrap();
            s.flush().unwrap();
            configure_tcp_express_socket(&s).unwrap();
            cli_expr[lane_idx] = Some(s);
        }
        let mut cli_bulk = Vec::new();
        for lane_idx in 1..total_lanes {
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_nonblocking(false).unwrap();
            s.write_all(&encode_lane_header(99, lane_idx as u8, total_lanes as u8))
                .unwrap();
            s.flush().unwrap();
            configure_tcp_socket(&s).unwrap();
            cli_bulk.push(s);
        }
        let srv_set = srv_e.join().unwrap();
        assert_eq!(srv_set.extra_bulk.len(), total_lanes - 1);
        assert_eq!(cli_bulk.len(), total_lanes - 1);
        assert_eq!(srv_set.express.len(), total_lanes);
        assert!(srv_set.express.iter().all(Option::is_some));
        assert!(cli_expr.iter().all(Option::is_some));
    }
}

#[test]
fn splits_and_resolves_ipv4_and_ipv6_addresses() {
    assert_eq!(
        split_host_port("169.254.10.2:19400", 19400).unwrap(),
        ("169.254.10.2".into(), 19400)
    );
    assert_eq!(
        split_host_port("169.254.10.2", 19400).unwrap(),
        ("169.254.10.2".into(), 19400)
    );
    assert_eq!(
        split_host_port("[fe80::1%en1]:19500", 19400).unwrap(),
        ("fe80::1%en1".into(), 19500)
    );
    assert_eq!(
        split_host_port("[::1]", 19400).unwrap(),
        ("::1".into(), 19400)
    );
    let resolved = resolve_socket_addrs("127.0.0.1:19400", 19400).unwrap();
    assert_eq!(resolved[0], "127.0.0.1:19400".parse().unwrap());
}

#[test]
fn beacon_round_trip() {
    let pkt = encode_beacon(42, 1, 19405);
    assert_eq!(decode_beacon(&pkt), Some((42, 1, 19405)));
    assert_eq!(decode_beacon(&pkt[..10]), None);
}

#[test]
fn tcp_peer_connect_and_stream_link_round_trip() {
    let listener = bind_reuse_listener_on_iface("127.0.0.1:0".parse().unwrap(), None).unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let bind_addr = format!("127.0.0.1:{port}");
    let srv_bind = bind_addr.clone();
    let srv = std::thread::spawn(move || {
        connect_tcp_peer(Some(&srv_bind), None, true, Duration::from_secs(3)).unwrap()
    });
    let cli_stream =
        connect_tcp_peer(None, Some(&bind_addr), false, Duration::from_secs(3)).unwrap();
    let srv_stream = srv.join().unwrap();

    let caps = |peer| LinkCapabilities {
        peer,
        speed_mbps: 40_000,
        rx_speed_mbps: 0,
        controller_group: 0,
        transport_kind: TransportKind::Usb4Ip,
        kernel_copies: true,
        fixed_buffers: false,
        sqpoll: false,
        zero_copy_dma: false,
    };
    let mut link0 = open_link(srv_stream, caps(1), 16).unwrap();
    let mut link1 = open_link(cli_stream, caps(0), 16).unwrap();
    assert_eq!(link0.capabilities().transport_kind, TransportKind::Usb4Ip);

    let mut hdr = FrameHeader::control(Kind::Data, 0, 1, 1);
    hdr.total = 12;
    let pkt = Packet::new(hdr, b"usb4-ip-ping").unwrap();
    link0.try_submit(&pkt).unwrap().unwrap();
    link0.flush().unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut received = None;
    while Instant::now() < deadline {
        if let Some(crate::Event::Received(p)) = link1.poll().unwrap() {
            received = Some(p.data().to_vec());
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(received.as_deref(), Some(b"usb4-ip-ping".as_slice()));
}

#[test]
fn warns_on_multiple_link_local_usb4_ip_interfaces() {
    let mk = |name: &str, ip: &str| Usb4IpInterface {
        name: name.into(),
        hardware_port: Some("thunderbolt-net".into()),
        ipv4: vec![ip.into()],
        ipv6: Vec::new(),
        speed_mbps: 40_000,
        tx_speed_mbps: 40_000,
        rx_speed_mbps: 40_000,
        mtu: Some(9000),
        up: true,
        is_bridge: false,
    };
    let hints = inspect_usb4_ip_tuning(&[
        mk("thunderbolt0", "169.254.1.1"),
        mk("thunderbolt1", "169.254.2.1"),
    ]);
    if cfg!(target_os = "linux") {
        assert!(
            hints.iter().any(|h| h.contains("?iface=<dev>")),
            "expected multi-interface link-local advisory, got {hints:?}"
        );
    }
}
