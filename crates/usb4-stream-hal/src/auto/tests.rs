use super::*;
use crate::TransportKind;
use std::net::TcpListener;

#[test]
fn parses_endpoint_uris_and_legacy_paths() {
    assert_eq!(
        parse_endpoint("auto://169.254.1.2:19400?dev=rdma_en1&iface=en1&role=connect").unwrap(),
        EndpointSpec::Auto {
            addr: "169.254.1.2:19400".into(),
            rdma_dev: Some("rdma_en1".into()),
            iface: Some("en1".into()),
            role: Some(LinkRole::Connect),
        }
    );
    assert_eq!(
        parse_endpoint("rdma://[fe80::1%en1]:19400?role=listen").unwrap(),
        EndpointSpec::Rdma {
            addr: "[fe80::1%en1]:19400".into(),
            rdma_dev: None,
            iface: None,
            role: Some(LinkRole::Listen),
        }
    );
    assert_eq!(
        parse_endpoint("usb4-ip://169.254.1.2:19400?iface=thunderbolt0").unwrap(),
        EndpointSpec::Usb4Ip {
            addr: "169.254.1.2:19400".into(),
            iface: Some("thunderbolt0".into()),
            role: None,
        }
    );
    assert_eq!(
        parse_endpoint("nd2://192.168.10.2:19400?role=connect").unwrap(),
        EndpointSpec::Nd2 {
            addr: "192.168.10.2:19400".into(),
            iface: None,
            role: Some(LinkRole::Connect),
        }
    );
    assert!(parse_endpoint("usb4-ip://169.254.1.2:19400?dev=rdma_en1").is_err());
    assert!(parse_endpoint("usb4-ip://169.254.1.2:19400?iface=bad/name").is_err());
    assert!(parse_endpoint("usb4-ip://169.254.1.2:19400?role=invalid").is_err());
    assert!(
        parse_endpoint("tcp://10.0.0.1").is_err()
            || matches!(
                parse_endpoint("tcp://10.0.0.1"),
                Ok(EndpointSpec::Usb4Stream(_))
            )
    );
    assert_eq!(
        parse_endpoint("/sys/kernel/config/thunderbolt/stream/0-1.0/u4rd").unwrap(),
        EndpointSpec::Usb4Stream(PathBuf::from(
            "/sys/kernel/config/thunderbolt/stream/0-1.0/u4rd"
        ))
    );
    assert!(parse_endpoint("auto://?dev=x").is_err());
    assert!(parse_endpoint("auto://127.0.0.1:1?foo=bar").is_err());
}

#[test]
fn negotiation_frame_round_trip() {
    let orig = LinkNegotiation {
        mode: NegotiateMode::Auto,
        flags: CAP_TB_RDMA,
        qpn: 0x1234,
        psn: 0x5678,
        lid: 9,
        mtu: 5,
        gid_index: 1,
        gid: [0xAB; 16],
        device_guid: 0xDEAD_BEEF_CAFE_BABE,
        speed_mbps: 120_000,
        desired_lanes: 4,
        rx_speed_mbps: 40_000,
    };
    let encoded = orig.encode();
    let decoded = LinkNegotiation::decode(&encoded).unwrap();
    assert_eq!(decoded, orig);
    let mut legacy = encoded;
    legacy[48] = 0;
    legacy[52..56].fill(0);
    let leg = LinkNegotiation::decode(&legacy).unwrap();
    assert_eq!(leg.desired_lanes, 0);
    assert_eq!(leg.rx_speed_mbps, 0);
}

#[test]
fn negotiate_over_tcp_ex_agrees_min_lanes_and_express() {
    let caps = |peer, tx_mbps, rx_mbps| LinkCapabilities {
        peer,
        speed_mbps: tx_mbps,
        rx_speed_mbps: rx_mbps,
        controller_group: 0,
        transport_kind: TransportKind::Usb4Ip,
        kernel_copies: true,
        fixed_buffers: false,
        sqpoll: false,
        zero_copy_dma: false,
    };
    for (srv_expr, cli_expr, expect_expr) in [
        (true, true, true),
        (true, false, false),
        (false, true, false),
        (false, false, false),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            negotiate_over_tcp_ex(
                s,
                NegotiateMode::Usb4IpOnly,
                None,
                2,
                srv_expr,
                caps(0, 40_000, 120_000),
                16,
                Duration::from_secs(3),
            )
            .unwrap()
        });
        let cli_s = TcpStream::connect(addr).unwrap();
        let cli = negotiate_over_tcp_ex(
            cli_s,
            NegotiateMode::Usb4IpOnly,
            None,
            4,
            cli_expr,
            caps(1, 120_000, 40_000),
            16,
            Duration::from_secs(3),
        )
        .unwrap();
        let srv = srv.join().unwrap();
        match (cli, srv) {
            (
                NegotiatedTransport::Usb4Ip {
                    agreed_lanes: cl,
                    express: ce,
                    caps: ccaps,
                    ..
                },
                NegotiatedTransport::Usb4Ip {
                    agreed_lanes: sl,
                    express: se,
                    caps: scaps,
                    ..
                },
            ) => {
                assert_eq!(cl, 2);
                assert_eq!(sl, 2);
                assert_eq!(ce, expect_expr);
                assert_eq!(se, expect_expr);
                assert_eq!(ccaps.tx_speed_mbps(), 120_000);
                assert_eq!(ccaps.effective_rx_speed_mbps(), 40_000);
                assert_eq!(scaps.tx_speed_mbps(), 40_000);
                assert_eq!(scaps.effective_rx_speed_mbps(), 120_000);
            }
            _ => panic!("expected Usb4Ip negotiated transport"),
        }
    }
}

#[test]
fn auto_negotiation_falls_back_cleanly_to_usb4_ip_and_rejects_rdma_only() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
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

    // 1. Auto <-> Usb4IpOnly falls back to Usb4Ip cleanly even if one side could probe RDMA.
    let srv = std::thread::spawn(move || {
        let (s, _) = listener.accept().unwrap();
        negotiate_over_tcp(
            s,
            NegotiateMode::Usb4IpOnly,
            None,
            caps(0),
            16,
            Duration::from_secs(3),
        )
        .unwrap()
    });
    let cli_s = TcpStream::connect(addr).unwrap();
    let cli_link = negotiate_over_tcp(
        cli_s,
        NegotiateMode::Auto,
        None,
        caps(1),
        16,
        Duration::from_secs(3),
    )
    .unwrap();
    let srv_link = srv.join().unwrap();
    assert_eq!(
        cli_link.capabilities().transport_kind,
        TransportKind::Usb4Ip
    );
    assert_eq!(
        srv_link.capabilities().transport_kind,
        TransportKind::Usb4Ip
    );

    // 2. RdmaOnly fails with explicit error when peer is Usb4IpOnly (or lacks RDMA).
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let srv2 = std::thread::spawn(move || {
        let (s, _) = listener2.accept().unwrap();
        let _ = negotiate_over_tcp(
            s,
            NegotiateMode::Usb4IpOnly,
            None,
            caps(0),
            16,
            Duration::from_secs(3),
        );
    });
    let cli_s2 = TcpStream::connect(addr2).unwrap();
    let res = negotiate_over_tcp(
        cli_s2,
        NegotiateMode::RdmaOnly,
        None,
        caps(1),
        16,
        Duration::from_secs(3),
    );
    assert!(res.is_err());
    let _ = srv2.join();
}
