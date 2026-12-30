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
