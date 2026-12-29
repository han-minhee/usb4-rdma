use super::*;
use crate::config::{Link, Node};
use std::os::unix::net::UnixStream;
use usb4_stream_hal::{LinkCapabilities, TransportKind, stream::StreamLink};

mod bonding;
mod forwarding;
mod liveness;
mod topologies;

pub(super) fn link_pair() -> (StreamLink, StreamLink) {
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

pub(super) fn build_cluster_fabrics(c: &Cluster) -> Vec<Fabric> {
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

pub(super) fn pair_cluster(timeout_ms: u64) -> Cluster {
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

pub(super) fn bonded_pair_cluster(timeout_ms: u64) -> Cluster {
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

pub(super) fn ready_bonded_pair(cluster: &Cluster) -> (Fabric, Fabric, Instant) {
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

pub(super) fn test_topology(edges: Vec<(NodeId, NodeId)>) -> Cluster {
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
