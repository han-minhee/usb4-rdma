use super::*;
use crate::config::{Link, Node};

pub fn cluster(edges: &[(u32, u32)], n: u32) -> Cluster {
    let weighted: Vec<(u32, u32, u32)> = edges.iter().map(|&(a, b)| (a, b, 40000)).collect();
    weighted_cluster(&weighted, n)
}

fn weighted_cluster(edges: &[(u32, u32, u32)], n: u32) -> Cluster {
    Cluster {
        epoch: 9,
        nodes: (0..n)
            .map(|id| Node {
                id,
                name: id.to_string(),
            })
            .collect(),
        links: edges
            .iter()
            .enumerate()
            .map(|(i, &(a, b, speed_mbps))| Link {
                id: i.to_string(),
                a,
                b,
                endpoint_a: "a".into(),
                endpoint_b: "b".into(),
                controller_a: "a".into(),
                controller_b: "b".into(),
                speed_mbps,
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
            })
            .collect(),
        queue_depth: 4,
        timeout_ms: 1000,
        routing: RoutingPolicy::Ecmp,
    }
}

#[test]
fn direct_and_tree() {
    let c = cluster(&[(0, 1), (1, 2), (2, 3), (3, 0)], 4);
    let r = Routes::new(&c).unwrap();
    assert_eq!(r.path(0, 3).unwrap(), [0, 3]);
    assert_eq!(r.path(1, 3).unwrap(), [1, 0, 3]);
    assert!(r.verify_previous(1, 3, 3, 2).is_err());
    assert_eq!(r.routes(1, 3).unwrap().len(), 2);
    assert!(r.verify_previous_on_path(1, 3, 1, 3, 2).is_ok());
    r.verify_acyclic().unwrap();
}

#[test]
fn chains_have_exact_hop_counts_and_single_transit_vc() {
    for n in [3u32, 4, 8, 70] {
        let edges: Vec<(u32, u32)> = (0..n - 1).map(|i| (i, i + 1)).collect();
        let c = cluster(&edges, n);
        let r = Routes::new(&c).unwrap();
        assert_eq!(r.transit_vc_count(), 1);
        assert_eq!(r.max_hops(), (n - 1) as usize);
        let forward: Vec<u32> = (0..n).collect();
        assert_eq!(r.path(0, n - 1).unwrap(), forward);
        assert_eq!(r.routes(0, n - 1).unwrap()[0].vc, 1);
        r.verify_acyclic().unwrap();
    }
}

#[test]
fn rings_use_shortest_paths_ecmp_and_bounded_vcs() {
    let c5 = cluster(&[(0, 1), (1, 2), (2, 3), (3, 4), (4, 0)], 5);
    let r5 = Routes::new(&c5).unwrap();
    assert_eq!(r5.path(1, 3).unwrap(), [1, 2, 3]);
    assert_eq!(r5.max_hops(), 2);
    assert_eq!(r5.transit_vc_count(), 2);
    r5.verify_acyclic().unwrap();

    let c6 = cluster(&[(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, 0)], 6);
    let r6 = Routes::new(&c6).unwrap();
    assert_eq!(r6.path(2, 4).unwrap(), [2, 3, 4]);
    assert_eq!(r6.max_hops(), 3);
    let antipodal = r6.routes(0, 3).unwrap();
    assert_eq!(antipodal.len(), 2);
    assert_eq!(antipodal[0].nodes.len(), 4);
    assert_eq!(antipodal[1].nodes.len(), 4);
    assert_ne!(antipodal[0].nodes[1], antipodal[1].nodes[1]);
    assert_eq!(r6.transit_vc_count(), 2);
    r6.verify_acyclic().unwrap();
}

#[test]
fn grids_discover_manhattan_ecmp_paths_without_cycles() {
    // 2x3 grid: 0-1-2 / 3-4-5
    let c23 = cluster(&[(0, 1), (1, 2), (3, 4), (4, 5), (0, 3), (1, 4), (2, 5)], 6);
    let r23 = Routes::new(&c23).unwrap();
    assert_eq!(r23.max_hops(), 3);
    let diag23 = r23.routes(0, 4).unwrap();
    assert_eq!(diag23.len(), 2);
    assert!(diag23.iter().all(|rt| rt.nodes.len() == 3));
    r23.verify_acyclic().unwrap();

    // 3x3 grid: 0-1-2 / 3-4-5 / 6-7-8
    let c33 = cluster(
        &[
            (0, 1),
            (1, 2),
            (3, 4),
            (4, 5),
            (6, 7),
            (7, 8),
            (0, 3),
            (3, 6),
            (1, 4),
            (4, 7),
            (2, 5),
            (5, 8),
        ],
        9,
    );
    let r33 = Routes::new(&c33).unwrap();
    assert_eq!(r33.max_hops(), 4);
    let corner_to_corner = r33.routes(0, 8).unwrap();
    assert_eq!(corner_to_corner.len(), 2);
    assert!(corner_to_corner.iter().all(|rt| rt.nodes.len() == 5));
    assert_ne!(corner_to_corner[0].nodes[1], corner_to_corner[1].nodes[1]);
    r33.verify_acyclic().unwrap();
}

#[test]
fn asymmetric_bandwidth_prefers_higher_capacity_path() {
    let c = weighted_cluster(
        &[(0, 1, 80000), (1, 2, 80000), (2, 3, 40000), (3, 0, 40000)],
        4,
    );
    let r = Routes::new(&c).unwrap();
    let routes = r.routes(0, 2).unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].nodes, [0, 1, 2]);
    assert_eq!(routes[0].bottleneck_mbps, 80000);
    r.verify_acyclic().unwrap();
}

#[test]
fn full_mesh_uses_only_direct_vc() {
    let c = cluster(&[(0, 1), (0, 2), (0, 3), (1, 2), (1, 3), (2, 3)], 4);
    let r = Routes::new(&c).unwrap();
    assert_eq!(r.transit_vc_count(), 0);
    assert_eq!(r.vc_count(), 1);
    assert_eq!(r.max_hops(), 1);
    r.verify_acyclic().unwrap();
}

#[test]
fn asymmetric_directional_ring_routes_each_direction_on_120g_half() {
    let mut c = Cluster::ring(4, 1, 40_000, 16, 1000, 1).unwrap();
    for l in &mut c.links {
        l.speed_a_to_b_mbps = Some(120_000);
        l.speed_b_to_a_mbps = Some(40_000);
    }
    let r = Routes::new(&c).unwrap();
    assert_eq!(r.path(0, 2).unwrap(), [0, 1, 2]);
    assert_eq!(r.routes(0, 2).unwrap()[0].bottleneck_mbps, 120_000);
    assert_eq!(r.path(2, 0).unwrap(), [2, 3, 0]);
    assert_eq!(r.routes(2, 0).unwrap()[0].bottleneck_mbps, 120_000);
    r.verify_acyclic().unwrap();
}

#[test]
fn wcmp_and_max_bandwidth_policies_cover_mixed_speed_topologies() {
    // WCMP on 80G + 40G ring admits both halves.
    let mut wcmp = weighted_cluster(
        &[(0, 1, 80000), (1, 2, 80000), (2, 3, 40000), (3, 0, 40000)],
        4,
    );
    wcmp.routing = RoutingPolicy::Wcmp;
    let rw = Routes::new(&wcmp).unwrap();
    let pair_02 = rw.routes(0, 2).unwrap();
    assert_eq!(pair_02.len(), 2);
    assert_eq!(pair_02[0].nodes, [0, 1, 2]);
    assert_eq!(pair_02[0].bottleneck_mbps, 80_000);
    assert_eq!(pair_02[1].nodes, [0, 3, 2]);
    assert_eq!(pair_02[1].bottleneck_mbps, 40_000);
    rw.verify_acyclic().unwrap();

    // MaxBandwidth prefers 2-hop 80G over 1-hop 10G direct link.
    let mut mb2 = weighted_cluster(&[(0, 1, 10_000), (0, 2, 80_000), (2, 1, 80_000)], 3);
    mb2.routing = RoutingPolicy::MaxBandwidth;
    let rm2 = Routes::new(&mb2).unwrap();
    assert_eq!(rm2.path(0, 1).unwrap(), [0, 2, 1]);
    assert_eq!(rm2.routes(0, 1).unwrap()[0].bottleneck_mbps, 80_000);
    rm2.verify_acyclic().unwrap();

    // MaxBandwidth prefers 3-hop 80G over 2-hop 10G path and keeps secondary 1-hop paths on transit VC >= 1.
    let mut mb3 = weighted_cluster(
        &[
            (0, 1, 10_000),
            (1, 2, 10_000),
            (0, 3, 80_000),
            (3, 4, 80_000),
            (4, 2, 80_000),
        ],
        5,
    );
    mb3.routing = RoutingPolicy::MaxBandwidth;
    let rm3 = Routes::new(&mb3).unwrap();
    assert_eq!(rm3.path(0, 2).unwrap(), [0, 3, 4, 2]);
    assert_eq!(rm3.routes(0, 2).unwrap()[0].bottleneck_mbps, 80_000);
    rm3.verify_acyclic().unwrap();

    // Secondary 1-hop path must not receive vc = 0 (FLAG_DIRECT conflict).
    let mut mb_sec = weighted_cluster(&[(0, 1, 20_000), (0, 2, 80_000), (2, 1, 80_000)], 3);
    mb_sec.routing = RoutingPolicy::MaxBandwidth;
    let rs = Routes::new(&mb_sec).unwrap();
    let list = rs.routes(0, 1).unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].nodes, [0, 2, 1]);
    assert_eq!(list[1].nodes, [0, 1]);
    assert!(list[1].vc >= 1, "secondary path must use transit VC >= 1");
    rs.verify_acyclic().unwrap();
}

#[test]
fn torus_star_tree_and_skip_chain_verify_acyclic() {
    let torus = Cluster::grid(4, 4, true, 1, 40_000, 16, 1000, 1).unwrap();
    let rt = Routes::new(&torus).unwrap();
    assert!(rt.transit_vc_count() >= 1 && rt.transit_vc_count() <= MAX_TRANSIT_VCS);
    rt.verify_acyclic().unwrap();

    let star = Cluster::star(20, 1, 40_000, 16, 1000, 1).unwrap();
    let rs = Routes::new(&star).unwrap();
    assert_eq!(rs.max_hops(), 2);
    rs.verify_acyclic().unwrap();

    let tree = Cluster::tree(15, 2, 1, 40_000, 16, 1000, 1).unwrap();
    let rtr = Routes::new(&tree).unwrap();
    assert_eq!(rtr.max_hops(), 6);
    rtr.verify_acyclic().unwrap();

    let skip = Cluster::skip_chain(8, 3, 1, 40_000, 16, 1000, 1).unwrap();
    let rsk = Routes::new(&skip).unwrap();
    assert!(rsk.max_hops() <= 3);
    rsk.verify_acyclic().unwrap();
}
