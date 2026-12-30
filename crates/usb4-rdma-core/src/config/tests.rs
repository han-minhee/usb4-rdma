use super::*;

#[test]
fn rejects_disconnected_graph() {
    let t = r#"
epoch = 1
[[nodes]]
id = 0
name = "n0"
[[nodes]]
id = 1
name = "n1"
[[nodes]]
id = 2
name = "n2"
[[links]]
id = "l0"
a = 0
b = 1
endpoint_a = "e0"
endpoint_b = "e1"
controller_a = "c0"
controller_b = "c1"
"#;
    assert!(Cluster::parse(t).is_err());
}

#[test]
fn topology_builders_validate_and_roundtrip_toml() {
    let chain = Cluster::chain(4, 2, 40000, 16, 5000, 3).unwrap();
    assert_eq!(chain.nodes.len(), 4);
    assert_eq!(chain.links.len(), 6);
    let parsed = Cluster::parse(&chain.to_toml().unwrap()).unwrap();
    assert_eq!(parsed.digest(), chain.digest());

    let ring = Cluster::ring(5, 1, 40000, 32, 5000, 4).unwrap();
    assert_eq!(ring.nodes.len(), 5);
    assert_eq!(ring.links.len(), 5);

    let mesh = Cluster::mesh(4, 1, 40000, 32, 5000, 5).unwrap();
    assert_eq!(mesh.links.len(), 6);

    assert!(Cluster::ring(2, 1, 40000, 16, 5000, 1).is_err());
    assert!(Cluster::chain(3, 0, 40000, 16, 5000, 1).is_err());

    let big_chain = Cluster::chain(256, 1, 40000, 16, 5000, 1).unwrap();
    assert_eq!(big_chain.nodes.len(), 256);
    assert_eq!(big_chain.links.len(), 255);
    assert!(Cluster::chain(257, 1, 40000, 16, 5000, 1).is_err());

    let star = Cluster::star(20, 1, 40000, 16, 5000, 1).unwrap();
    assert_eq!(star.links.len(), 19);
    let tree = Cluster::tree(15, 2, 1, 40000, 16, 5000, 1).unwrap();
    assert_eq!(tree.links.len(), 14);
    let grid = Cluster::grid(3, 4, false, 1, 40000, 16, 5000, 1).unwrap();
    assert_eq!(grid.nodes.len(), 12);
    assert_eq!(grid.links.len(), 17);
    let torus = Cluster::grid(4, 4, true, 1, 40000, 16, 5000, 1).unwrap();
    assert_eq!(torus.nodes.len(), 16);
    assert_eq!(torus.links.len(), 32);
    let skip = Cluster::skip_chain(8, 3, 1, 40000, 16, 5000, 1).unwrap();
    assert_eq!(skip.links.len(), 7 + 5);

    let mut lane_cfg = Cluster::chain(2, 1, 40000, 16, 5000, 1).unwrap();
    let base_digest = lane_cfg.digest();
    // Omitting optional fields must preserve the exact digest of legacy TOMLs.
    let legacy_toml = r#"
epoch = 1
queue_depth = 16
timeout_ms = 5000
[[nodes]]
id = 0
name = "node0"
[[nodes]]
id = 1
name = "node1"
[[links]]
id = "hop0-1-l0"
a = 0
b = 1
endpoint_a = "/sys/kernel/config/thunderbolt/stream/0-1.0/u4rd0"
endpoint_b = "/sys/kernel/config/thunderbolt/stream/0-1.0/u4rd0"
controller_a = "ctrl0"
controller_b = "ctrl0"
speed_mbps = 40000
"#;
    assert_eq!(Cluster::parse(legacy_toml).unwrap().digest(), base_digest);

    lane_cfg.links[0].streams = Some(3);
    let expanded = lane_cfg.expand_lanes().unwrap();
    assert_eq!(expanded.links.len(), 3);
    assert_eq!(expanded.links[0].id, "hop0-1-l0#0");
    assert_eq!(expanded.links[2].id, "hop0-1-l0#2");
    assert!(expanded.links.iter().all(|l| l.streams.is_none()));

    lane_cfg.links[0].speed_a_to_b_mbps = Some(120_000);
    lane_cfg.links[0].speed_b_to_a_mbps = Some(40_000);
    assert!(lane_cfg.links[0].is_asymmetric());
    assert_eq!(lane_cfg.links[0].speed_from(0), Some(120_000));
    assert_eq!(lane_cfg.links[0].speed_to(0), Some(40_000));
    lane_cfg.links[0].speed_a_to_b_mbps = Some(0);
    assert!(lane_cfg.validate().is_err());
}
