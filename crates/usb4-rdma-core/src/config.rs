use crate::{Error, NodeId, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum RoutingPolicy {
    #[default]
    Ecmp,
    Wcmp,
    MaxBandwidth,
}

impl RoutingPolicy {
    pub fn is_default(&self) -> bool {
        matches!(self, Self::Ecmp)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: NodeId,
    pub name: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Link {
    pub id: String,
    pub a: NodeId,
    pub b: NodeId,
    pub endpoint_a: String,
    pub endpoint_b: String,
    pub controller_a: String,
    pub controller_b: String,
    #[serde(default = "default_speed")]
    pub speed_mbps: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed_a_to_b_mbps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed_b_to_a_mbps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streams: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub express: Option<bool>,
}

impl Link {
    #[inline]
    pub fn speed_a_to_b(&self) -> u32 {
        self.speed_a_to_b_mbps.unwrap_or(self.speed_mbps)
    }

    #[inline]
    pub fn speed_b_to_a(&self) -> u32 {
        self.speed_b_to_a_mbps.unwrap_or(self.speed_mbps)
    }

    #[inline]
    pub fn speed_from(&self, node: NodeId) -> Option<u32> {
        if node == self.a {
            Some(self.speed_a_to_b())
        } else if node == self.b {
            Some(self.speed_b_to_a())
        } else {
            None
        }
    }

    #[inline]
    pub fn speed_to(&self, node: NodeId) -> Option<u32> {
        if node == self.b {
            Some(self.speed_a_to_b())
        } else if node == self.a {
            Some(self.speed_b_to_a())
        } else {
            None
        }
    }

    #[inline]
    pub fn effective_streams(&self) -> usize {
        self.streams.map_or(1, usize::from)
    }

    #[inline]
    pub fn is_asymmetric(&self) -> bool {
        self.speed_a_to_b() != self.speed_b_to_a()
    }
}

fn default_speed() -> u32 {
    40000
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    pub epoch: u64,
    pub nodes: Vec<Node>,
    pub links: Vec<Link>,
    #[serde(default = "default_queue_depth")]
    pub queue_depth: usize,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default, skip_serializing_if = "RoutingPolicy::is_default")]
    pub routing: RoutingPolicy,
}

fn default_queue_depth() -> usize {
    64
}

fn default_timeout_ms() -> u64 {
    10000
}

impl Cluster {
    pub fn parse(s: &str) -> Result<Self> {
        let c: Self = toml::from_str(s).map_err(|e| Error::Config(e.to_string()))?;
        c.validate()?;
        Ok(c)
    }

    pub fn load(path: &std::path::Path) -> Result<Self> {
        Self::parse(&std::fs::read_to_string(path)?)
    }

    pub fn to_toml(&self) -> Result<String> {
        toml::to_string_pretty(self).map_err(|e| Error::Config(e.to_string()))
    }

    pub fn chain(
        nodes: usize,
        links_per_hop: usize,
        speed_mbps: u32,
        queue_depth: usize,
        timeout_ms: u64,
        epoch: u64,
    ) -> Result<Self> {
        if !(2..=256).contains(&nodes) {
            return Err(Error::Config(
                "chain topology requires 2..=256 nodes".into(),
            ));
        }
        let edges = (0..nodes - 1).map(|i| (i as u32, (i + 1) as u32)).collect();
        Self::build_topology(
            nodes,
            edges,
            links_per_hop,
            speed_mbps,
            queue_depth,
            timeout_ms,
            epoch,
        )
    }

    pub fn ring(
        nodes: usize,
        links_per_hop: usize,
        speed_mbps: u32,
        queue_depth: usize,
        timeout_ms: u64,
        epoch: u64,
    ) -> Result<Self> {
        if !(3..=256).contains(&nodes) {
            return Err(Error::Config("ring topology requires 3..=256 nodes".into()));
        }
        let edges = (0..nodes)
            .map(|i| (i as u32, ((i + 1) % nodes) as u32))
            .collect();
        Self::build_topology(
            nodes,
            edges,
            links_per_hop,
            speed_mbps,
            queue_depth,
            timeout_ms,
            epoch,
        )
    }

    pub fn star(
        nodes: usize,
        links_per_hop: usize,
        speed_mbps: u32,
        queue_depth: usize,
        timeout_ms: u64,
        epoch: u64,
    ) -> Result<Self> {
        if !(3..=256).contains(&nodes) {
            return Err(Error::Config("star topology requires 3..=256 nodes".into()));
        }
        let edges = (1..nodes).map(|i| (0u32, i as u32)).collect();
        Self::build_topology(
            nodes,
            edges,
            links_per_hop,
            speed_mbps,
            queue_depth,
            timeout_ms,
            epoch,
        )
    }

    pub fn tree(
        nodes: usize,
        branching: usize,
        links_per_hop: usize,
        speed_mbps: u32,
        queue_depth: usize,
        timeout_ms: u64,
        epoch: u64,
    ) -> Result<Self> {
        if !(2..=256).contains(&nodes) || branching < 2 {
            return Err(Error::Config(
                "tree topology requires 2..=256 nodes and branching >= 2".into(),
            ));
        }
        let edges = (1..nodes)
            .map(|i| (((i - 1) / branching) as u32, i as u32))
            .collect();
        Self::build_topology(
            nodes,
            edges,
            links_per_hop,
            speed_mbps,
            queue_depth,
            timeout_ms,
            epoch,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn grid(
        rows: usize,
        cols: usize,
        wrap_torus: bool,
        links_per_hop: usize,
        speed_mbps: u32,
        queue_depth: usize,
        timeout_ms: u64,
        epoch: u64,
    ) -> Result<Self> {
        let nodes = rows
            .checked_mul(cols)
            .ok_or_else(|| Error::Config("grid dimensions overflow".into()))?;
        if rows < 2 || cols < 2 || nodes > 256 {
            return Err(Error::Config(
                "grid/torus topology requires rows >= 2, cols >= 2, and rows * cols <= 256".into(),
            ));
        }
        let mut edge_set = BTreeSet::new();
        let add = |set: &mut BTreeSet<(NodeId, NodeId)>, a: usize, b: usize| {
            let (u, v) = (a as u32, b as u32);
            if u != v {
                set.insert(if u < v { (u, v) } else { (v, u) });
            }
        };
        for r in 0..rows {
            for c in 0..cols {
                let u = r * cols + c;
                if c + 1 < cols {
                    add(&mut edge_set, u, u + 1);
                } else if wrap_torus {
                    add(&mut edge_set, u, r * cols);
                }
                if r + 1 < rows {
                    add(&mut edge_set, u, u + cols);
                } else if wrap_torus {
                    add(&mut edge_set, u, c);
                }
            }
        }
        Self::build_topology(
            nodes,
            edge_set.into_iter().collect(),
            links_per_hop,
            speed_mbps,
            queue_depth,
            timeout_ms,
            epoch,
        )
    }

    pub fn skip_chain(
        nodes: usize,
        skip_stride: usize,
        links_per_hop: usize,
        speed_mbps: u32,
        queue_depth: usize,
        timeout_ms: u64,
        epoch: u64,
    ) -> Result<Self> {
        if !(4..=256).contains(&nodes) || skip_stride < 2 || skip_stride >= nodes {
            return Err(Error::Config(
                "skip-chain topology requires 4..=256 nodes and 2 <= skip_stride < nodes".into(),
            ));
        }
        let mut edge_set = BTreeSet::new();
        for i in 0..nodes - 1 {
            edge_set.insert((i as u32, (i + 1) as u32));
        }
        for i in 0..nodes - skip_stride {
            edge_set.insert((i as u32, (i + skip_stride) as u32));
        }
        Self::build_topology(
            nodes,
            edge_set.into_iter().collect(),
            links_per_hop,
            speed_mbps,
            queue_depth,
            timeout_ms,
            epoch,
        )
    }

    /// Expand links with `streams > 1` into deterministic parallel lane entries identically on all nodes.
    pub fn expand_lanes(&self) -> Result<Self> {
        if self.links.iter().all(|l| l.effective_streams() == 1) {
            return Ok(self.clone());
        }
        let mut expanded = Vec::new();
        for l in &self.links {
            let k = l.effective_streams();
            if !(1..=8).contains(&k) {
                return Err(Error::Config(format!(
                    "link {} streams={k} out of range (1..=8)",
                    l.id
                )));
            }
            if k == 1 {
                let mut single = l.clone();
                single.streams = None;
                expanded.push(single);
            } else {
                for lane in 0..k {
                    let mut sub = l.clone();
                    sub.id = format!("{}#{lane}", l.id);
                    sub.streams = None;
                    expanded.push(sub);
                }
            }
        }
        let out = Self {
            epoch: self.epoch,
            nodes: self.nodes.clone(),
            links: expanded,
            queue_depth: self.queue_depth,
            timeout_ms: self.timeout_ms,
            routing: self.routing,
        };
        out.validate()?;
        Ok(out)
    }

    pub fn mesh(
        nodes: usize,
        links_per_hop: usize,
        speed_mbps: u32,
        queue_depth: usize,
        timeout_ms: u64,
        epoch: u64,
    ) -> Result<Self> {
        if !(2..=64).contains(&nodes) {
            return Err(Error::Config("mesh topology requires 2..=64 nodes".into()));
        }
        let mut edges = Vec::with_capacity(nodes * (nodes - 1) / 2);
        for a in 0..nodes {
            for b in (a + 1)..nodes {
                edges.push((a as u32, b as u32));
            }
        }
        Self::build_topology(
            nodes,
            edges,
            links_per_hop,
            speed_mbps,
            queue_depth,
            timeout_ms,
            epoch,
        )
    }

    fn build_topology(
        nodes: usize,
        edges: Vec<(NodeId, NodeId)>,
        links_per_hop: usize,
        speed_mbps: u32,
        queue_depth: usize,
        timeout_ms: u64,
        epoch: u64,
    ) -> Result<Self> {
        if links_per_hop == 0 {
            return Err(Error::Config("links_per_hop must be at least 1".into()));
        }
        let node_list: Vec<Node> = (0..nodes)
            .map(|i| Node {
                id: i as u32,
                name: format!("node{i}"),
            })
            .collect();
        let mut port_slots = vec![0usize; nodes];
        let total_links = edges
            .len()
            .checked_mul(links_per_hop)
            .ok_or_else(|| Error::Config("too many links in topology".into()))?;
        let mut links = Vec::with_capacity(total_links);
        for (a, b) in edges {
            for lane in 0..links_per_hop {
                let slot_a = port_slots[a as usize];
                port_slots[a as usize] += 1;
                let slot_b = port_slots[b as usize];
                port_slots[b as usize] += 1;
                links.push(Link {
                    id: format!("hop{a}-{b}-l{lane}"),
                    a,
                    b,
                    endpoint_a: format!(
                        "/sys/kernel/config/thunderbolt/stream/{slot_a}-1.0/u4rd{lane}"
                    ),
                    endpoint_b: format!(
                        "/sys/kernel/config/thunderbolt/stream/{slot_b}-1.0/u4rd{lane}"
                    ),
                    controller_a: format!("ctrl{slot_a}"),
                    controller_b: format!("ctrl{slot_b}"),
                    speed_mbps,
                    speed_a_to_b_mbps: None,
                    speed_b_to_a_mbps: None,
                    streams: None,
                    express: None,
                });
            }
        }
        let cluster = Self {
            epoch,
            nodes: node_list,
            links,
            queue_depth,
            timeout_ms,
            routing: RoutingPolicy::Ecmp,
        };
        cluster.validate()?;
        Ok(cluster)
    }

    pub fn validate(&self) -> Result<()> {
        if self.nodes.len() < 2
            || self.nodes.len() > 256
            || self.links.len() > 4096
            || self.epoch == 0
            || self.epoch > i64::MAX as u64
            || !(2..=256).contains(&self.queue_depth)
            || self.timeout_ms < 4
            || self.timeout_ms > i64::MAX as u64
        {
            return Err(Error::Config(
                "nodes=2..256, links<=4096, 0<epoch<=i64::MAX, queue=2..256, 4<=timeout<=i64::MAX required"
                    .into(),
            ));
        }
        let ids: BTreeSet<_> = self.nodes.iter().map(|n| n.id).collect();
        if ids.len() != self.nodes.len() {
            return Err(Error::Config("duplicate node".into()));
        }
        let mut links = BTreeSet::new();
        for l in &self.links {
            if !ids.contains(&l.a)
                || !ids.contains(&l.b)
                || l.a == l.b
                || !links.insert(&l.id)
                || l.speed_mbps == 0
                || l.speed_a_to_b() == 0
                || l.speed_b_to_a() == 0
                || l.streams.is_some_and(|s| !(1..=8).contains(&s))
            {
                return Err(Error::Config("invalid/duplicate link".into()));
            }
            for e in [&l.endpoint_a, &l.endpoint_b] {
                if e.is_empty() {
                    return Err(Error::Config("empty endpoint".into()));
                }
            }
        }
        let adj = self.adjacency();
        let root = *ids.first().expect("nodes");
        let mut reached = BTreeSet::from([root]);
        let mut q = VecDeque::from([root]);
        while let Some(n) = q.pop_front() {
            for &p in &adj[&n] {
                if reached.insert(p) {
                    q.push_back(p);
                }
            }
        }
        if reached != ids {
            return Err(Error::Config("disconnected graph".into()));
        }
        Ok(())
    }

    pub fn adjacency(&self) -> BTreeMap<NodeId, BTreeSet<NodeId>> {
        let mut a: BTreeMap<_, _> = self.nodes.iter().map(|n| (n.id, BTreeSet::new())).collect();
        for l in &self.links {
            a.entry(l.a).or_default().insert(l.b);
            a.entry(l.b).or_default().insert(l.a);
        }
        a
    }

    pub fn digest(&self) -> [u8; 32] {
        let mut c = self.clone();
        c.nodes.sort_by_key(|n| n.id);
        c.links.sort_by(|a, b| a.id.cmp(&b.id));
        Sha256::digest(toml::to_string(&c).expect("serializable cluster")).into()
    }

    pub fn node(&self, id: NodeId) -> Result<&Node> {
        self.nodes
            .iter()
            .find(|n| n.id == id)
            .ok_or_else(|| Error::Config("unknown node".into()))
    }
}

#[cfg(test)]
mod tests {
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
}
