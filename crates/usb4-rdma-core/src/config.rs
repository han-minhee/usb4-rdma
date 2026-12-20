use crate::{Error, NodeId, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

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
        if !(2..=64).contains(&nodes) {
            return Err(Error::Config("chain topology requires 2..=64 nodes".into()));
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
        if !(3..=64).contains(&nodes) {
            return Err(Error::Config("ring topology requires 3..=64 nodes".into()));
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
                });
            }
        }
        let cluster = Self {
            epoch,
            nodes: node_list,
            links,
            queue_depth,
            timeout_ms,
        };
        cluster.validate()?;
        Ok(cluster)
    }

    pub fn validate(&self) -> Result<()> {
        if self.nodes.len() < 2
            || self.nodes.len() > 64
            || self.links.len() > 1024
            || self.epoch == 0
            || self.epoch > i64::MAX as u64
            || !(2..=256).contains(&self.queue_depth)
            || self.timeout_ms < 4
            || self.timeout_ms > i64::MAX as u64
        {
            return Err(Error::Config(
                "nodes=2..64, links<=1024, 0<epoch<=i64::MAX, queue=2..256, 4<=timeout<=i64::MAX required"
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
    }
}
