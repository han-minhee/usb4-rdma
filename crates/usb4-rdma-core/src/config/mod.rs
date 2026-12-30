use crate::{Error, NodeId, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[cfg(test)]
mod tests;
mod topology;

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
