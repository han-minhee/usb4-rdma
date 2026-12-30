use super::{Cluster, Link, Node, RoutingPolicy};
use crate::{Error, NodeId, Result};
use std::collections::BTreeSet;

impl Cluster {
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
}
