use crate::{
    Error, NodeId, Result,
    config::{Cluster, RoutingPolicy},
    fast_hash::FastMap,
    protocol::MAX_TRANSIT_VCS,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

mod cdg;
mod pathfind;
#[cfg(test)]
mod tests;

use cdg::{Cdg, try_add_to_cdg};
use pathfind::{build_max_bw_spanning_tree, compute_pair_candidates, path_bottleneck, tree_path};

type CandidateMap = BTreeMap<(NodeId, NodeId), Vec<(Vec<NodeId>, u64)>>;

const MAX_LASH_LAYERS: usize = MAX_TRANSIT_VCS - 1;
const ESCAPE_LAYER: usize = MAX_TRANSIT_VCS - 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Route {
    pub nodes: Vec<NodeId>,
    pub vc: usize,
    pub bottleneck_mbps: u64,
}

/// USB4 specification maximum router chain depth across a single physical USB4 domain.
pub const USB4_MAX_ROUTERS: usize = 6;

#[derive(Clone)]
pub struct Routes {
    routes: FastMap<(NodeId, NodeId), Vec<Route>>,
    transit_vcs: usize,
    max_hops: usize,
    routing: RoutingPolicy,
    pub digest: [u8; 32],
    pub epoch: u64,
}

impl Routes {
    pub fn new(c: &Cluster) -> Result<Self> {
        c.validate()?;
        let adj = c.adjacency();
        let nodes: Vec<NodeId> = adj.keys().copied().collect();
        let mut edge_bw: BTreeMap<(NodeId, NodeId), u64> = BTreeMap::new();
        for link in &c.links {
            *edge_bw.entry((link.a, link.b)).or_insert(0) += link.speed_a_to_b() as u64;
            *edge_bw.entry((link.b, link.a)).or_insert(0) += link.speed_b_to_a() as u64;
        }
        let is_asymmetric = edge_bw
            .iter()
            .any(|(&(u, v), &bw)| edge_bw.get(&(v, u)).copied() != Some(bw));

        let (root, parent) = build_max_bw_spanning_tree(&nodes, &adj, &edge_bw);

        let mut candidates: CandidateMap = BTreeMap::new();
        let mut edge_load: BTreeMap<(NodeId, NodeId), u64> = BTreeMap::new();

        if is_asymmetric {
            for &a in &nodes {
                candidates.insert((a, a), vec![(vec![a], u64::MAX)]);
                for &b in &nodes {
                    if a == b {
                        continue;
                    }
                    let list = compute_pair_candidates(
                        c.routing,
                        a,
                        b,
                        &adj,
                        &edge_bw,
                        &mut edge_load,
                        true,
                    );
                    candidates.insert((a, b), list);
                }
            }
        } else {
            for (idx_a, &a) in nodes.iter().enumerate() {
                candidates.insert((a, a), vec![(vec![a], u64::MAX)]);
                for &b in &nodes[idx_a + 1..] {
                    let fwd = compute_pair_candidates(
                        c.routing,
                        a,
                        b,
                        &adj,
                        &edge_bw,
                        &mut edge_load,
                        false,
                    );
                    let rev: Vec<(Vec<NodeId>, u64)> = fwd
                        .iter()
                        .map(|(p, bw)| (p.iter().copied().rev().collect(), *bw))
                        .collect();
                    candidates.insert((a, b), fwd);
                    candidates.insert((b, a), rev);
                }
            }
        }

        // Assign transit VCs with LASH (up to MAX_LASH_LAYERS), keeping ESCAPE_LAYER
        // reserved for Up*/Down* tree paths if all shortest-path layers would cycle.
        let mut cdgs: [Cdg; MAX_TRANSIT_VCS] = std::array::from_fn(|_| Cdg::default());
        let mut raw_routes: BTreeMap<(NodeId, NodeId), Vec<Route>> = BTreeMap::new();
        let mut used_escape: BTreeSet<(NodeId, NodeId)> = BTreeSet::new();

        for (&(src, dst), cands) in &candidates {
            if src == dst {
                raw_routes.insert(
                    (src, dst),
                    vec![Route {
                        nodes: vec![src],
                        vc: 0,
                        bottleneck_mbps: u64::MAX,
                    }],
                );
                continue;
            }
            let (ref p0, bw0) = cands[0];
            if p0.len() == 2 {
                raw_routes.insert(
                    (src, dst),
                    vec![Route {
                        nodes: p0.clone(),
                        vc: 0,
                        bottleneck_mbps: bw0,
                    }],
                );
                continue;
            }
            let mut assigned = None;
            for (layer, cdg) in cdgs.iter_mut().enumerate().take(MAX_LASH_LAYERS) {
                if try_add_to_cdg(cdg, p0) {
                    assigned = Some(Route {
                        nodes: p0.clone(),
                        vc: layer,
                        bottleneck_mbps: bw0,
                    });
                    break;
                }
            }
            let route = match assigned {
                Some(r) => r,
                None => {
                    let tp = tree_path(src, dst, root, &parent);
                    let tbw = path_bottleneck(&tp, &edge_bw);
                    let ok = try_add_to_cdg(&mut cdgs[ESCAPE_LAYER], &tp);
                    debug_assert!(ok, "Up*/Down* spanning tree escape path must be acyclic");
                    used_escape.insert((src, dst));
                    Route {
                        nodes: tp,
                        vc: ESCAPE_LAYER,
                        bottleneck_mbps: tbw,
                    }
                }
            };
            raw_routes.insert((src, dst), vec![route]);
        }

        // Pass 2: admit secondary ECMP/WCMP/MaxBandwidth paths across LASH layers without breaking acyclicity.
        // Secondary paths (`path_id > 0`) MUST use a transit VC (`vc >= 1` after compaction) even if 1-hop,
        // because `FLAG_DIRECT` forbids nonzero `FLAG_PATH_MASK` on the wire.
        for (&(src, dst), cands) in &candidates {
            if src == dst || cands.len() <= 1 || used_escape.contains(&(src, dst)) {
                continue;
            }
            let list = raw_routes.get_mut(&(src, dst)).unwrap();
            for (pk, bwk) in &cands[1..] {
                for (layer, cdg) in cdgs.iter_mut().enumerate().take(MAX_LASH_LAYERS) {
                    if try_add_to_cdg(cdg, pk) {
                        list.push(Route {
                            nodes: pk.clone(),
                            vc: layer,
                            bottleneck_mbps: *bwk,
                        });
                        break;
                    }
                }
            }
        }

        // Compact transit layer indices into dense 1..=transit_vcs.
        let mut used_layers = BTreeSet::new();
        for list in raw_routes.values() {
            for (path_id, r) in list.iter().enumerate() {
                if !(path_id == 0 && r.nodes.len() <= 2) {
                    used_layers.insert(r.vc);
                }
            }
        }
        let layer_map: BTreeMap<usize, usize> = used_layers
            .iter()
            .enumerate()
            .map(|(idx, &layer)| (layer, 1 + idx))
            .collect();

        let mut routes = FastMap::with_capacity_and_hasher(raw_routes.len(), Default::default());
        let mut max_hops = 0usize;
        for (pair, mut list) in raw_routes {
            for (path_id, r) in list.iter_mut().enumerate() {
                if !(path_id == 0 && r.nodes.len() <= 2) {
                    r.vc = layer_map[&r.vc];
                }
                max_hops = max_hops.max(r.nodes.len().saturating_sub(1));
            }
            routes.insert(pair, list);
        }

        let built = Self {
            routes,
            transit_vcs: used_layers.len(),
            max_hops,
            routing: c.routing,
            digest: c.digest(),
            epoch: c.epoch,
        };
        built.verify_acyclic()?;
        Ok(built)
    }

    pub fn routes(&self, source: NodeId, destination: NodeId) -> Result<&[Route]> {
        self.routes
            .get(&(source, destination))
            .map(Vec::as_slice)
            .ok_or_else(|| Error::Config("unknown route".into()))
    }

    pub fn path(&self, source: NodeId, destination: NodeId) -> Result<&[NodeId]> {
        Ok(self.routes(source, destination)?[0].nodes.as_slice())
    }

    pub(crate) fn iter_routes(&self) -> impl Iterator<Item = (&(NodeId, NodeId), &[Route])> {
        self.routes.iter().map(|(k, v)| (k, v.as_slice()))
    }

    pub fn transit_vc_count(&self) -> usize {
        self.transit_vcs
    }

    pub fn vc_count(&self) -> usize {
        1 + self.transit_vcs
    }

    pub fn routing_policy(&self) -> RoutingPolicy {
        self.routing
    }

    /// Maximum hop count across all admitted cluster paths.
    pub fn max_hops(&self) -> usize {
        self.max_hops
    }

    pub fn next(
        &self,
        source: NodeId,
        destination: NodeId,
        current: NodeId,
    ) -> Result<Option<NodeId>> {
        Ok(self
            .next_on_path(source, destination, 0, current)?
            .map(|(n, _)| n))
    }

    pub fn next_on_path(
        &self,
        source: NodeId,
        destination: NodeId,
        path_id: usize,
        current: NodeId,
    ) -> Result<Option<(NodeId, usize)>> {
        let list = self.routes(source, destination)?;
        let route = list
            .get(path_id)
            .ok_or(Error::Protocol("unknown route path"))?;
        let i = route
            .nodes
            .iter()
            .position(|&n| n == current)
            .ok_or(Error::Protocol("node outside frozen route"))?;
        Ok(route.nodes.get(i + 1).copied().map(|n| (n, route.vc)))
    }

    pub fn verify_previous(
        &self,
        source: NodeId,
        destination: NodeId,
        current: NodeId,
        previous: NodeId,
    ) -> Result<()> {
        self.verify_previous_on_path(source, destination, 0, current, previous)
            .map(|_| ())
    }

    pub fn verify_previous_on_path(
        &self,
        source: NodeId,
        destination: NodeId,
        path_id: usize,
        current: NodeId,
        previous: NodeId,
    ) -> Result<usize> {
        let list = self.routes(source, destination)?;
        let route = list.get(path_id).ok_or(Error::Protocol("wrong route"))?;
        let i = route
            .nodes
            .iter()
            .position(|&n| n == current)
            .ok_or(Error::Protocol("wrong route"))?;
        if i == 0 || route.nodes[i - 1] != previous {
            return Err(Error::Protocol("unexpected previous hop"));
        }
        Ok(route.vc)
    }

    pub fn verify_acyclic(&self) -> Result<()> {
        for vc in 1..=self.transit_vcs {
            let mut edges: BTreeMap<(NodeId, NodeId), BTreeSet<(NodeId, NodeId)>> = BTreeMap::new();
            let mut indegree: BTreeMap<(NodeId, NodeId), usize> = BTreeMap::new();
            for list in self.routes.values() {
                for r in list {
                    if r.vc != vc {
                        continue;
                    }
                    for w in r.nodes.windows(3) {
                        let e1 = (w[0], w[1]);
                        let e2 = (w[1], w[2]);
                        indegree.entry(e1).or_insert(0);
                        indegree.entry(e2).or_insert(0);
                        if edges.entry(e1).or_default().insert(e2) {
                            *indegree.entry(e2).or_insert(0) += 1;
                        }
                    }
                }
            }
            let mut q: VecDeque<(NodeId, NodeId)> = indegree
                .iter()
                .filter_map(|(&e, &deg)| (deg == 0).then_some(e))
                .collect();
            let mut visited = 0usize;
            while let Some(e) = q.pop_front() {
                visited += 1;
                if let Some(nexts) = edges.get(&e) {
                    for &nxt in nexts {
                        let deg = indegree.get_mut(&nxt).unwrap();
                        *deg -= 1;
                        if *deg == 0 {
                            q.push_back(nxt);
                        }
                    }
                }
            }
            if visited != indegree.len() {
                return Err(Error::Protocol("cyclic virtual channel dependency"));
            }
        }
        Ok(())
    }
}
