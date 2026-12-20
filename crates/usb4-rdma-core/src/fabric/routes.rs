use crate::{
    Error, NodeId, Result,
    config::Cluster,
    fast_hash::FastMap,
    protocol::{MAX_ROUTE_PATHS, MAX_TRANSIT_VCS},
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const MAX_LASH_LAYERS: usize = MAX_TRANSIT_VCS - 1;
const ESCAPE_LAYER: usize = MAX_TRANSIT_VCS - 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Route {
    pub nodes: Vec<NodeId>,
    pub vc: usize,
    pub bottleneck_mbps: u64,
}

/// USB4 specification maximum router chain depth across a fabric path.
pub const USB4_MAX_ROUTERS: usize = 6;

#[derive(Clone)]
pub struct Routes {
    routes: FastMap<(NodeId, NodeId), Vec<Route>>,
    transit_vcs: usize,
    max_hops: usize,
    pub digest: [u8; 32],
    pub epoch: u64,
}

#[derive(Clone)]
struct PathMetric {
    bottleneck: u64,
    sum_bw: u64,
    max_load: u64,
    sum_load: u64,
    nodes: Vec<NodeId>,
}

impl PathMetric {
    fn is_better_than(&self, other: &Self) -> bool {
        if self.bottleneck != other.bottleneck {
            return self.bottleneck > other.bottleneck;
        }
        if self.sum_bw != other.sum_bw {
            return self.sum_bw > other.sum_bw;
        }
        if self.max_load != other.max_load {
            return self.max_load < other.max_load;
        }
        if self.sum_load != other.sum_load {
            return self.sum_load < other.sum_load;
        }
        self.nodes < other.nodes
    }
}

fn undir(a: NodeId, b: NodeId) -> (NodeId, NodeId) {
    if a < b { (a, b) } else { (b, a) }
}

fn path_bottleneck(nodes: &[NodeId], edge_bw: &BTreeMap<(NodeId, NodeId), u64>) -> u64 {
    nodes
        .windows(2)
        .map(|w| edge_bw[&(w[0], w[1])])
        .min()
        .unwrap_or(0)
}

fn tree_path(a: NodeId, b: NodeId, root: NodeId, parent: &BTreeMap<NodeId, NodeId>) -> Vec<NodeId> {
    let ancestors = |mut n: NodeId| {
        let mut v = vec![n];
        while n != root {
            n = parent[&n];
            v.push(n);
        }
        v
    };
    let av = ancestors(a);
    let bv = ancestors(b);
    let (ai, bi) = av
        .iter()
        .enumerate()
        .find_map(|(i, n)| bv.iter().position(|x| x == n).map(|j| (i, j)))
        .expect("connected spanning tree");
    let mut p = av[..=ai].to_vec();
    p.extend(bv[..bi].iter().rev());
    p
}

fn find_best_shortest_path(
    src: NodeId,
    dst: NodeId,
    adj: &BTreeMap<NodeId, BTreeSet<NodeId>>,
    edge_bw: &BTreeMap<(NodeId, NodeId), u64>,
    edge_load: &BTreeMap<(NodeId, NodeId), u64>,
    forbidden: &BTreeSet<(NodeId, NodeId)>,
    min_bw: u64,
) -> Option<(Vec<NodeId>, u64)> {
    let mut dist: BTreeMap<NodeId, usize> = BTreeMap::from([(src, 0)]);
    let mut q = VecDeque::from([src]);
    while let Some(u) = q.pop_front() {
        let d = dist[&u];
        if u == dst {
            break;
        }
        for &v in &adj[&u] {
            if forbidden.contains(&undir(u, v)) || edge_bw[&(u, v)] < min_bw {
                continue;
            }
            if let std::collections::btree_map::Entry::Vacant(e) = dist.entry(v) {
                e.insert(d + 1);
                q.push_back(v);
            }
        }
    }
    let target_dist = *dist.get(&dst)?;
    let mut by_dist = vec![Vec::new(); target_dist + 1];
    for (&node, &d) in &dist {
        if d <= target_dist {
            by_dist[d].push(node);
        }
    }
    let mut best: BTreeMap<NodeId, PathMetric> = BTreeMap::new();
    best.insert(
        src,
        PathMetric {
            bottleneck: u64::MAX,
            sum_bw: 0,
            max_load: 0,
            sum_load: 0,
            nodes: vec![src],
        },
    );
    for (d, layer_nodes) in by_dist.iter().enumerate().take(target_dist) {
        for &u in layer_nodes {
            let Some(u_metric) = best.get(&u).cloned() else {
                continue;
            };
            for &v in &adj[&u] {
                if dist.get(&v).copied() != Some(d + 1) {
                    continue;
                }
                if forbidden.contains(&undir(u, v)) {
                    continue;
                }
                let bw = edge_bw[&(u, v)];
                if bw < min_bw {
                    continue;
                }
                let load = edge_load.get(&undir(u, v)).copied().unwrap_or(0);
                let mut nodes = u_metric.nodes.clone();
                nodes.push(v);
                let cand = PathMetric {
                    bottleneck: u_metric.bottleneck.min(bw),
                    sum_bw: u_metric.sum_bw.saturating_add(bw),
                    max_load: u_metric.max_load.max(load),
                    sum_load: u_metric.sum_load.saturating_add(load),
                    nodes,
                };
                match best.get_mut(&v) {
                    Some(cur) if !cand.is_better_than(cur) => {}
                    Some(cur) => *cur = cand,
                    None => {
                        best.insert(v, cand);
                    }
                }
            }
        }
    }
    best.remove(&dst).map(|m| (m.nodes, m.bottleneck))
}

type Cdg = FastMap<(NodeId, NodeId), Vec<(NodeId, NodeId)>>;
type CandidateMap = BTreeMap<(NodeId, NodeId), Vec<(Vec<NodeId>, u64)>>;

fn cdg_can_reach(cdg: &Cdg, start: (NodeId, NodeId), target: (NodeId, NodeId)) -> bool {
    if start == target {
        return true;
    }
    let mut visited: BTreeSet<(NodeId, NodeId)> = BTreeSet::from([start]);
    let mut stack = vec![start];
    while let Some(cur) = stack.pop() {
        if let Some(nexts) = cdg.get(&cur) {
            for &nxt in nexts {
                if nxt == target {
                    return true;
                }
                if visited.insert(nxt) {
                    stack.push(nxt);
                }
            }
        }
    }
    false
}

fn try_add_to_cdg(cdg: &mut Cdg, nodes: &[NodeId]) -> bool {
    let mut added: Vec<((NodeId, NodeId), (NodeId, NodeId))> = Vec::new();
    for w in nodes.windows(3) {
        let e1 = (w[0], w[1]);
        let e2 = (w[1], w[2]);
        if e1 == e2 || cdg_can_reach(cdg, e2, e1) {
            for (from, to) in added.into_iter().rev() {
                if let Some(list) = cdg.get_mut(&from)
                    && list.last().copied() == Some(to)
                {
                    list.pop();
                    if list.is_empty() {
                        cdg.remove(&from);
                    }
                }
            }
            return false;
        }
        let entry = cdg.entry(e1).or_default();
        if !entry.contains(&e2) {
            entry.push(e2);
            added.push((e1, e2));
        }
    }
    true
}

impl Routes {
    pub fn new(c: &Cluster) -> Result<Self> {
        c.validate()?;
        let adj = c.adjacency();
        let nodes: Vec<NodeId> = adj.keys().copied().collect();
        let mut edge_bw: BTreeMap<(NodeId, NodeId), u64> = BTreeMap::new();
        for link in &c.links {
            let bw = link.speed_mbps as u64;
            *edge_bw.entry((link.a, link.b)).or_insert(0) += bw;
            *edge_bw.entry((link.b, link.a)).or_insert(0) += bw;
        }

        let root = nodes[0];
        let mut parent = BTreeMap::from([(root, root)]);
        let mut q = VecDeque::from([root]);
        while let Some(n) = q.pop_front() {
            for &p in &adj[&n] {
                if let std::collections::btree_map::Entry::Vacant(e) = parent.entry(p) {
                    e.insert(n);
                    q.push_back(p);
                }
            }
        }

        let mut candidates: CandidateMap = BTreeMap::new();
        let mut edge_load: BTreeMap<(NodeId, NodeId), u64> = BTreeMap::new();

        for (idx_a, &a) in nodes.iter().enumerate() {
            candidates.insert((a, a), vec![(vec![a], u64::MAX)]);
            for &b in &nodes[idx_a + 1..] {
                if let Some(&bw) = edge_bw.get(&(a, b)) {
                    candidates.insert((a, b), vec![(vec![a, b], bw)]);
                    candidates.insert((b, a), vec![(vec![b, a], bw)]);
                    continue;
                }
                let empty_forbidden = BTreeSet::new();
                let (p0, opt_bw) =
                    find_best_shortest_path(a, b, &adj, &edge_bw, &edge_load, &empty_forbidden, 1)
                        .expect("connected graph has shortest path");
                for w in p0.windows(2) {
                    *edge_load.entry(undir(w[0], w[1])).or_insert(0) += 1;
                }
                let target_hops = p0.len() - 1;
                let mut forbidden = BTreeSet::new();
                for w in p0.windows(2) {
                    forbidden.insert(undir(w[0], w[1]));
                }
                let mut fwd = vec![(p0, opt_bw)];
                while fwd.len() < MAX_ROUTE_PATHS {
                    let Some((pk, bw)) = find_best_shortest_path(
                        a, b, &adj, &edge_bw, &edge_load, &forbidden, opt_bw,
                    ) else {
                        break;
                    };
                    if pk.len() - 1 != target_hops || bw != opt_bw {
                        break;
                    }
                    for w in pk.windows(2) {
                        forbidden.insert(undir(w[0], w[1]));
                    }
                    fwd.push((pk, bw));
                }
                let rev: Vec<(Vec<NodeId>, u64)> = fwd
                    .iter()
                    .map(|(p, bw)| (p.iter().copied().rev().collect(), *bw))
                    .collect();
                candidates.insert((a, b), fwd);
                candidates.insert((b, a), rev);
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

        // Pass 2: admit secondary ECMP paths across LASH layers without breaking acyclicity.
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
            for r in list {
                if r.nodes.len() > 2 {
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
            for r in &mut list {
                if r.nodes.len() > 2 {
                    r.vc = layer_map[&r.vc];
                }
            }
            if let Some(primary) = list.first() {
                max_hops = max_hops.max(primary.nodes.len().saturating_sub(1));
            }
            routes.insert(pair, list);
        }

        let built = Self {
            routes,
            transit_vcs: used_layers.len(),
            max_hops,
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

    /// Maximum hop count across all computed cluster paths.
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

#[cfg(test)]
mod tests {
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
                })
                .collect(),
            queue_depth: 4,
            timeout_ms: 1000,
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
        for n in [3u32, 4, 8] {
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
}
