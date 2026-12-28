use crate::{
    Error, NodeId, Result,
    config::{Cluster, RoutingPolicy},
    fast_hash::FastMap,
    protocol::{MAX_HOPS, MAX_ROUTE_PATHS, MAX_TRANSIT_VCS},
};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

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

#[derive(Clone, PartialEq, Eq)]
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

#[derive(Clone, PartialEq, Eq)]
struct WidestKey {
    bottleneck: u64,
    neg_hops: Reverse<usize>,
    sum_bw: u64,
    neg_max_load: Reverse<u64>,
    neg_sum_load: Reverse<u64>,
    neg_nodes: Reverse<Vec<NodeId>>,
}

impl Ord for WidestKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.bottleneck
            .cmp(&other.bottleneck)
            .then_with(|| self.neg_hops.cmp(&other.neg_hops))
            .then_with(|| self.sum_bw.cmp(&other.sum_bw))
            .then_with(|| self.neg_max_load.cmp(&other.neg_max_load))
            .then_with(|| self.neg_sum_load.cmp(&other.neg_sum_load))
            .then_with(|| self.neg_nodes.cmp(&other.neg_nodes))
    }
}

impl PartialOrd for WidestKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

fn edge_key(a: NodeId, b: NodeId, directed: bool) -> (NodeId, NodeId) {
    if directed || a < b { (a, b) } else { (b, a) }
}

fn path_bottleneck(nodes: &[NodeId], edge_bw: &BTreeMap<(NodeId, NodeId), u64>) -> u64 {
    nodes
        .windows(2)
        .map(|w| edge_bw[&(w[0], w[1])])
        .min()
        .unwrap_or(0)
}

fn build_max_bw_spanning_tree(
    nodes: &[NodeId],
    adj: &BTreeMap<NodeId, BTreeSet<NodeId>>,
    edge_bw: &BTreeMap<(NodeId, NodeId), u64>,
) -> (NodeId, BTreeMap<NodeId, NodeId>) {
    // Root at the highest-capacity hub (degree and lower ID as deterministic tie-breakers).
    let root = nodes
        .iter()
        .copied()
        .max_by_key(|&u| {
            let inc_bw: u64 = adj[&u]
                .iter()
                .map(|&v| {
                    edge_bw
                        .get(&(u, v))
                        .copied()
                        .unwrap_or(0)
                        .min(edge_bw.get(&(v, u)).copied().unwrap_or(0))
                })
                .sum();
            (inc_bw, adj[&u].len(), Reverse(u))
        })
        .expect("non-empty cluster");

    let mut parent = BTreeMap::from([(root, root)]);
    let mut visited = BTreeSet::from([root]);
    let mut heap: BinaryHeap<(u64, Reverse<NodeId>, Reverse<NodeId>)> = BinaryHeap::new();
    for &v in &adj[&root] {
        let bw = edge_bw[&(root, v)].min(edge_bw[&(v, root)]);
        heap.push((bw, Reverse(root), Reverse(v)));
    }
    while let Some((_, Reverse(u), Reverse(v))) = heap.pop() {
        if !visited.insert(v) {
            continue;
        }
        parent.insert(v, u);
        for &w in &adj[&v] {
            if !visited.contains(&w) {
                let bw = edge_bw[&(v, w)].min(edge_bw[&(w, v)]);
                heap.push((bw, Reverse(v), Reverse(w)));
            }
        }
    }
    (root, parent)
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

fn has_usable_edge(
    src: NodeId,
    dst: NodeId,
    adj: &BTreeMap<NodeId, BTreeSet<NodeId>>,
    edge_bw: &BTreeMap<(NodeId, NodeId), u64>,
    forbidden: &BTreeSet<(NodeId, NodeId)>,
    min_bw: u64,
    directed: bool,
) -> bool {
    let out_ok = adj[&src]
        .iter()
        .any(|&v| !forbidden.contains(&edge_key(src, v, directed)) && edge_bw[&(src, v)] >= min_bw);
    if !out_ok {
        return false;
    }
    adj[&dst]
        .iter()
        .any(|&u| !forbidden.contains(&edge_key(u, dst, directed)) && edge_bw[&(u, dst)] >= min_bw)
}

#[allow(clippy::too_many_arguments)]
fn find_best_shortest_path(
    src: NodeId,
    dst: NodeId,
    adj: &BTreeMap<NodeId, BTreeSet<NodeId>>,
    edge_bw: &BTreeMap<(NodeId, NodeId), u64>,
    edge_load: &BTreeMap<(NodeId, NodeId), u64>,
    forbidden: &BTreeSet<(NodeId, NodeId)>,
    min_bw: u64,
    directed: bool,
) -> Option<(Vec<NodeId>, u64)> {
    if !has_usable_edge(src, dst, adj, edge_bw, forbidden, min_bw, directed) {
        return None;
    }
    let mut dist: BTreeMap<NodeId, usize> = BTreeMap::from([(src, 0)]);
    let mut q = VecDeque::from([src]);
    while let Some(u) = q.pop_front() {
        let d = dist[&u];
        if u == dst {
            break;
        }
        for &v in &adj[&u] {
            if forbidden.contains(&edge_key(u, v, directed)) || edge_bw[&(u, v)] < min_bw {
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
                let ek = edge_key(u, v, directed);
                if forbidden.contains(&ek) {
                    continue;
                }
                let bw = edge_bw[&(u, v)];
                if bw < min_bw {
                    continue;
                }
                let load = edge_load.get(&ek).copied().unwrap_or(0);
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

#[allow(clippy::too_many_arguments)]
fn find_widest_path(
    src: NodeId,
    dst: NodeId,
    adj: &BTreeMap<NodeId, BTreeSet<NodeId>>,
    edge_bw: &BTreeMap<(NodeId, NodeId), u64>,
    edge_load: &BTreeMap<(NodeId, NodeId), u64>,
    forbidden: &BTreeSet<(NodeId, NodeId)>,
    min_bw: u64,
    max_hops: usize,
    directed: bool,
) -> Option<(Vec<NodeId>, u64)> {
    if !has_usable_edge(src, dst, adj, edge_bw, forbidden, min_bw, directed) {
        return None;
    }
    let start = WidestKey {
        bottleneck: u64::MAX,
        neg_hops: Reverse(0),
        sum_bw: 0,
        neg_max_load: Reverse(0),
        neg_sum_load: Reverse(0),
        neg_nodes: Reverse(vec![src]),
    };
    let mut best: BTreeMap<NodeId, WidestKey> = BTreeMap::from([(src, start.clone())]);
    let mut heap = BinaryHeap::from([(start, src)]);
    while let Some((cur, u)) = heap.pop() {
        if let Some(known) = best.get(&u)
            && cur < *known
        {
            continue;
        }
        if u == dst {
            return Some((cur.neg_nodes.0, cur.bottleneck));
        }
        let hops = cur.neg_hops.0;
        if hops >= max_hops {
            continue;
        }
        for &v in &adj[&u] {
            if cur.neg_nodes.0.contains(&v) {
                continue;
            }
            let ek = edge_key(u, v, directed);
            if forbidden.contains(&ek) {
                continue;
            }
            let bw = edge_bw[&(u, v)];
            if bw < min_bw {
                continue;
            }
            let load = edge_load.get(&ek).copied().unwrap_or(0);
            let mut next_nodes = cur.neg_nodes.0.clone();
            next_nodes.push(v);
            let cand = WidestKey {
                bottleneck: cur.bottleneck.min(bw),
                neg_hops: Reverse(hops + 1),
                sum_bw: cur.sum_bw.saturating_add(bw),
                neg_max_load: Reverse(cur.neg_max_load.0.max(load)),
                neg_sum_load: Reverse(cur.neg_sum_load.0.saturating_add(load)),
                neg_nodes: Reverse(next_nodes),
            };
            match best.get_mut(&v) {
                Some(prev) if cand <= *prev => {}
                Some(prev) => {
                    *prev = cand.clone();
                    heap.push((cand, v));
                }
                None => {
                    best.insert(v, cand.clone());
                    heap.push((cand, v));
                }
            }
        }
    }
    None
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
        if e1 == e2 {
            rollback_cdg(cdg, added);
            return false;
        }
        if cdg.get(&e1).is_some_and(|list| list.contains(&e2)) {
            continue;
        }
        if cdg_can_reach(cdg, e2, e1) {
            rollback_cdg(cdg, added);
            return false;
        }
        cdg.entry(e1).or_default().push(e2);
        added.push((e1, e2));
    }
    true
}

fn rollback_cdg(cdg: &mut Cdg, added: Vec<((NodeId, NodeId), (NodeId, NodeId))>) {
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
}

#[allow(clippy::too_many_arguments)]
fn compute_pair_candidates(
    policy: RoutingPolicy,
    a: NodeId,
    b: NodeId,
    adj: &BTreeMap<NodeId, BTreeSet<NodeId>>,
    edge_bw: &BTreeMap<(NodeId, NodeId), u64>,
    edge_load: &mut BTreeMap<(NodeId, NodeId), u64>,
    directed: bool,
) -> Vec<(Vec<NodeId>, u64)> {
    let empty_forbidden = BTreeSet::new();
    let (p0, opt_bw) = match policy {
        RoutingPolicy::MaxBandwidth => find_widest_path(
            a,
            b,
            adj,
            edge_bw,
            edge_load,
            &empty_forbidden,
            1,
            MAX_HOPS as usize,
            directed,
        )
        .expect("connected graph has path"),
        RoutingPolicy::Ecmp | RoutingPolicy::Wcmp => {
            if let Some(&bw) = edge_bw.get(&(a, b)) {
                (vec![a, b], bw)
            } else {
                find_best_shortest_path(
                    a,
                    b,
                    adj,
                    edge_bw,
                    edge_load,
                    &empty_forbidden,
                    1,
                    directed,
                )
                .expect("connected graph has shortest path")
            }
        }
    };
    let p0_hops = p0.len() - 1;
    let mut out = vec![(p0, opt_bw)];
    if policy == RoutingPolicy::Ecmp && out[0].0.len() == 2 {
        return out;
    }
    if out[0].0.len() > 2 {
        for w in out[0].0.windows(2) {
            *edge_load.entry(edge_key(w[0], w[1], directed)).or_insert(0) += 1;
        }
    }
    let mut forbidden = BTreeSet::new();
    for w in out[0].0.windows(2) {
        forbidden.insert(edge_key(w[0], w[1], directed));
    }
    let min_bw = match policy {
        RoutingPolicy::Ecmp => opt_bw,
        RoutingPolicy::Wcmp | RoutingPolicy::MaxBandwidth => (opt_bw / 4).max(1),
    };
    let max_extra_hops = match policy {
        RoutingPolicy::Ecmp => 0,
        RoutingPolicy::Wcmp => 1,
        RoutingPolicy::MaxBandwidth => 2,
    };
    while out.len() < MAX_ROUTE_PATHS {
        let next = match policy {
            RoutingPolicy::Ecmp => {
                find_best_shortest_path(a, b, adj, edge_bw, edge_load, &forbidden, min_bw, directed)
                    .filter(|(pk, bw)| pk.len() - 1 == p0_hops && *bw == opt_bw)
            }
            RoutingPolicy::Wcmp | RoutingPolicy::MaxBandwidth => find_widest_path(
                a,
                b,
                adj,
                edge_bw,
                edge_load,
                &forbidden,
                min_bw,
                p0_hops + max_extra_hops,
                directed,
            ),
        };
        let Some((pk, bw)) = next else {
            break;
        };
        for w in pk.windows(2) {
            forbidden.insert(edge_key(w[0], w[1], directed));
            *edge_load.entry(edge_key(w[0], w[1], directed)).or_insert(0) += 1;
        }
        out.push((pk, bw));
    }
    out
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
}
