use crate::{
    NodeId,
    config::RoutingPolicy,
    protocol::{MAX_HOPS, MAX_ROUTE_PATHS},
};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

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

pub(super) fn path_bottleneck(nodes: &[NodeId], edge_bw: &BTreeMap<(NodeId, NodeId), u64>) -> u64 {
    nodes
        .windows(2)
        .map(|w| edge_bw[&(w[0], w[1])])
        .min()
        .unwrap_or(0)
}

pub(super) fn build_max_bw_spanning_tree(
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

pub(super) fn tree_path(
    a: NodeId,
    b: NodeId,
    root: NodeId,
    parent: &BTreeMap<NodeId, NodeId>,
) -> Vec<NodeId> {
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

pub(super) fn compute_pair_candidates(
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
