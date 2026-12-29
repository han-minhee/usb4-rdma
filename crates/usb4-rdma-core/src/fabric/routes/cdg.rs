use crate::{NodeId, fast_hash::FastMap};
use std::collections::BTreeSet;

pub(super) type Cdg = FastMap<(NodeId, NodeId), Vec<(NodeId, NodeId)>>;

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

pub(super) fn try_add_to_cdg(cdg: &mut Cdg, nodes: &[NodeId]) -> bool {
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
