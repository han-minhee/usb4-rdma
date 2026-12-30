use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct LinkAd {
    pub(super) peer: NodeId,
    ordinal_to_peer: u16,
    tx_speed_mbps: u32,
    rx_speed_mbps: u32,
    transport_code: u8,
    controller: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct NodeAd {
    pub(super) node: NodeId,
    name: String,
    links: Vec<LinkAd>,
}

pub(super) fn build_local_ad(
    cfg: &DiscoveryConfig,
    local_links: &[LocalLinkInfo],
) -> Result<NodeAd> {
    if cfg.node_name.len() > u16::MAX as usize {
        return Err(Error::Config("discovery node name too long".into()));
    }
    let mut by_peer: BTreeMap<NodeId, Vec<&LocalLinkInfo>> = BTreeMap::new();
    for link in local_links {
        if link.peer == cfg.node {
            return Err(Error::Config("discovery link references local node".into()));
        }
        if link.controller.len() > u8::MAX as usize {
            return Err(Error::Config(
                "discovery controller label exceeds 255 bytes".into(),
            ));
        }
        by_peer.entry(link.peer).or_default().push(link);
    }
    let mut links = Vec::with_capacity(local_links.len());
    for (peer, mut group) in by_peer {
        // Canonical ordering per peer guarantees mixed-speed parallel rails (e.g. 80G + 20G)
        // and mixed transports pair identically even if nodes enumerate links in different orders.
        group.sort_by_key(|l| {
            let max_s = l.tx_speed_mbps.max(l.rx_speed_mbps);
            let min_s = l.tx_speed_mbps.min(l.rx_speed_mbps);
            (
                transport_kind_to_u8(l.transport_kind),
                Reverse(max_s),
                Reverse(min_s),
            )
        });
        for (ord, l) in group.into_iter().enumerate() {
            let ordinal_to_peer = u16::try_from(ord)
                .map_err(|_| Error::Config("too many parallel links to single peer".into()))?;
            links.push(LinkAd {
                peer,
                ordinal_to_peer,
                tx_speed_mbps: l.tx_speed_mbps,
                rx_speed_mbps: l.rx_speed_mbps,
                transport_code: transport_kind_to_u8(l.transport_kind),
                controller: l.controller.clone(),
            });
        }
    }
    Ok(NodeAd {
        node: cfg.node,
        name: cfg.node_name.clone(),
        links,
    })
}

pub(super) fn encode_lsa(ad: &NodeAd) -> Result<Vec<u8>> {
    let name = ad.name.as_bytes();
    let link_count =
        u16::try_from(ad.links.len()).map_err(|_| Error::Config("too many links in LSA".into()))?;
    let mut out = Vec::with_capacity(13 + name.len() + ad.links.len() * 16);
    out.extend_from_slice(MAGIC_LSA);
    out.push(LSA_VERSION);
    out.extend_from_slice(&ad.node.to_le_bytes());
    out.extend_from_slice(&(name.len() as u16).to_le_bytes());
    out.extend_from_slice(name);
    out.extend_from_slice(&link_count.to_le_bytes());
    for l in &ad.links {
        let ctrl = l.controller.as_bytes();
        let ctrl_len = u8::try_from(ctrl.len())
            .map_err(|_| Error::Config("controller label exceeds 255 bytes".into()))?;
        out.extend_from_slice(&l.peer.to_le_bytes());
        out.extend_from_slice(&l.ordinal_to_peer.to_le_bytes());
        out.extend_from_slice(&l.tx_speed_mbps.to_le_bytes());
        out.extend_from_slice(&l.rx_speed_mbps.to_le_bytes());
        out.push(l.transport_code);
        out.push(ctrl_len);
        out.extend_from_slice(ctrl);
    }
    if out.len() > CHUNK {
        return Err(Error::Config("discovery LSA exceeds frame limit".into()));
    }
    Ok(out)
}

pub(super) fn decode_lsa(data: &[u8]) -> Result<NodeAd> {
    if data.len() < 13 || &data[0..4] != MAGIC_LSA {
        return Err(Error::Protocol("invalid discovery LSA header"));
    }
    if data[4] != LSA_VERSION {
        return Err(Error::Protocol("unsupported discovery LSA version"));
    }
    let node = u32::from_le_bytes(data[5..9].try_into().unwrap());
    let name_len = u16::from_le_bytes(data[9..11].try_into().unwrap()) as usize;
    let mut pos = 11usize;
    if pos + name_len + 2 > data.len() {
        return Err(Error::Protocol("truncated discovery LSA name"));
    }
    let name = std::str::from_utf8(&data[pos..pos + name_len])
        .map_err(|_| Error::Protocol("invalid UTF-8 in discovery node name"))?
        .to_string();
    pos += name_len;
    let link_count = u16::from_le_bytes(data[pos..pos + 2].try_into().unwrap()) as usize;
    pos += 2;
    let mut links = Vec::with_capacity(link_count);
    for _ in 0..link_count {
        if pos + 16 > data.len() {
            return Err(Error::Protocol("truncated discovery LSA link"));
        }
        let peer = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap());
        let ordinal_to_peer = u16::from_le_bytes(data[pos + 4..pos + 6].try_into().unwrap());
        let tx_speed_mbps = u32::from_le_bytes(data[pos + 6..pos + 10].try_into().unwrap());
        let rx_speed_mbps = u32::from_le_bytes(data[pos + 10..pos + 14].try_into().unwrap());
        let transport_code = data[pos + 14];
        let ctrl_len = data[pos + 15] as usize;
        pos += 16;
        if pos + ctrl_len > data.len() {
            return Err(Error::Protocol("truncated discovery LSA controller"));
        }
        let controller = std::str::from_utf8(&data[pos..pos + ctrl_len])
            .map_err(|_| Error::Protocol("invalid UTF-8 in discovery controller"))?
            .to_string();
        pos += ctrl_len;
        links.push(LinkAd {
            peer,
            ordinal_to_peer,
            tx_speed_mbps,
            rx_speed_mbps,
            transport_code,
            controller,
        });
    }
    if pos != data.len() {
        return Err(Error::Protocol("trailing bytes in discovery LSA"));
    }
    Ok(NodeAd { node, name, links })
}

pub(super) fn encode_digest_msg(magic: &[u8; 4], digest: &[u8; DIGEST_BYTES]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + DIGEST_BYTES);
    out.extend_from_slice(magic);
    out.extend_from_slice(digest);
    out
}

pub(super) fn decode_digest_msg(
    data: &[u8],
    expected_magic: &[u8; 4],
) -> Option<[u8; DIGEST_BYTES]> {
    if data.len() == 4 + DIGEST_BYTES && &data[0..4] == expected_magic {
        let mut digest = [0u8; DIGEST_BYTES];
        digest.copy_from_slice(&data[4..]);
        Some(digest)
    } else {
        None
    }
}

fn min_nonzero(a: u32, b: u32) -> u32 {
    match (a, b) {
        (0, 0) => 40_000,
        (x, 0) => x,
        (0, y) => y,
        (x, y) => x.min(y),
    }
}

pub(super) fn is_closed(ads: &BTreeMap<NodeId, NodeAd>, expect_nodes: Option<usize>) -> bool {
    let min_nodes = expect_nodes.unwrap_or(2).max(2);
    if ads.len() < min_nodes {
        return false;
    }
    let mut counts: BTreeMap<(NodeId, NodeId), usize> = BTreeMap::new();
    for (&u, ad) in ads {
        for l in &ad.links {
            if !ads.contains_key(&l.peer) {
                return false;
            }
            *counts.entry((u, l.peer)).or_insert(0) += 1;
        }
    }
    for (&(u, v), &cnt) in &counts {
        if counts.get(&(v, u)).copied().unwrap_or(0) != cnt {
            return false;
        }
    }
    // Check connectivity from the lowest node ID.
    let mut iter = ads.keys().copied();
    let Some(root) = iter.next() else {
        return false;
    };
    let mut seen = BTreeSet::from([root]);
    let mut stack = vec![root];
    while let Some(u) = stack.pop() {
        for l in &ads[&u].links {
            if seen.insert(l.peer) {
                stack.push(l.peer);
            }
        }
    }
    seen.len() == ads.len()
}

pub(super) fn synthesize_cluster(
    cfg: &DiscoveryConfig,
    ads: &BTreeMap<NodeId, NodeAd>,
) -> Result<Cluster> {
    let nodes: Vec<Node> = ads
        .values()
        .map(|ad| Node {
            id: ad.node,
            name: ad.name.clone(),
        })
        .collect();
    let mut by_dir: BTreeMap<(NodeId, NodeId), Vec<&LinkAd>> = BTreeMap::new();
    for (&u, ad) in ads {
        for l in &ad.links {
            by_dir.entry((u, l.peer)).or_default().push(l);
        }
    }
    for group in by_dir.values_mut() {
        group.sort_by_key(|l| l.ordinal_to_peer);
    }
    let mut pairs = BTreeSet::new();
    for &(u, v) in by_dir.keys() {
        if u < v {
            pairs.insert((u, v));
        }
    }
    let mut links = Vec::new();
    for (a, b) in pairs {
        let la = by_dir
            .get(&(a, b))
            .ok_or(Error::Protocol("missing forward discovery link"))?;
        let lb = by_dir
            .get(&(b, a))
            .ok_or(Error::Protocol("missing reverse discovery link"))?;
        if la.len() != lb.len() {
            return Err(Error::Protocol("asymmetric discovery link multiplicity"));
        }
        for (k, (ad_a, ad_b)) in la.iter().zip(lb.iter()).enumerate() {
            let speed_a_to_b = min_nonzero(ad_a.tx_speed_mbps, ad_b.rx_speed_mbps);
            let speed_b_to_a = min_nonzero(ad_b.tx_speed_mbps, ad_a.rx_speed_mbps);
            let speed_mbps = speed_a_to_b.min(speed_b_to_a);
            let (speed_a_to_b_mbps, speed_b_to_a_mbps) = if speed_a_to_b != speed_b_to_a {
                (Some(speed_a_to_b), Some(speed_b_to_a))
            } else {
                (None, None)
            };
            let kind_a = transport_kind_from_u8(ad_a.transport_code).label();
            let kind_b = transport_kind_from_u8(ad_b.transport_code).label();
            let endpoint_a = format!("{kind_a}://u4ls/{a}/{b}/{k}");
            let endpoint_b = format!("{kind_b}://u4ls/{b}/{a}/{k}");
            links.push(Link {
                id: format!("link-{a}-{b}-{k}"),
                a,
                b,
                endpoint_a,
                endpoint_b,
                controller_a: ad_a.controller.clone(),
                controller_b: ad_b.controller.clone(),
                speed_mbps,
                speed_a_to_b_mbps,
                speed_b_to_a_mbps,
                streams: None,
                express: None,
            });
        }
    }
    let cluster = Cluster {
        epoch: cfg.epoch,
        nodes,
        links,
        queue_depth: cfg.queue_depth,
        timeout_ms: cfg.timeout_ms,
        routing: cfg.routing,
    };
    cluster.validate()?;
    Ok(cluster)
}
