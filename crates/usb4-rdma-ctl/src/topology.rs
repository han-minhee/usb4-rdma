use super::cli::{TopologyCommand, TopologyKind, TopologyTransportArg};

pub(super) fn inspect_topology_value(
    cluster: &usb4_rdma_core::config::Cluster,
    routes: &usb4_rdma_core::Routes,
) -> anyhow::Result<serde_json::Value> {
    routes.verify_acyclic()?;
    let mut node_ids: Vec<u32> = cluster.nodes.iter().map(|n| n.id).collect();
    node_ids.sort_unstable();
    let asymmetric_links = cluster.links.iter().filter(|l| l.is_asymmetric()).count();
    let mut route_entries = Vec::new();
    for &src in &node_ids {
        for &dst in &node_ids {
            if src == dst {
                continue;
            }
            let list = routes.routes(src, dst)?;
            let aggregate_bw: u64 = list.iter().map(|r| r.bottleneck_mbps).sum();
            let paths: Vec<serde_json::Value> = list
                .iter()
                .map(|r| {
                    let weight = if aggregate_bw > 0 {
                        (r.bottleneck_mbps as f64) / (aggregate_bw as f64)
                    } else {
                        0.0
                    };
                    serde_json::json!({
                        "nodes": r.nodes,
                        "vc": r.vc,
                        "bottleneck_mbps": r.bottleneck_mbps,
                        "weight": weight,
                    })
                })
                .collect();
            let hops = list.first().map_or(0, |r| r.nodes.len().saturating_sub(1));
            route_entries.push(serde_json::json!({
                "source": src,
                "destination": dst,
                "hops": hops,
                "path_count": paths.len(),
                "aggregate_bottleneck_mbps": aggregate_bw,
                "paths": paths,
            }));
        }
    }
    let digest: String = routes
        .digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(serde_json::json!({
        "epoch": routes.epoch,
        "digest": digest,
        "routing": cluster.routing,
        "node_count": cluster.nodes.len(),
        "link_count": cluster.links.len(),
        "asymmetric_links": asymmetric_links,
        "max_hops": routes.max_hops(),
        "transit_vcs": routes.transit_vc_count(),
        "acyclic": true,
        "routes": route_entries,
    }))
}

pub(super) fn parse_asymmetric_speed(spec: &str) -> anyhow::Result<(u32, u32)> {
    let (a, b) = spec
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("expected A_TO_B:B_TO_A in --asymmetric-speed '{spec}'"))?;
    let a_mbps = a
        .trim()
        .parse::<u32>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid forward speed '{a}' in --asymmetric-speed"))?;
    let b_mbps = b
        .trim()
        .parse::<u32>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid reverse speed '{b}' in --asymmetric-speed"))?;
    Ok((a_mbps, b_mbps))
}

pub(super) fn cmd_topology(command: TopologyCommand, as_json: bool) -> anyhow::Result<()> {
    match command {
        TopologyCommand::Generate {
            kind,
            nodes,
            branching,
            rows,
            cols,
            skip_stride,
            links_per_hop,
            speed_mbps,
            hop_speeds,
            asymmetric_speed,
            routing,
            streams,
            transport,
            queue_depth,
            timeout_ms,
            epoch,
        } => {
            let mut cluster = match kind {
                TopologyKind::Chain => usb4_rdma_core::config::Cluster::chain(
                    nodes,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Ring => usb4_rdma_core::config::Cluster::ring(
                    nodes,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Mesh => usb4_rdma_core::config::Cluster::mesh(
                    nodes,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Star => usb4_rdma_core::config::Cluster::star(
                    nodes,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Tree => usb4_rdma_core::config::Cluster::tree(
                    nodes,
                    branching,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Grid => usb4_rdma_core::config::Cluster::grid(
                    rows,
                    cols,
                    false,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Torus => usb4_rdma_core::config::Cluster::grid(
                    rows,
                    cols,
                    true,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::SkipChain => usb4_rdma_core::config::Cluster::skip_chain(
                    nodes,
                    skip_stride,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
            };
            cluster.routing = routing.policy();
            let speeds_list: Option<Vec<u32>> = hop_speeds
                .as_deref()
                .map(|csv| {
                    csv.split(',')
                        .map(|tok| {
                            tok.trim()
                                .parse::<u32>()
                                .ok()
                                .filter(|&v| v > 0)
                                .ok_or_else(|| {
                                    anyhow::anyhow!("invalid speed '{tok}' in --hop-speeds")
                                })
                        })
                        .collect::<anyhow::Result<Vec<_>>>()
                        .and_then(|v| {
                            anyhow::ensure!(!v.is_empty(), "--hop-speeds cannot be empty");
                            Ok(v)
                        })
                })
                .transpose()?;
            let asym = asymmetric_speed
                .as_deref()
                .map(parse_asymmetric_speed)
                .transpose()?;
            for (idx, l) in cluster.links.iter_mut().enumerate() {
                if let Some(list) = speeds_list.as_ref() {
                    l.speed_mbps = list[idx % list.len()];
                }
                if let Some((a_to_b, b_to_a)) = asym {
                    l.speed_mbps = a_to_b.min(b_to_a);
                    if a_to_b != b_to_a {
                        l.speed_a_to_b_mbps = Some(a_to_b);
                        l.speed_b_to_a_mbps = Some(b_to_a);
                    }
                }
                if let Some(k) = streams {
                    l.streams = Some(k);
                }
                match transport {
                    TopologyTransportArg::Usb4stream => {}
                    TopologyTransportArg::Auto => {
                        let ep = format!("auto://127.0.0.1:{}", 19400 + idx);
                        l.endpoint_a = ep.clone();
                        l.endpoint_b = ep;
                    }
                    TopologyTransportArg::Rdma => {
                        let ep = format!("rdma://127.0.0.1:{}", 19400 + idx);
                        l.endpoint_a = ep.clone();
                        l.endpoint_b = ep;
                    }
                    TopologyTransportArg::Usb4Ip => {
                        let ep = format!("usb4-ip://127.0.0.1:{}", 19400 + idx);
                        l.endpoint_a = ep.clone();
                        l.endpoint_b = ep;
                    }
                    TopologyTransportArg::Emulated => {
                        let ep = format!("emu://{}", l.id);
                        l.endpoint_a = ep.clone();
                        l.endpoint_b = ep;
                    }
                }
            }
            cluster.validate()?;
            print!("{}", cluster.to_toml()?);
        }
        TopologyCommand::Inspect { config, json } => {
            let as_json = as_json || json;
            let cluster = usb4_rdma_core::config::Cluster::load(&config)?.expand_lanes()?;
            let routes = usb4_rdma_core::Routes::new(&cluster)?;
            let value = inspect_topology_value(&cluster, &routes)?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&value)?);
            } else {
                println!(
                    "epoch={} routing={:?} nodes={} links={} asymmetric_links={} max_hops={} transit_vcs={} acyclic=true digest={}",
                    routes.epoch,
                    cluster.routing,
                    cluster.nodes.len(),
                    cluster.links.len(),
                    value["asymmetric_links"],
                    routes.max_hops(),
                    routes.transit_vc_count(),
                    value["digest"].as_str().unwrap_or("")
                );
            }
        }
    }
    Ok(())
}
