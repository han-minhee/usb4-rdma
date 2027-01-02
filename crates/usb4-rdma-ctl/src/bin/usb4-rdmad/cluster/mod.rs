use super::Backend;
use anyhow::Context;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use usb4_rdma_core::config::{Cluster, Link, Node, RoutingPolicy};
use usb4_stream_hal::auto::{EndpointSpec, LinkRole, NegotiateMode, parse_endpoint};
use usb4_stream_hal::usb4_ip;

mod resolve;

pub(super) use resolve::{resolve_effective_backend, resolve_serve_cluster};

#[derive(Clone)]
pub(super) enum LocalTarget {
    ConfigFs(PathBuf),
    Network {
        bind: Option<String>,
        peer: Option<String>,
        mode: NegotiateMode,
        rdma_dev: Option<String>,
        iface: Option<String>,
        role: Option<LinkRole>,
    },
    Emu(String),
}

#[derive(Clone)]
pub(super) struct LocalEndpoint {
    pub(super) target: LocalTarget,
    pub(super) controller: String,
}

pub(super) struct ClusterOpts<'a> {
    pub(super) config: Option<&'a Path>,
    pub(super) node: u32,
    pub(super) backend: Backend,
    pub(super) endpoints: &'a [String],
    pub(super) peer: Option<&'a str>,
    pub(super) listen_port: u16,
    pub(super) rdma_device: Option<&'a str>,
    pub(super) epoch: u64,
    pub(super) configfs: &'a Path,
}

/// True when `raw` starts with `<digits>=` (e.g. `1=usb4-ip://...`), distinguishing
/// multi-peer specs from URIs whose query strings contain `=` (e.g. `usb4-ip://host?iface=en1`).
pub(super) fn is_indexed_peer_spec(raw: &str) -> bool {
    let Some((lhs, _)) = raw.split_once('=') else {
        return false;
    };
    !lhs.is_empty() && lhs.bytes().all(|b| b.is_ascii_digit()) && !raw.contains("://")
        || (!lhs.is_empty()
            && lhs.bytes().all(|b| b.is_ascii_digit())
            && raw
                .find('=')
                .zip(raw.find("://"))
                .is_some_and(|(eq, scheme)| eq < scheme))
}

/// Parse `<peer_id>=<spec>` for multi-peer zero-config `U4LS` discovery.
pub(super) fn parse_multi_peer_spec(
    raw: &str,
    local_node: u32,
    default_port: u16,
    backend: Backend,
    rdma_device: Option<&str>,
) -> anyhow::Result<(u32, LocalEndpoint)> {
    let (id_str, spec_str) = raw
        .split_once('=')
        .ok_or_else(|| anyhow::anyhow!("expected <peer_id>=<endpoint> in --peer '{raw}'"))?;
    let peer_id = id_str
        .trim()
        .parse::<u32>()
        .with_context(|| format!("invalid peer id '{id_str}' in --peer '{raw}'"))?;
    anyhow::ensure!(
        peer_id != local_node,
        "--peer '{raw}' references local node {local_node}"
    );
    let spec_str = spec_str.trim();
    if let Some(link_id) = spec_str.strip_prefix("emu://") {
        anyhow::ensure!(
            !link_id.is_empty() && !link_id.contains('/') && !link_id.contains(".."),
            "invalid emu:// link id '{link_id}'"
        );
        return Ok((
            peer_id,
            LocalEndpoint {
                target: LocalTarget::Emu(link_id.to_string()),
                controller: format!("emu-{link_id}"),
            },
        ));
    }
    let default_listen = local_node < peer_id;
    let parsed = parse_endpoint(spec_str)?;
    let ep = match parsed {
        EndpointSpec::Usb4Stream(path) => {
            if path.is_absolute() || path.exists() || spec_str.contains('/') {
                anyhow::ensure!(
                    !matches!(backend, Backend::Rdma | Backend::Usb4Ip),
                    "ConfigFS endpoint {} cannot be used with --backend {}",
                    path.display(),
                    backend.label()
                );
                LocalEndpoint {
                    controller: endpoint_controller_label(&path),
                    target: LocalTarget::ConfigFs(path),
                }
            } else {
                let (host, port) = usb4_ip::split_host_port(spec_str, default_port)?;
                let addr = if host.contains(':') {
                    format!("[{host}]:{port}")
                } else {
                    format!("{host}:{port}")
                };
                LocalEndpoint {
                    controller: format!("net-p{peer_id}"),
                    target: LocalTarget::Network {
                        bind: default_listen.then(|| addr.clone()),
                        peer: (!default_listen).then_some(addr),
                        mode: mode_for_backend(backend),
                        rdma_dev: rdma_device.map(str::to_string),
                        iface: None,
                        role: None,
                    },
                }
            }
        }
        EndpointSpec::Auto {
            addr,
            rdma_dev,
            iface,
            role,
        } => {
            let is_listen = match role {
                Some(LinkRole::Listen) => true,
                Some(LinkRole::Connect) => false,
                None => default_listen,
            };
            let mode = if matches!(backend, Backend::Rdma | Backend::Usb4Ip) {
                mode_for_backend(backend)
            } else {
                NegotiateMode::Auto
            };
            LocalEndpoint {
                controller: iface.clone().unwrap_or_else(|| format!("auto-p{peer_id}")),
                target: LocalTarget::Network {
                    bind: is_listen.then(|| addr.clone()),
                    peer: (!is_listen).then_some(addr),
                    mode,
                    rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                    iface,
                    role,
                },
            }
        }
        EndpointSpec::Rdma {
            addr,
            rdma_dev,
            iface,
            role,
        } => {
            anyhow::ensure!(
                !matches!(backend, Backend::Usb4Ip),
                "rdma:// peer cannot be used with --backend usb4-ip"
            );
            let is_listen = match role {
                Some(LinkRole::Listen) => true,
                Some(LinkRole::Connect) => false,
                None => default_listen,
            };
            LocalEndpoint {
                controller: iface.clone().unwrap_or_else(|| format!("rdma-p{peer_id}")),
                target: LocalTarget::Network {
                    bind: is_listen.then(|| addr.clone()),
                    peer: (!is_listen).then_some(addr),
                    mode: NegotiateMode::RdmaOnly,
                    rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                    iface,
                    role,
                },
            }
        }
        EndpointSpec::Usb4Ip { addr, iface, role } => {
            anyhow::ensure!(
                !matches!(backend, Backend::Rdma | Backend::Nd2),
                "usb4-ip:// peer cannot be used with --backend {}",
                backend.label()
            );
            let is_listen = match role {
                Some(LinkRole::Listen) => true,
                Some(LinkRole::Connect) => false,
                None => default_listen,
            };
            LocalEndpoint {
                controller: iface.clone().unwrap_or_else(|| format!("ip-p{peer_id}")),
                target: LocalTarget::Network {
                    bind: is_listen.then(|| addr.clone()),
                    peer: (!is_listen).then_some(addr),
                    mode: NegotiateMode::Usb4IpOnly,
                    rdma_dev: None,
                    iface,
                    role,
                },
            }
        }
        EndpointSpec::Nd2 { addr, iface, role } => {
            anyhow::ensure!(
                !matches!(backend, Backend::Rdma | Backend::Usb4Ip),
                "nd2:// peer cannot be used with --backend {}",
                backend.label()
            );
            let is_listen = match role {
                Some(LinkRole::Listen) => true,
                Some(LinkRole::Connect) => false,
                None => default_listen,
            };
            LocalEndpoint {
                controller: iface.clone().unwrap_or_else(|| format!("nd2-p{peer_id}")),
                target: LocalTarget::Network {
                    bind: is_listen.then(|| addr.clone()),
                    peer: (!is_listen).then_some(addr),
                    mode: NegotiateMode::Nd2Only,
                    rdma_dev: None,
                    iface,
                    role,
                },
            }
        }
    };
    Ok((peer_id, ep))
}

fn endpoint_controller_label(endpoint: &Path) -> String {
    endpoint
        .parent()
        .and_then(Path::file_name)
        .map(|n| n.to_string_lossy().into_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| endpoint.display().to_string())
}

pub(super) fn discover_configfs_endpoints(configfs: &Path) -> anyhow::Result<Vec<LocalEndpoint>> {
    if !configfs.is_dir() {
        return Ok(Vec::new());
    }
    let mut found = Vec::new();
    for group in std::fs::read_dir(configfs)? {
        let Ok(group) = group else { continue };
        let g = group.path();
        if !g.is_dir() {
            continue;
        }
        let service = g
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        if service == "coupling" {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&g) else {
            continue;
        };
        for entry in entries {
            let Ok(entry) = entry else { continue };
            let p = entry.path();
            if p.is_dir() && p.join("index").is_file() {
                let name = p
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default();
                found.push((service.clone(), name, p));
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok(found
        .into_iter()
        .map(|(controller, _, path)| LocalEndpoint {
            target: LocalTarget::ConfigFs(path),
            controller,
        })
        .collect())
}

pub(super) fn mode_for_backend(backend: Backend) -> NegotiateMode {
    match backend {
        Backend::Rdma => NegotiateMode::RdmaOnly,
        Backend::Nd2 => NegotiateMode::Nd2Only,
        Backend::Usb4Ip => NegotiateMode::Usb4IpOnly,
        _ => NegotiateMode::Auto,
    }
}

pub(super) fn pick_usb4_backend(endpoint: &Path) -> Backend {
    let busy_poll = std::fs::read_to_string(endpoint.join("busy_poll"))
        .ok()
        .is_some_and(|s| s.trim() == "1");
    if busy_poll {
        return Backend::Usb4BusyPoll;
    }
    let zero_mod = std::fs::read_to_string(endpoint.join("throttling"))
        .ok()
        .is_some_and(|s| s.trim() == "0");
    if zero_mod && cfg!(all(target_os = "linux", feature = "uring")) {
        Backend::Uring
    } else {
        Backend::Usb4
    }
}

pub(super) fn synthesize_two_node_cluster_with_speeds(
    epoch: u64,
    link_speeds: &[(u32, u32)],
) -> anyhow::Result<Cluster> {
    anyhow::ensure!(epoch > 0, "--epoch must be positive");
    anyhow::ensure!(!link_speeds.is_empty(), "at least one link is required");
    let links = link_speeds
        .iter()
        .enumerate()
        .map(|(i, &(a_to_b, b_to_a))| {
            let speed_mbps = a_to_b.min(b_to_a).max(1);
            let (speed_a_to_b_mbps, speed_b_to_a_mbps) = if a_to_b != b_to_a {
                (Some(a_to_b.max(1)), Some(b_to_a.max(1)))
            } else {
                (None, None)
            };
            Link {
                id: format!("link{i}"),
                a: 0,
                b: 1,
                endpoint_a: format!("auto-{i}"),
                endpoint_b: format!("auto-{i}"),
                controller_a: format!("ctrl{i}"),
                controller_b: format!("ctrl{i}"),
                speed_mbps,
                speed_a_to_b_mbps,
                speed_b_to_a_mbps,
                streams: None,
                express: None,
            }
        })
        .collect();
    let cluster = Cluster {
        epoch,
        nodes: vec![
            Node {
                id: 0,
                name: "node0".into(),
            },
            Node {
                id: 1,
                name: "node1".into(),
            },
        ],
        links,
        queue_depth: 64,
        timeout_ms: 10000,
        routing: RoutingPolicy::Ecmp,
    };
    cluster.validate()?;
    Ok(cluster)
}

pub(super) fn synthesize_two_node_cluster(
    epoch: u64,
    link_count: usize,
) -> anyhow::Result<Cluster> {
    let speeds = vec![(40_000u32, 40_000u32); link_count];
    synthesize_two_node_cluster_with_speeds(epoch, &speeds)
}
