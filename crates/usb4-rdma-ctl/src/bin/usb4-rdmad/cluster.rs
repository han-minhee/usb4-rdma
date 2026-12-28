use super::Backend;
use anyhow::Context;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use usb4_rdma_core::config::{Cluster, Link, Node, RoutingPolicy};
use usb4_stream_hal::auto::{EndpointSpec, LinkRole, NegotiateMode, parse_endpoint};
use usb4_stream_hal::usb4_ip;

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
                !matches!(backend, Backend::Rdma),
                "usb4-ip:// peer cannot be used with --backend rdma"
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

pub(super) fn resolve_serve_cluster(
    opts: ClusterOpts<'_>,
) -> anyhow::Result<(Cluster, Option<Vec<LocalEndpoint>>)> {
    let ClusterOpts {
        config,
        node,
        backend,
        endpoints,
        peer,
        listen_port,
        rdma_device,
        epoch,
        configfs,
    } = opts;
    if let Some(path) = config {
        return Ok((Cluster::load(path)?, None));
    }
    anyhow::ensure!(
        node <= 1,
        "zero-config mode supports nodes 0 and 1; pass --config or --peer <id>=<spec> for larger topologies"
    );
    let emulated = matches!(backend, Backend::Emulated | Backend::EmulatedUring);
    if emulated {
        anyhow::ensure!(
            endpoints.is_empty() && peer.is_none(),
            "--endpoint and --peer only apply to native USB4 / network backends"
        );
        return Ok((synthesize_two_node_cluster(epoch, 1)?, None));
    }

    if let Some(peer_spec) = peer {
        let parsed = parse_endpoint(peer_spec)?;
        let (peer_addr, mode, ep_rdma_dev, iface, role) = match parsed {
            EndpointSpec::Usb4Stream(_) => {
                let (host, port) = usb4_ip::split_host_port(peer_spec, listen_port)?;
                let addr = if host.contains(':') {
                    format!("[{host}]:{port}")
                } else {
                    format!("{host}:{port}")
                };
                (
                    addr,
                    mode_for_backend(backend),
                    rdma_device.map(str::to_string),
                    None,
                    None,
                )
            }
            EndpointSpec::Auto {
                addr,
                rdma_dev,
                iface,
                role,
            } => {
                let mode = if matches!(backend, Backend::Rdma | Backend::Usb4Ip) {
                    mode_for_backend(backend)
                } else {
                    NegotiateMode::Auto
                };
                (
                    addr,
                    mode,
                    rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                    iface,
                    role,
                )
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
                (
                    addr,
                    NegotiateMode::RdmaOnly,
                    rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                    iface,
                    role,
                )
            }
            EndpointSpec::Usb4Ip { addr, iface, role } => {
                anyhow::ensure!(
                    !matches!(backend, Backend::Rdma),
                    "usb4-ip:// peer cannot be used with --backend rdma"
                );
                (addr, NegotiateMode::Usb4IpOnly, None, iface, role)
            }
        };
        let is_v6 = peer_addr.starts_with('[');
        let bind_addr = if is_v6 {
            format!("[::]:{listen_port}")
        } else {
            format!("0.0.0.0:{listen_port}")
        };
        let is_listen = match role {
            Some(LinkRole::Listen) => true,
            Some(LinkRole::Connect) => false,
            None => node == 0,
        };
        let ep = LocalEndpoint {
            target: LocalTarget::Network {
                bind: is_listen.then_some(bind_addr),
                peer: (!is_listen).then_some(peer_addr),
                mode,
                rdma_dev: ep_rdma_dev,
                iface,
                role,
            },
            controller: "usb4-ip0".into(),
        };
        let cluster = synthesize_two_node_cluster(epoch, 1)?;
        return Ok((cluster, Some(vec![ep])));
    }

    let local_endpoints: Vec<LocalEndpoint> = if !endpoints.is_empty() {
        let mut out = Vec::with_capacity(endpoints.len());
        for (idx, raw) in endpoints.iter().enumerate() {
            match parse_endpoint(raw)? {
                EndpointSpec::Usb4Stream(p) => {
                    anyhow::ensure!(
                        !matches!(backend, Backend::Rdma | Backend::Usb4Ip),
                        "ConfigFS endpoint {} cannot be used with --backend {}",
                        p.display(),
                        backend.label()
                    );
                    out.push(LocalEndpoint {
                        controller: endpoint_controller_label(&p),
                        target: LocalTarget::ConfigFs(p),
                    });
                }
                EndpointSpec::Auto {
                    addr,
                    rdma_dev,
                    iface,
                    role,
                } => {
                    anyhow::ensure!(
                        !matches!(
                            backend,
                            Backend::Usb4 | Backend::Usb4BusyPoll | Backend::Uring
                        ),
                        "network endpoint {addr} cannot be used with --backend {}",
                        backend.label()
                    );
                    let mode = if matches!(backend, Backend::Rdma | Backend::Usb4Ip) {
                        mode_for_backend(backend)
                    } else {
                        NegotiateMode::Auto
                    };
                    let is_listen = match role {
                        Some(LinkRole::Listen) => true,
                        Some(LinkRole::Connect) => false,
                        None => node == 0,
                    };
                    out.push(LocalEndpoint {
                        controller: iface.clone().unwrap_or_else(|| format!("net{idx}")),
                        target: LocalTarget::Network {
                            bind: is_listen.then(|| addr.clone()),
                            peer: (!is_listen).then_some(addr),
                            mode,
                            rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                            iface,
                            role,
                        },
                    });
                }
                EndpointSpec::Rdma {
                    addr,
                    rdma_dev,
                    iface,
                    role,
                } => {
                    anyhow::ensure!(
                        !matches!(
                            backend,
                            Backend::Usb4
                                | Backend::Usb4BusyPoll
                                | Backend::Uring
                                | Backend::Usb4Ip
                        ),
                        "rdma:// endpoint {addr} cannot be used with --backend {}",
                        backend.label()
                    );
                    let is_listen = match role {
                        Some(LinkRole::Listen) => true,
                        Some(LinkRole::Connect) => false,
                        None => node == 0,
                    };
                    out.push(LocalEndpoint {
                        controller: iface.clone().unwrap_or_else(|| format!("rdma{idx}")),
                        target: LocalTarget::Network {
                            bind: is_listen.then(|| addr.clone()),
                            peer: (!is_listen).then_some(addr),
                            mode: NegotiateMode::RdmaOnly,
                            rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                            iface,
                            role,
                        },
                    });
                }
                EndpointSpec::Usb4Ip { addr, iface, role } => {
                    anyhow::ensure!(
                        !matches!(
                            backend,
                            Backend::Usb4 | Backend::Usb4BusyPoll | Backend::Uring | Backend::Rdma
                        ),
                        "usb4-ip:// endpoint {addr} cannot be used with --backend {}",
                        backend.label()
                    );
                    let is_listen = match role {
                        Some(LinkRole::Listen) => true,
                        Some(LinkRole::Connect) => false,
                        None => node == 0,
                    };
                    out.push(LocalEndpoint {
                        controller: iface.clone().unwrap_or_else(|| format!("ip{idx}")),
                        target: LocalTarget::Network {
                            bind: is_listen.then(|| addr.clone()),
                            peer: (!is_listen).then_some(addr),
                            mode: NegotiateMode::Usb4IpOnly,
                            rdma_dev: None,
                            iface,
                            role,
                        },
                    });
                }
            }
        }
        out
    } else if !matches!(backend, Backend::Rdma | Backend::Usb4Ip) {
        let discovered = discover_configfs_endpoints(configfs)?;
        if !discovered.is_empty() {
            discovered
        } else if matches!(backend, Backend::Auto) {
            discover_auto_network_endpoints(node, epoch, listen_port, rdma_device, backend)?
        } else {
            anyhow::bail!(
                "no provisioned USB4STREAM endpoints found; run 'usb4-rdma-ctl init --apply', pass --endpoint, or pass --config"
            );
        }
    } else {
        discover_auto_network_endpoints(node, epoch, listen_port, rdma_device, backend)?
    };
    let cluster = synthesize_two_node_cluster(epoch, local_endpoints.len())?;
    Ok((cluster, Some(local_endpoints)))
}

fn discover_auto_network_endpoints(
    node: u32,
    epoch: u64,
    listen_port: u16,
    rdma_device: Option<&str>,
    backend: Backend,
) -> anyhow::Result<Vec<LocalEndpoint>> {
    let ifaces = usb4_ip::discover_interfaces();
    let has_up_iface = ifaces
        .iter()
        .any(|i| i.up && (!i.ipv4.is_empty() || !i.ipv6.is_empty()));
    let has_rdma = usb4_stream_hal::rdma_verbs::discover_rdma_devices()
        .devices
        .iter()
        .any(|d| d.port_active);
    if !has_up_iface && !has_rdma {
        anyhow::bail!(
            "no active USB4STREAM endpoints, USB4-IP interfaces, or RDMA devices found; run `usb4-rdma-ctl doctor`, pass `--peer <host>`, `--endpoint`, or `--emulated-dir`"
        );
    }
    let (peer_ip, peer_port) = usb4_ip::discover_peer_beacon(
        epoch,
        node,
        listen_port,
        usb4_ip::DEFAULT_DISCOVERY_PORT,
        Duration::from_secs(10),
    )
    .context(
        "auto-discover peer over USB4-IP UDP beacon (pass `--peer <host>` to connect directly)",
    )?;
    let bind_addr = match peer_ip {
        std::net::IpAddr::V4(_) => format!("0.0.0.0:{listen_port}"),
        std::net::IpAddr::V6(_) => format!("[::]:{listen_port}"),
    };
    let peer_addr = match peer_ip {
        std::net::IpAddr::V4(v4) => format!("{v4}:{peer_port}"),
        std::net::IpAddr::V6(v6) => format!("[{v6}]:{peer_port}"),
    };
    Ok(vec![LocalEndpoint {
        controller: "usb4-auto0".into(),
        target: LocalTarget::Network {
            bind: (node == 0).then_some(bind_addr),
            peer: (node == 1).then_some(peer_addr),
            mode: mode_for_backend(backend),
            rdma_dev: rdma_device.map(str::to_string),
            iface: None,
            role: None,
        },
    }])
}

pub(super) fn resolve_effective_backend(
    backend: Backend,
    c: &Cluster,
    node: u32,
    local_endpoints: Option<&[LocalEndpoint]>,
) -> Backend {
    if !matches!(backend, Backend::Auto) {
        return backend;
    }
    if let Some(eps) = local_endpoints {
        if let Some(first) = eps.first() {
            return match &first.target {
                LocalTarget::ConfigFs(p) => pick_usb4_backend(p),
                LocalTarget::Network { .. } | LocalTarget::Emu(_) => Backend::Auto,
            };
        }
        return Backend::Auto;
    }
    for l in &c.links {
        let ep = if l.a == node {
            &l.endpoint_a
        } else if l.b == node {
            &l.endpoint_b
        } else {
            continue;
        };
        if let Ok(EndpointSpec::Usb4Stream(p)) = parse_endpoint(ep) {
            return pick_usb4_backend(&p);
        }
    }
    Backend::Auto
}
