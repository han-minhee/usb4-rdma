use super::*;

pub(crate) fn resolve_serve_cluster(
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
                    !matches!(backend, Backend::Rdma | Backend::Nd2),
                    "usb4-ip:// peer cannot be used with --backend {}",
                    backend.label()
                );
                (addr, NegotiateMode::Usb4IpOnly, None, iface, role)
            }
            EndpointSpec::Nd2 { addr, iface, role } => {
                anyhow::ensure!(
                    !matches!(backend, Backend::Rdma | Backend::Usb4Ip),
                    "nd2:// peer cannot be used with --backend {}",
                    backend.label()
                );
                (addr, NegotiateMode::Nd2Only, None, iface, role)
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
                            Backend::Usb4
                                | Backend::Usb4BusyPoll
                                | Backend::Uring
                                | Backend::Rdma
                                | Backend::Nd2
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
                EndpointSpec::Nd2 { addr, iface, role } => {
                    anyhow::ensure!(
                        !matches!(
                            backend,
                            Backend::Usb4
                                | Backend::Usb4BusyPoll
                                | Backend::Uring
                                | Backend::Rdma
                                | Backend::Usb4Ip
                        ),
                        "nd2:// endpoint {addr} cannot be used with --backend {}",
                        backend.label()
                    );
                    let is_listen = match role {
                        Some(LinkRole::Listen) => true,
                        Some(LinkRole::Connect) => false,
                        None => node == 0,
                    };
                    out.push(LocalEndpoint {
                        controller: iface.clone().unwrap_or_else(|| format!("nd2-{idx}")),
                        target: LocalTarget::Network {
                            bind: is_listen.then(|| addr.clone()),
                            peer: (!is_listen).then_some(addr),
                            mode: NegotiateMode::Nd2Only,
                            rdma_dev: None,
                            iface,
                            role,
                        },
                    });
                }
            }
        }
        out
    } else if !matches!(backend, Backend::Rdma | Backend::Nd2 | Backend::Usb4Ip) {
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

pub(crate) fn resolve_effective_backend(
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
