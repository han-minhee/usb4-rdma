use super::Backend;
use super::cluster::{
    LocalEndpoint, LocalTarget, mode_for_backend, parse_multi_peer_spec, pick_usb4_backend,
    synthesize_two_node_cluster_with_speeds,
};
use anyhow::Context;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use usb4_rdma_core::{
    config::{Cluster, Link, RoutingPolicy},
    discovery::{DiscoveryConfig, LocalLinkInfo, converge_topology},
};
#[cfg(unix)]
use usb4_rdma_ctl::lifecycle;
use usb4_stream_hal::auto::{
    EndpointSpec, LinkRole, NegotiateMode, NegotiatedTransport, negotiate_over_tcp_ex,
    parse_endpoint,
};
use usb4_stream_hal::{
    LinkCapabilities, StreamTransport, TransportKind, configfs, stream::StreamLink, usb4_ip,
};

pub(super) struct ZeroConfigNetOpts<'a> {
    pub(super) node: u32,
    pub(super) backend: Backend,
    pub(super) peer: Option<&'a str>,
    pub(super) listen_port: u16,
    pub(super) rdma_device: Option<&'a str>,
    pub(super) epoch: u64,
    pub(super) desired_lanes: usize,
    pub(super) sqpoll: bool,
    pub(super) threaded: bool,
    pub(super) usb4_ip_uring: bool,
    pub(super) usb4_ip_express: bool,
    pub(super) spin_us: u64,
    pub(super) ccd_cores: &'a [usize],
}

pub(super) struct MultiPeerNetOpts<'a> {
    pub(super) node: u32,
    pub(super) backend: Backend,
    pub(super) peer_specs: &'a [String],
    pub(super) listen_port: u16,
    pub(super) rdma_device: Option<&'a str>,
    pub(super) epoch: u64,
    pub(super) routing: RoutingPolicy,
    pub(super) expect_nodes: Option<usize>,
    pub(super) emulated_dir: Option<&'a Path>,
    pub(super) sqpoll: bool,
    pub(super) threaded: bool,
    pub(super) usb4_ip_uring: bool,
    pub(super) spin_us: u64,
    pub(super) ccd_cores: &'a [usize],
}

pub(super) struct LinkOpts<'a> {
    pub(super) cluster: &'a Cluster,
    pub(super) node: u32,
    pub(super) backend: Backend,
    pub(super) effective_backend: Backend,
    pub(super) dir: Option<&'a Path>,
    pub(super) local_endpoints: Option<&'a [LocalEndpoint]>,
    pub(super) rdma_device: Option<&'a str>,
    pub(super) sqpoll: bool,
    pub(super) threaded_opt: Option<bool>,
    pub(super) default_threaded: bool,
    pub(super) usb4_ip_uring: bool,
    pub(super) usb4_ip_express: bool,
    pub(super) spin_us: u64,
    pub(super) rx_cap: usize,
    pub(super) ccd_cores: &'a [usize],
}

#[derive(Clone, Copy)]
struct LinkRuntime {
    backend: Backend,
    #[cfg_attr(not(all(target_os = "linux", feature = "uring")), allow(dead_code))]
    sqpoll: bool,
    threaded: bool,
    usb4_ip_uring: bool,
    spin_us: u64,
    rx_cap: usize,
}

fn wrap_usb4_ip_stream(
    stream: std::net::TcpStream,
    ctrl_stream: Option<std::net::TcpStream>,
    caps: LinkCapabilities,
    rt: LinkRuntime,
    pin_core: Option<usize>,
) -> anyhow::Result<Box<dyn StreamTransport>> {
    if rt.threaded {
        Ok(Box::new(
            usb4_stream_hal::threaded::ThreadedLink::spawn_tcp_dual_pinned(
                stream,
                ctrl_stream,
                caps,
                rt.spin_us,
                rt.usb4_ip_uring,
                rt.sqpoll,
                pin_core,
            )?
            .with_receive_capacity(rt.rx_cap),
        ))
    } else {
        Ok(Box::new(usb4_ip::open_link(stream, caps, rt.rx_cap)?))
    }
}

type ParsedZeroConfigPeer = (
    String,
    NegotiateMode,
    Option<String>,
    Option<String>,
    Option<LinkRole>,
);

fn parse_zero_config_peer(
    peer_spec: &str,
    backend: Backend,
    listen_port: u16,
    rdma_device: Option<&str>,
) -> anyhow::Result<ParsedZeroConfigPeer> {
    match parse_endpoint(peer_spec)? {
        EndpointSpec::Usb4Stream(_) => {
            let (host, port) = usb4_ip::split_host_port(peer_spec, listen_port)?;
            let addr = if host.contains(':') {
                format!("[{host}]:{port}")
            } else {
                format!("{host}:{port}")
            };
            Ok((
                addr,
                mode_for_backend(backend),
                rdma_device.map(str::to_string),
                None,
                None,
            ))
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
            Ok((
                addr,
                mode,
                rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                iface,
                role,
            ))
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
            Ok((
                addr,
                NegotiateMode::RdmaOnly,
                rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                iface,
                role,
            ))
        }
        EndpointSpec::Usb4Ip { addr, iface, role } => {
            anyhow::ensure!(
                !matches!(backend, Backend::Rdma),
                "usb4-ip:// peer cannot be used with --backend rdma"
            );
            Ok((addr, NegotiateMode::Usb4IpOnly, None, iface, role))
        }
    }
}

fn iface_speed_pair(ifaces: &[usb4_ip::Usb4IpInterface], iface_name: Option<&str>) -> (u32, u32) {
    let selected = if let Some(name) = iface_name {
        ifaces.iter().find(|i| i.name == name)
    } else {
        ifaces
            .iter()
            .filter(|i| i.up && (!i.ipv4.is_empty() || !i.ipv6.is_empty()))
            .max_by_key(|i| i.tx_speed_mbps.max(i.speed_mbps))
    };
    selected
        .map(|i| {
            let tx = if i.tx_speed_mbps > 0 {
                i.tx_speed_mbps
            } else {
                i.speed_mbps
            };
            let rx = if i.rx_speed_mbps > 0 {
                i.rx_speed_mbps
            } else {
                tx
            };
            (tx, rx)
        })
        .unwrap_or((40_000, 40_000))
}

/// Establish zero-config network links (`auto`, `rdma`, `usb4-ip`), negotiating multi-lane
/// USB4-IP count and real directional speeds before synthesizing the two-node cluster topology.
pub(super) fn open_zero_config_network_cluster(
    opts: ZeroConfigNetOpts<'_>,
) -> anyhow::Result<(Cluster, Vec<Box<dyn StreamTransport>>)> {
    let ZeroConfigNetOpts {
        node,
        backend,
        peer,
        listen_port,
        rdma_device,
        epoch,
        desired_lanes,
        sqpoll,
        threaded,
        usb4_ip_uring,
        usb4_ip_express,
        spin_us,
        ccd_cores,
    } = opts;
    anyhow::ensure!(
        node <= 1,
        "zero-config mode supports nodes 0 and 1; pass --config or --peer <id>=<spec> for larger topologies"
    );
    anyhow::ensure!(epoch > 0, "--epoch must be positive");
    anyhow::ensure!(
        !sqpoll || matches!(backend, Backend::Uring | Backend::EmulatedUring),
        "SQPOLL requires uring backend"
    );
    let timeout = Duration::from_millis(10_000);
    let rx_cap = 64 * 2 + 16;

    let (peer_addr_opt, mode, ep_rdma_dev, iface, role) = if let Some(peer_spec) = peer {
        let (addr, mode, dev, iface, role) =
            parse_zero_config_peer(peer_spec, backend, listen_port, rdma_device)?;
        (Some(addr), mode, dev, iface, role)
    } else {
        (
            None,
            mode_for_backend(backend),
            rdma_device.map(str::to_string),
            None,
            None,
        )
    };

    let ifaces = usb4_ip::discover_interfaces();
    let (local_tx_mbps, local_rx_mbps) = iface_speed_pair(&ifaces, iface.as_deref());
    if peer_addr_opt.is_none() {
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
    }

    let base_caps = LinkCapabilities {
        peer: if node == 0 { 1 } else { 0 },
        speed_mbps: local_tx_mbps,
        rx_speed_mbps: local_rx_mbps,
        controller_group: controller_group(iface.as_deref().unwrap_or("usb4-auto0")),
        transport_kind: TransportKind::Usb4Ip,
        kernel_copies: true,
        fixed_buffers: false,
        sqpoll: false,
        zero_copy_dma: false,
    };

    let is_listener = match role {
        Some(LinkRole::Listen) => true,
        Some(LinkRole::Connect) => false,
        None => node == 0,
    };
    let mut listener_opt = None;
    let mut remote_opt = None;
    let mut local_addr_opt = None;
    let stream0 = if is_listener {
        let is_v6 = peer_addr_opt.as_deref().is_some_and(|p| p.starts_with('['));
        let bind_addr = if is_v6 {
            format!("[::]:{listen_port}")
        } else {
            format!("0.0.0.0:{listen_port}")
        };
        let listener = usb4_ip::bind_listener_for_peer_on_iface(Some(&bind_addr), iface.as_deref())
            .with_context(|| format!("bind USB4-IP listener on {bind_addr}"))?;
        let s = if peer_addr_opt.is_none() {
            usb4_ip::accept_one_or_beacon(
                &listener,
                epoch,
                node,
                listen_port,
                usb4_ip::DEFAULT_DISCOVERY_PORT,
                timeout,
            )
            .context("accept peer TCP or UDP beacon (pass `--peer <host>` to connect directly)")?
        } else {
            usb4_ip::accept_one(&listener, timeout).context("accept peer TCP connection")?
        };
        listener_opt = Some(listener);
        s
    } else {
        let target = if let Some(addr) = peer_addr_opt {
            addr
        } else {
            let (peer_ip, peer_port) = usb4_ip::discover_peer_beacon(
                epoch,
                node,
                listen_port,
                usb4_ip::DEFAULT_DISCOVERY_PORT,
                timeout,
            )
            .context(
                "auto-discover peer over USB4-IP UDP beacon (pass `--peer <host>` to connect directly)",
            )?;
            match peer_ip {
                std::net::IpAddr::V4(v4) => format!("{v4}:{peer_port}"),
                std::net::IpAddr::V6(v6) => format!("[{v6}]:{peer_port}"),
            }
        };
        let (s, remote, local_addr) =
            usb4_ip::connect_tcp_with_addr_on_iface(None, &target, iface.as_deref(), timeout)
                .with_context(|| format!("connect network peer {target}"))?;
        remote_opt = Some(remote);
        local_addr_opt = local_addr;
        s
    };

    let allow_express = usb4_ip_express && threaded && !usb4_ip_uring;
    let negotiated = negotiate_over_tcp_ex(
        stream0,
        mode,
        ep_rdma_dev.as_deref(),
        desired_lanes,
        allow_express,
        base_caps,
        rx_cap,
        timeout,
    )?;

    let pin_for = |idx: usize| -> Option<usize> {
        (ccd_cores.len() > 1).then(|| ccd_cores[1 + (idx % (ccd_cores.len() - 1))])
    };

    match negotiated {
        NegotiatedTransport::Rdma(link) => {
            let caps = link.capabilities();
            let speeds = if node == 0 {
                (caps.tx_speed_mbps(), caps.effective_rx_speed_mbps())
            } else {
                (caps.effective_rx_speed_mbps(), caps.tx_speed_mbps())
            };
            let mut transport: Box<dyn StreamTransport> = link;
            if threaded {
                transport = Box::new(
                    usb4_stream_hal::threaded::ThreadedLink::spawn(transport, spin_us)?
                        .with_receive_capacity(rx_cap),
                );
            }
            let cluster = synthesize_two_node_cluster_with_speeds(epoch, &[speeds])?;
            Ok((cluster, vec![transport]))
        }
        NegotiatedTransport::Usb4Ip {
            stream,
            caps,
            agreed_lanes,
            express,
        } => {
            let expected_ip = stream.peer_addr().ok().map(|a| a.ip());
            let mut streams = Vec::with_capacity(agreed_lanes);
            streams.push(stream);
            let mut express_streams: Vec<Option<std::net::TcpStream>> =
                (0..agreed_lanes).map(|_| None).collect();
            if agreed_lanes > 1 || express {
                let lane_set = if let Some(listener) = listener_opt.as_ref() {
                    usb4_ip::accept_tcp_lanes(
                        listener,
                        expected_ip,
                        epoch,
                        agreed_lanes,
                        express,
                        timeout,
                    )
                    .context("accept USB4-IP sub-lanes")?
                } else {
                    usb4_ip::connect_tcp_lanes_on_iface(
                        remote_opt.expect("connector remote addr"),
                        local_addr_opt,
                        iface.as_deref(),
                        epoch,
                        agreed_lanes,
                        express,
                        timeout,
                    )
                    .context("connect USB4-IP sub-lanes")?
                };
                streams.extend(lane_set.extra_bulk);
                express_streams = lane_set.express;
            }
            let rt = LinkRuntime {
                backend,
                sqpoll,
                threaded,
                usb4_ip_uring,
                spin_us,
                rx_cap,
            };
            let mut out = Vec::with_capacity(streams.len());
            for (idx, (s, ctrl)) in streams.into_iter().zip(express_streams).enumerate() {
                out.push(wrap_usb4_ip_stream(s, ctrl, caps, rt, pin_for(idx))?);
            }
            let speeds = if node == 0 {
                (caps.tx_speed_mbps(), caps.effective_rx_speed_mbps())
            } else {
                (caps.effective_rx_speed_mbps(), caps.tx_speed_mbps())
            };
            let cluster =
                synthesize_two_node_cluster_with_speeds(epoch, &vec![speeds; agreed_lanes])?;
            Ok((cluster, out))
        }
    }
}

/// Establish arbitrary multi-peer links from repeated `--peer <id>=<spec>` entries,
/// converge the global topology via `U4LS`/`U4LC`/`U4LA`, and then wrap links in workers.
pub(super) fn open_multi_peer_network_cluster(
    opts: MultiPeerNetOpts<'_>,
) -> anyhow::Result<(Cluster, Vec<Box<dyn StreamTransport>>)> {
    let MultiPeerNetOpts {
        node,
        backend,
        peer_specs,
        listen_port,
        rdma_device,
        epoch,
        routing,
        expect_nodes,
        emulated_dir,
        sqpoll,
        threaded,
        usb4_ip_uring,
        spin_us,
        ccd_cores,
    } = opts;
    anyhow::ensure!(epoch > 0, "--epoch must be positive");
    anyhow::ensure!(
        !sqpoll || matches!(backend, Backend::Uring | Backend::EmulatedUring),
        "SQPOLL requires uring backend"
    );
    let timeout = Duration::from_millis(10_000);
    let rx_cap = 64 * 4 + 16;
    let ifaces = usb4_ip::discover_interfaces();
    let parsed: Vec<(u32, LocalEndpoint)> = peer_specs
        .iter()
        .map(|s| parse_multi_peer_spec(s, node, listen_port, backend, rdma_device))
        .collect::<anyhow::Result<_>>()?;
    anyhow::ensure!(!parsed.is_empty(), "at least one --peer entry is required");

    let sysfs = Path::new("/sys/bus/thunderbolt/devices");
    let opened: Vec<(LocalLinkInfo, Box<dyn StreamTransport>, bool)> =
        std::thread::scope(|scope| {
            let handles: Vec<_> = parsed
                .iter()
                .map(|(peer_id, ep)| {
                    let peer_id = *peer_id;
                    let ep = ep.clone();
                    let ifaces_ref = &ifaces;
                    scope.spawn(
                        move || -> anyhow::Result<(LocalLinkInfo, Box<dyn StreamTransport>, bool)> {
                            anyhow::ensure!(
                                !lifecycle::stopping(),
                                "interrupted while opening multi-peer link"
                            );
                            match ep.target {
                                LocalTarget::Emu(link_id) => {
                                    let dir = emulated_dir.ok_or_else(|| {
                                        anyhow::anyhow!(
                                            "--emulated-dir is required for emu:// peer specs"
                                        )
                                    })?;
                                    std::fs::create_dir_all(dir)?;
                                    let path = dir.join(format!("link-{link_id}.sock"));
                                    let stream = usb4_sim::unix::open(
                                        &path,
                                        node < peer_id,
                                        timeout,
                                    )?;
                                    let caps = LinkCapabilities {
                                        peer: peer_id,
                                        speed_mbps: 40_000,
                                        rx_speed_mbps: 40_000,
                                        controller_group: controller_group(&ep.controller),
                                        transport_kind: TransportKind::Emulated,
                                        kernel_copies: false,
                                        fixed_buffers: false,
                                        sqpoll: false,
                                        zero_copy_dma: false,
                                    };
                                    let file = usb4_stream_hal::stream::ReadyFile::from_file(
                                        std::fs::File::from(std::os::fd::OwnedFd::from(stream)),
                                    )?;
                                    let raw = file.as_raw_fd();
                                    let link: Box<dyn StreamTransport> = Box::new(
                                        StreamLink::new(Box::new(file), caps)
                                            .with_raw_fd(raw)
                                            .with_tx_capacity(64)
                                            .with_receive_capacity(rx_cap),
                                    );
                                    let info = LocalLinkInfo {
                                        peer: peer_id,
                                        controller: ep.controller,
                                        tx_speed_mbps: caps.tx_speed_mbps(),
                                        rx_speed_mbps: caps.effective_rx_speed_mbps(),
                                        transport_kind: caps.transport_kind,
                                        endpoint_label: format!("emu://{link_id}"),
                                    };
                                    Ok((info, link, false))
                                }
                                LocalTarget::ConfigFs(ep_path) => {
                                    let (tx_mbps, rx_mbps) =
                                        configfs::endpoint_negotiated_speeds_mbps(&ep_path, sysfs)
                                            .unwrap_or((40_000, 40_000));
                                    let eff_backend = if matches!(backend, Backend::Auto) {
                                        pick_usb4_backend(&ep_path)
                                    } else {
                                        backend
                                    };
                                    // Use thread-portable readiness StreamLink during U4LS discovery:
                                    // UringLink enables IORING_SETUP_SINGLE_ISSUER, which rejects
                                    // entering the ring on the subsequent ThreadedLink worker thread.
                                    let disc_backend = if matches!(eff_backend, Backend::Uring) {
                                        Backend::Usb4
                                    } else {
                                        eff_backend
                                    };
                                    let caps = LinkCapabilities {
                                        peer: peer_id,
                                        speed_mbps: tx_mbps,
                                        rx_speed_mbps: rx_mbps,
                                        controller_group: controller_group(&ep.controller),
                                        transport_kind: TransportKind::Usb4Stream,
                                        kernel_copies: true,
                                        fixed_buffers: false,
                                        sqpoll: false,
                                        zero_copy_dma: false,
                                    };
                                    let raw_rt = LinkRuntime {
                                        backend: disc_backend,
                                        sqpoll: false,
                                        threaded: false,
                                        usb4_ip_uring: false,
                                        spin_us,
                                        rx_cap,
                                    };
                                    let link = open_native_link(
                                        &ep_path.to_string_lossy(),
                                        caps,
                                        raw_rt,
                                        None,
                                    )?;
                                    let info = LocalLinkInfo {
                                        peer: peer_id,
                                        controller: ep.controller,
                                        tx_speed_mbps: tx_mbps,
                                        rx_speed_mbps: rx_mbps,
                                        transport_kind: TransportKind::Usb4Stream,
                                        endpoint_label: ep_path.display().to_string(),
                                    };
                                    Ok((info, link, threaded))
                                }
                                LocalTarget::Network {
                                    bind,
                                    peer: remote_peer,
                                    mode,
                                    rdma_dev,
                                    iface,
                                    role,
                                } => {
                                    let (tx_mbps, rx_mbps) =
                                        iface_speed_pair(ifaces_ref, iface.as_deref());
                                    let base_caps = LinkCapabilities {
                                        peer: peer_id,
                                        speed_mbps: tx_mbps,
                                        rx_speed_mbps: rx_mbps,
                                        controller_group: controller_group(&ep.controller),
                                        transport_kind: TransportKind::Usb4Ip,
                                        kernel_copies: true,
                                        fixed_buffers: false,
                                        sqpoll: false,
                                        zero_copy_dma: false,
                                    };
                                    let is_listen = match role {
                                        Some(LinkRole::Listen) => true,
                                        Some(LinkRole::Connect) => false,
                                        None => remote_peer.is_none(),
                                    };
                                    let stream = usb4_ip::connect_tcp_peer_on_iface(
                                        bind.as_deref(),
                                        remote_peer.as_deref(),
                                        iface.as_deref(),
                                        is_listen,
                                        timeout,
                                    )
                                    .with_context(|| {
                                        format!("connect multi-peer link to node {peer_id}")
                                    })?;
                                    // Keep raw RdmaVerbsLink / StreamLink unwrapped until U4LS finishes.
                                    let negotiated = negotiate_over_tcp_ex(
                                        stream,
                                        mode,
                                        rdma_dev.as_deref(),
                                        1,
                                        false,
                                        base_caps,
                                        rx_cap,
                                        timeout,
                                    )?;
                                    match negotiated {
                                        NegotiatedTransport::Rdma(link) => {
                                            let caps = link.capabilities();
                                            let info = LocalLinkInfo {
                                                peer: peer_id,
                                                controller: ep.controller,
                                                tx_speed_mbps: caps.tx_speed_mbps(),
                                                rx_speed_mbps: caps.effective_rx_speed_mbps(),
                                                transport_kind: caps.transport_kind,
                                                endpoint_label: format!("rdma://peer-{peer_id}"),
                                            };
                                            Ok((info, link, threaded))
                                        }
                                        NegotiatedTransport::Usb4Ip { stream, caps, .. } => {
                                            let link: Box<dyn StreamTransport> = Box::new(
                                                usb4_ip::open_link(stream, caps, rx_cap)?,
                                            );
                                            let info = LocalLinkInfo {
                                                peer: peer_id,
                                                controller: ep.controller,
                                                tx_speed_mbps: caps.tx_speed_mbps(),
                                                rx_speed_mbps: caps.effective_rx_speed_mbps(),
                                                transport_kind: caps.transport_kind,
                                                endpoint_label: format!(
                                                    "usb4-ip://peer-{peer_id}"
                                                ),
                                            };
                                            let _ = usb4_ip_uring;
                                            Ok((info, link, threaded))
                                        }
                                    }
                                }
                            }
                        },
                    )
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("link open thread panicked"))
                .collect::<anyhow::Result<Vec<_>>>()
        })?;

    let mut local_links = Vec::with_capacity(opened.len());
    let mut transports = Vec::with_capacity(opened.len());
    let mut should_wrap = Vec::with_capacity(opened.len());
    for (info, t, wrap) in opened {
        local_links.push(info);
        transports.push(t);
        should_wrap.push(wrap);
    }

    let disc_cfg = DiscoveryConfig {
        node,
        node_name: format!("node{node}"),
        epoch,
        queue_depth: 64,
        timeout_ms: 10_000,
        routing,
        expect_nodes,
    };
    let cluster = converge_topology(&disc_cfg, &local_links, &mut transports)
        .context("converge multi-peer topology via U4LS discovery")?;

    let mut wrapped = Vec::with_capacity(transports.len());
    for (idx, (t, wrap)) in transports.into_iter().zip(should_wrap).enumerate() {
        if wrap {
            let _ = ccd_cores.get(idx);
            wrapped.push(Box::new(
                usb4_stream_hal::threaded::ThreadedLink::spawn(t, spin_us)?
                    .with_receive_capacity(rx_cap),
            ) as Box<dyn StreamTransport>);
        } else {
            wrapped.push(t);
        }
    }
    Ok((cluster, wrapped))
}

fn controller_group(controller: &str) -> u64 {
    let d = Sha256::digest(controller.as_bytes());
    u64::from_le_bytes([d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7]])
}

fn network_remote_addr(cfg_remote_ep: &str, link_id: &str) -> anyhow::Result<String> {
    match parse_endpoint(cfg_remote_ep)? {
        EndpointSpec::Auto { addr, .. }
        | EndpointSpec::Rdma { addr, .. }
        | EndpointSpec::Usb4Ip { addr, .. } => Ok(addr),
        EndpointSpec::Usb4Stream(_) => {
            anyhow::bail!("cannot mix ConfigFS and network URI on link {link_id}")
        }
    }
}

fn base_link_id(id: &str) -> &str {
    id.split_once('#').map_or(id, |(base, _)| base)
}

struct BaseLinkGroup<'a> {
    entries: Vec<(usize, &'a Link)>,
    local_eps: Vec<Option<LocalEndpoint>>,
}

pub(super) fn open_links(opts: LinkOpts<'_>) -> anyhow::Result<Vec<Box<dyn StreamTransport>>> {
    let LinkOpts {
        cluster: c,
        node,
        backend,
        effective_backend,
        dir,
        local_endpoints,
        rdma_device,
        sqpoll,
        threaded_opt,
        default_threaded,
        usb4_ip_uring,
        usb4_ip_express,
        spin_us,
        rx_cap,
        ccd_cores,
    } = opts;
    c.node(node)?;
    anyhow::ensure!(
        !sqpoll || matches!(effective_backend, Backend::Uring | Backend::EmulatedUring),
        "SQPOLL requires uring backend"
    );
    let rt = LinkRuntime {
        backend,
        sqpoll,
        threaded: threaded_opt.unwrap_or(default_threaded),
        usb4_ip_uring,
        spin_us,
        rx_cap,
    };
    let sysfs = Path::new("/sys/bus/thunderbolt/devices");

    // Collect local links in exact cluster order and group expanded sub-lanes by (base_id, peer).
    let mut groups: Vec<BaseLinkGroup<'_>> = Vec::new();
    let mut group_map: std::collections::BTreeMap<(String, u32), usize> =
        std::collections::BTreeMap::new();
    let mut total_local = 0usize;
    let mut local_idx = 0usize;
    for l in &c.links {
        let peer = if l.a == node {
            l.b
        } else if l.b == node {
            l.a
        } else {
            continue;
        };
        let ep_opt = if let Some(eps) = local_endpoints {
            let ep = eps
                .get(local_idx)
                .ok_or_else(|| anyhow::anyhow!("local endpoint count mismatch"))?;
            local_idx += 1;
            Some(ep.clone())
        } else {
            None
        };
        let out_pos = total_local;
        total_local += 1;
        let key = (base_link_id(&l.id).to_string(), peer);
        let g_idx = *group_map.entry(key).or_insert_with(|| {
            let idx = groups.len();
            groups.push(BaseLinkGroup {
                entries: Vec::new(),
                local_eps: Vec::new(),
            });
            idx
        });
        groups[g_idx].entries.push((out_pos, l));
        groups[g_idx].local_eps.push(ep_opt);
    }

    // Open all base link groups concurrently and reassemble in exact `c.links` order.
    let opened_groups: Vec<Vec<(usize, Box<dyn StreamTransport>)>> = std::thread::scope(|scope| {
        let handles: Vec<_> = groups
            .into_iter()
            .enumerate()
            .map(|(g_idx, group)| {
                scope.spawn(
                    move || -> anyhow::Result<Vec<(usize, Box<dyn StreamTransport>)>> {
                        anyhow::ensure!(!lifecycle::stopping(), "interrupted while opening links");
                        open_base_link_group(
                            c,
                            node,
                            g_idx,
                            group,
                            dir,
                            rdma_device,
                            rt,
                            threaded_opt,
                            usb4_ip_express,
                            ccd_cores,
                            sysfs,
                        )
                    },
                )
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("link open thread panicked"))
            .collect::<anyhow::Result<Vec<_>>>()
    })?;

    let mut slots: Vec<Option<Box<dyn StreamTransport>>> = (0..total_local).map(|_| None).collect();
    for g in opened_groups {
        for (pos, link) in g {
            slots[pos] = Some(link);
        }
    }
    slots
        .into_iter()
        .map(|s| s.ok_or_else(|| anyhow::anyhow!("missing opened link")))
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn open_base_link_group(
    c: &Cluster,
    node: u32,
    group_idx: usize,
    group: BaseLinkGroup<'_>,
    dir: Option<&Path>,
    rdma_device: Option<&str>,
    rt: LinkRuntime,
    threaded_opt: Option<bool>,
    usb4_ip_express: bool,
    ccd_cores: &[usize],
    sysfs: &Path,
) -> anyhow::Result<Vec<(usize, Box<dyn StreamTransport>)>> {
    let first = group.entries[0].1;
    let (peer, cfg_local_ep, cfg_remote_ep, cfg_controller, default_is_listener) =
        if first.a == node {
            (
                first.b,
                &first.endpoint_a,
                &first.endpoint_b,
                &first.controller_a,
                true,
            )
        } else {
            (
                first.a,
                &first.endpoint_b,
                &first.endpoint_a,
                &first.controller_b,
                false,
            )
        };
    let tx_speed = first.speed_from(node).unwrap_or(first.speed_mbps);
    let rx_speed = first.speed_to(node).unwrap_or(first.speed_mbps);
    let pin_for = |lane: usize| -> Option<usize> {
        (ccd_cores.len() > 1).then(|| ccd_cores[1 + ((group_idx + lane) % (ccd_cores.len() - 1))])
    };

    if matches!(rt.backend, Backend::Emulated | Backend::EmulatedUring) {
        let mut results = Vec::with_capacity(group.entries.len());
        for (pos, l) in group.entries {
            let l_tx = l.speed_from(node).unwrap_or(l.speed_mbps);
            let l_rx = l.speed_to(node).unwrap_or(l.speed_mbps);
            let caps = LinkCapabilities {
                peer,
                speed_mbps: l_tx,
                rx_speed_mbps: l_rx,
                controller_group: controller_group(cfg_controller),
                transport_kind: TransportKind::Emulated,
                kernel_copies: false,
                fixed_buffers: matches!(rt.backend, Backend::Uring | Backend::EmulatedUring),
                sqpoll: rt.sqpoll,
                zero_copy_dma: false,
            };
            results.push((pos, open_emulated_link(c, node, l, dir, caps, rt)?));
        }
        return Ok(results);
    }

    let first_ep = if let Some(ep) = group.local_eps[0].clone() {
        ep
    } else {
        resolve_config_endpoint(
            cfg_local_ep,
            cfg_remote_ep,
            cfg_controller,
            &first.id,
            default_is_listener,
            rt.backend,
            rdma_device,
        )?
    };

    match first_ep.target {
        LocalTarget::Emu(link_id) => {
            anyhow::ensure!(group.entries.len() == 1, "emu:// does not group sub-lanes");
            let mut l_clone = first.clone();
            l_clone.id = link_id;
            let caps = LinkCapabilities {
                peer,
                speed_mbps: tx_speed,
                rx_speed_mbps: rx_speed,
                controller_group: controller_group(&first_ep.controller),
                transport_kind: TransportKind::Emulated,
                kernel_copies: false,
                fixed_buffers: false,
                sqpoll: false,
                zero_copy_dma: false,
            };
            Ok(vec![(
                group.entries[0].0,
                open_emulated_link(c, node, &l_clone, dir, caps, rt)?,
            )])
        }
        LocalTarget::ConfigFs(_) => {
            let mut results = Vec::with_capacity(group.entries.len());
            for (lane, ((pos, l), ep_opt)) in
                group.entries.into_iter().zip(group.local_eps).enumerate()
            {
                let ep = match ep_opt {
                    Some(e) => e,
                    None => {
                        let (loc, rem, ctrl, is_l) = if l.a == node {
                            (&l.endpoint_a, &l.endpoint_b, &l.controller_a, true)
                        } else {
                            (&l.endpoint_b, &l.endpoint_a, &l.controller_b, false)
                        };
                        resolve_config_endpoint(
                            loc,
                            rem,
                            ctrl,
                            &l.id,
                            is_l,
                            rt.backend,
                            rdma_device,
                        )?
                    }
                };
                let LocalTarget::ConfigFs(ep_path) = ep.target else {
                    anyhow::bail!("cannot mix ConfigFS and network sub-lanes on {}", l.id);
                };
                let l_tx = l.speed_from(node).unwrap_or(l.speed_mbps);
                let l_rx = l.speed_to(node).unwrap_or(l.speed_mbps);
                if let Some((sys_tx, sys_rx)) =
                    configfs::endpoint_negotiated_speeds_mbps(&ep_path, sysfs)
                    && (sys_tx != l_tx || sys_rx != l_rx)
                {
                    eprintln!(
                        "usb4-rdma notice: link {} configured tx/rx={l_tx}/{l_rx} Mbps differs from sysfs {sys_tx}/{sys_rx} Mbps; honoring cluster.toml",
                        l.id
                    );
                }
                let eff_backend = if matches!(rt.backend, Backend::Auto) {
                    pick_usb4_backend(&ep_path)
                } else {
                    rt.backend
                };
                let mut eff_rt = rt;
                eff_rt.backend = eff_backend;
                eff_rt.threaded = threaded_opt.unwrap_or_else(|| eff_backend.defaults().2);
                let caps = LinkCapabilities {
                    peer,
                    speed_mbps: l_tx,
                    rx_speed_mbps: l_rx,
                    controller_group: controller_group(&ep.controller),
                    transport_kind: TransportKind::Usb4Stream,
                    kernel_copies: true,
                    fixed_buffers: matches!(eff_backend, Backend::Uring),
                    sqpoll: rt.sqpoll,
                    zero_copy_dma: false,
                };
                let link =
                    open_native_link(&ep_path.to_string_lossy(), caps, eff_rt, pin_for(lane))?;
                results.push((pos, link));
            }
            Ok(results)
        }
        LocalTarget::Network {
            bind,
            peer: remote_peer,
            mode,
            rdma_dev,
            iface,
            role,
        } => {
            let k = group.entries.len();
            let timeout = Duration::from_millis(c.timeout_ms);
            let base_caps = LinkCapabilities {
                peer,
                speed_mbps: tx_speed,
                rx_speed_mbps: rx_speed,
                controller_group: controller_group(&first_ep.controller),
                transport_kind: TransportKind::Usb4Ip,
                kernel_copies: true,
                fixed_buffers: false,
                sqpoll: false,
                zero_copy_dma: false,
            };
            let is_listener = match role {
                Some(LinkRole::Listen) => true,
                Some(LinkRole::Connect) => false,
                None => remote_peer.is_none(),
            };
            let allow_express =
                first.express.unwrap_or(usb4_ip_express) && rt.threaded && !rt.usb4_ip_uring;
            let mut listener_opt = None;
            let mut remote_opt = None;
            let mut local_addr_opt = None;
            let stream0 = if is_listener {
                let listener =
                    usb4_ip::bind_listener_for_peer_on_iface(bind.as_deref(), iface.as_deref())
                        .with_context(|| format!("bind network link {}", first.id))?;
                let s = usb4_ip::accept_one(&listener, timeout)
                    .with_context(|| format!("accept network link {}", first.id))?;
                listener_opt = Some(listener);
                s
            } else {
                let target = remote_peer.as_deref().ok_or_else(|| {
                    anyhow::anyhow!("network connector link {} missing peer address", first.id)
                })?;
                let (s, remote, local_addr) = usb4_ip::connect_tcp_with_addr_on_iface(
                    bind.as_deref(),
                    target,
                    iface.as_deref(),
                    timeout,
                )
                .with_context(|| format!("connect network link {}", first.id))?;
                remote_opt = Some(remote);
                local_addr_opt = local_addr;
                s
            };
            let negotiated = negotiate_over_tcp_ex(
                stream0,
                mode,
                rdma_dev.as_deref(),
                k,
                allow_express,
                base_caps,
                rt.rx_cap,
                timeout,
            )?;
            match negotiated {
                NegotiatedTransport::Rdma(link0) => {
                    let mut out = Vec::with_capacity(k);
                    let mut t0: Box<dyn StreamTransport> = link0;
                    if rt.threaded {
                        t0 = Box::new(
                            usb4_stream_hal::threaded::ThreadedLink::spawn(t0, rt.spin_us)?
                                .with_receive_capacity(rt.rx_cap),
                        );
                    }
                    out.push((group.entries[0].0, t0));
                    for (lane, &(pos, _)) in group.entries.iter().enumerate().take(k).skip(1) {
                        let s = if let Some(listener) = listener_opt.as_ref() {
                            usb4_ip::accept_one(listener, timeout)?
                        } else {
                            let target = remote_peer.as_deref().expect("connector peer");
                            usb4_ip::connect_tcp_with_addr_on_iface(
                                bind.as_deref(),
                                target,
                                iface.as_deref(),
                                timeout,
                            )?
                            .0
                        };
                        let NegotiatedTransport::Rdma(extra) = negotiate_over_tcp_ex(
                            s,
                            NegotiateMode::RdmaOnly,
                            rdma_dev.as_deref(),
                            1,
                            false,
                            base_caps,
                            rt.rx_cap,
                            timeout,
                        )?
                        else {
                            anyhow::bail!(
                                "sub-lane {lane} on {} did not negotiate RDMA consistently",
                                first.id
                            );
                        };
                        let mut te: Box<dyn StreamTransport> = extra;
                        if rt.threaded {
                            te = Box::new(
                                usb4_stream_hal::threaded::ThreadedLink::spawn(te, rt.spin_us)?
                                    .with_receive_capacity(rt.rx_cap),
                            );
                        }
                        out.push((pos, te));
                    }
                    Ok(out)
                }
                NegotiatedTransport::Usb4Ip {
                    stream,
                    caps,
                    agreed_lanes,
                    express,
                } => {
                    anyhow::ensure!(
                        agreed_lanes == k,
                        "link {} expects {k} lanes but peer negotiated {agreed_lanes}",
                        first.id
                    );
                    let expected_ip = stream.peer_addr().ok().map(|a| a.ip());
                    let mut streams = Vec::with_capacity(k);
                    streams.push(stream);
                    let mut express_streams: Vec<Option<std::net::TcpStream>> =
                        (0..k).map(|_| None).collect();
                    if k > 1 || express {
                        let lane_set = if let Some(listener) = listener_opt.as_ref() {
                            usb4_ip::accept_tcp_lanes(
                                listener,
                                expected_ip,
                                c.epoch,
                                k,
                                express,
                                timeout,
                            )
                            .with_context(|| format!("accept sub-lanes for {}", first.id))?
                        } else {
                            usb4_ip::connect_tcp_lanes_on_iface(
                                remote_opt.expect("connector remote addr"),
                                local_addr_opt,
                                iface.as_deref(),
                                c.epoch,
                                k,
                                express,
                                timeout,
                            )
                            .with_context(|| format!("connect sub-lanes for {}", first.id))?
                        };
                        streams.extend(lane_set.extra_bulk);
                        express_streams = lane_set.express;
                    }
                    // Preserve cluster.toml authoritative directional speeds on configured links.
                    let mut auth_caps = caps;
                    auth_caps.speed_mbps = tx_speed;
                    auth_caps.rx_speed_mbps = rx_speed;
                    let mut out = Vec::with_capacity(k);
                    for (lane, ((pos, _), (s, ctrl))) in group
                        .entries
                        .into_iter()
                        .zip(streams.into_iter().zip(express_streams))
                        .enumerate()
                    {
                        out.push((
                            pos,
                            wrap_usb4_ip_stream(s, ctrl, auth_caps, rt, pin_for(lane))?,
                        ));
                    }
                    Ok(out)
                }
            }
        }
    }
}

fn resolve_config_endpoint(
    cfg_local_ep: &str,
    cfg_remote_ep: &str,
    cfg_controller: &str,
    link_id: &str,
    default_is_listener: bool,
    backend: Backend,
    rdma_device: Option<&str>,
) -> anyhow::Result<LocalEndpoint> {
    match parse_endpoint(cfg_local_ep)? {
        EndpointSpec::Usb4Stream(path) => {
            anyhow::ensure!(
                !matches!(backend, Backend::Rdma | Backend::Usb4Ip),
                "ConfigFS endpoint {} on link {link_id} cannot be used with --backend {}",
                path.display(),
                backend.label()
            );
            Ok(LocalEndpoint {
                target: LocalTarget::ConfigFs(path),
                controller: cfg_controller.to_string(),
            })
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
                "network endpoint {addr} on link {link_id} cannot be used with --backend {}",
                backend.label()
            );
            let remote_addr = network_remote_addr(cfg_remote_ep, link_id)?;
            let mode = if matches!(backend, Backend::Rdma | Backend::Usb4Ip) {
                mode_for_backend(backend)
            } else {
                NegotiateMode::Auto
            };
            let is_listen = match role {
                Some(LinkRole::Listen) => true,
                Some(LinkRole::Connect) => false,
                None => default_is_listener,
            };
            let bind = (is_listen || addr != remote_addr).then_some(addr);
            Ok(LocalEndpoint {
                target: LocalTarget::Network {
                    bind,
                    peer: (!is_listen).then_some(remote_addr),
                    mode,
                    rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                    iface,
                    role,
                },
                controller: cfg_controller.to_string(),
            })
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
                    Backend::Usb4 | Backend::Usb4BusyPoll | Backend::Uring | Backend::Usb4Ip
                ),
                "rdma:// endpoint {addr} on link {link_id} cannot be used with --backend {}",
                backend.label()
            );
            let remote_addr = network_remote_addr(cfg_remote_ep, link_id)?;
            let is_listen = match role {
                Some(LinkRole::Listen) => true,
                Some(LinkRole::Connect) => false,
                None => default_is_listener,
            };
            let bind = (is_listen || addr != remote_addr).then_some(addr);
            Ok(LocalEndpoint {
                target: LocalTarget::Network {
                    bind,
                    peer: (!is_listen).then_some(remote_addr),
                    mode: NegotiateMode::RdmaOnly,
                    rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                    iface,
                    role,
                },
                controller: cfg_controller.to_string(),
            })
        }
        EndpointSpec::Usb4Ip { addr, iface, role } => {
            anyhow::ensure!(
                !matches!(
                    backend,
                    Backend::Usb4 | Backend::Usb4BusyPoll | Backend::Uring | Backend::Rdma
                ),
                "usb4-ip:// endpoint {addr} on link {link_id} cannot be used with --backend {}",
                backend.label()
            );
            let remote_addr = network_remote_addr(cfg_remote_ep, link_id)?;
            let is_listen = match role {
                Some(LinkRole::Listen) => true,
                Some(LinkRole::Connect) => false,
                None => default_is_listener,
            };
            let bind = (is_listen || addr != remote_addr).then_some(addr);
            Ok(LocalEndpoint {
                target: LocalTarget::Network {
                    bind,
                    peer: (!is_listen).then_some(remote_addr),
                    mode: NegotiateMode::Usb4IpOnly,
                    rdma_dev: None,
                    iface,
                    role,
                },
                controller: cfg_controller.to_string(),
            })
        }
    }
}

fn open_emulated_link(
    c: &Cluster,
    node: u32,
    l: &Link,
    dir: Option<&Path>,
    caps: LinkCapabilities,
    rt: LinkRuntime,
) -> anyhow::Result<Box<dyn StreamTransport>> {
    let dir = dir
        .ok_or_else(|| anyhow::anyhow!("--emulated-dir is required for software stream testing"))?;
    std::fs::create_dir_all(dir)?;
    anyhow::ensure!(
        !l.id.contains('/') && !l.id.contains(".."),
        "invalid emulated link name"
    );
    let path = dir.join(format!("link-{}.sock", l.id));
    let stream = usb4_sim::unix::open(&path, l.a == node, Duration::from_millis(c.timeout_ms))?;
    if matches!(rt.backend, Backend::EmulatedUring) {
        #[cfg(all(target_os = "linux", feature = "uring"))]
        {
            let file = std::fs::File::from(std::os::fd::OwnedFd::from(stream));
            if rt.threaded {
                return Ok(Box::new(
                    usb4_stream_hal::threaded::ThreadedLink::spawn_uring_pinned(
                        file, caps, rt.spin_us, rt.sqpoll, None,
                    )?
                    .with_receive_capacity(rt.rx_cap),
                ));
            }
            return Ok(Box::new(
                usb4_stream_hal::uring::UringLink::from_file(file, caps, rt.sqpoll)?
                    .with_receive_capacity(rt.rx_cap),
            ));
        }
        #[cfg(not(all(target_os = "linux", feature = "uring")))]
        {
            anyhow::bail!("emulated-uring requires Linux with the uring feature");
        }
    }
    let fd = std::os::fd::OwnedFd::from(stream);
    let file = usb4_stream_hal::stream::ReadyFile::from_file(std::fs::File::from(fd))?;
    let raw = file.as_raw_fd();
    let io: Box<dyn usb4_stream_hal::stream::StreamIo> = Box::new(file);
    let transport: Box<dyn StreamTransport> = Box::new(
        StreamLink::new(io, caps)
            .with_raw_fd(raw)
            .with_tx_capacity(64)
            .with_receive_capacity(rt.rx_cap),
    );
    let transport = if rt.threaded {
        Box::new(
            usb4_stream_hal::threaded::ThreadedLink::spawn(transport, rt.spin_us)?
                .with_receive_capacity(rt.rx_cap),
        ) as Box<dyn StreamTransport>
    } else {
        transport
    };
    Ok(transport)
}

fn open_native_link(
    endpoint: &str,
    caps: LinkCapabilities,
    rt: LinkRuntime,
    pin_core: Option<usize>,
) -> anyhow::Result<Box<dyn StreamTransport>> {
    let device = native_device(Path::new(endpoint), Path::new("/dev"), rt.backend)?;
    if matches!(rt.backend, Backend::Uring) {
        #[cfg(all(target_os = "linux", feature = "uring"))]
        {
            if rt.threaded {
                let file = usb4_stream_hal::stream::open_device(&device)
                    .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
                return Ok(Box::new(
                    usb4_stream_hal::threaded::ThreadedLink::spawn_uring_pinned(
                        file, caps, rt.spin_us, rt.sqpoll, pin_core,
                    )?
                    .with_receive_capacity(rt.rx_cap),
                ));
            }
            let link = usb4_stream_hal::uring::UringLink::open(&device, caps, rt.sqpoll)
                .with_context(|| {
                    format!("open USB4STREAM device {} with io_uring", device.display())
                })?;
            Ok(Box::new(link.with_receive_capacity(rt.rx_cap)))
        }
        #[cfg(not(all(target_os = "linux", feature = "uring")))]
        {
            anyhow::bail!("uring backend requires Linux with the uring feature");
        }
    } else if rt.threaded {
        let file = usb4_stream_hal::stream::open_device(&device)
            .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
        let poll_ready = matches!(rt.backend, Backend::Usb4);
        Ok(Box::new(
            usb4_stream_hal::threaded::ThreadedLink::spawn_stream_pinned(
                file, caps, rt.spin_us, poll_ready, pin_core,
            )?
            .with_receive_capacity(rt.rx_cap),
        ))
    } else {
        let link = if matches!(rt.backend, Backend::Usb4BusyPoll) {
            let file = usb4_stream_hal::stream::open_device(&device)
                .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
            StreamLink::new(Box::new(file), caps)
        } else {
            let file = usb4_stream_hal::stream::ReadyFile::open(&device)
                .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
            let fd = file.as_raw_fd();
            StreamLink::new(Box::new(file), caps).with_raw_fd(fd)
        };
        Ok(Box::new(
            link.with_tx_capacity(64).with_receive_capacity(rt.rx_cap),
        ))
    }
}

pub(super) fn native_device(
    endpoint: &Path,
    dev: &Path,
    backend: Backend,
) -> anyhow::Result<PathBuf> {
    let metadata = endpoint
        .metadata()
        .with_context(|| format!("inspect USB4STREAM endpoint {}", endpoint.display()))?;
    anyhow::ensure!(
        metadata.is_dir(),
        "native USB4 backends require a ConfigFS endpoint directory for profile readback: {}",
        endpoint.display()
    );
    if matches!(backend, Backend::Uring) {
        let path = endpoint.join("throttling");
        let throttling = std::fs::read_to_string(&path)
            .with_context(|| format!("read USB4STREAM moderation from {}", path.display()))?;
        anyhow::ensure!(
            throttling.trim() == "0",
            "io_uring backend requires zero ConfigFS moderation at {}",
            path.display()
        );
    }
    configfs::map_device_with_busy_poll(endpoint, dev, matches!(backend, Backend::Usb4BusyPoll))
        .with_context(|| format!("resolve the USB4STREAM device for {}", endpoint.display()))
}
