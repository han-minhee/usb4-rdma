use super::Backend;
use super::cluster::{
    LocalEndpoint, LocalTarget, mode_for_backend, pick_usb4_backend, synthesize_two_node_cluster,
};
use anyhow::Context;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use usb4_rdma_core::config::Cluster;
#[cfg(unix)]
use usb4_rdma_ctl::lifecycle;
use usb4_stream_hal::auto::{
    EndpointSpec, NegotiateMode, NegotiatedTransport, negotiate_over_tcp_ex, parse_endpoint,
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

fn parse_zero_config_peer(
    peer_spec: &str,
    backend: Backend,
    listen_port: u16,
    rdma_device: Option<&str>,
) -> anyhow::Result<(String, NegotiateMode, Option<String>)> {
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
            ))
        }
        EndpointSpec::Auto { addr, rdma_dev } => {
            let mode = if matches!(backend, Backend::Rdma | Backend::Usb4Ip) {
                mode_for_backend(backend)
            } else {
                NegotiateMode::Auto
            };
            Ok((
                addr,
                mode,
                rdma_dev.or_else(|| rdma_device.map(str::to_string)),
            ))
        }
        EndpointSpec::Rdma { addr, rdma_dev } => {
            anyhow::ensure!(
                !matches!(backend, Backend::Usb4Ip),
                "rdma:// peer cannot be used with --backend usb4-ip"
            );
            Ok((
                addr,
                NegotiateMode::RdmaOnly,
                rdma_dev.or_else(|| rdma_device.map(str::to_string)),
            ))
        }
        EndpointSpec::Usb4Ip { addr } => {
            anyhow::ensure!(
                !matches!(backend, Backend::Rdma),
                "usb4-ip:// peer cannot be used with --backend rdma"
            );
            Ok((addr, NegotiateMode::Usb4IpOnly, None))
        }
    }
}

/// Establish zero-config network links (`auto`, `rdma`, `usb4-ip`), negotiating multi-lane
/// USB4-IP count before synthesizing the symmetric two-node cluster topology.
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
        "zero-config mode supports nodes 0 and 1; pass --config for larger topologies"
    );
    anyhow::ensure!(epoch > 0, "--epoch must be positive");
    anyhow::ensure!(
        !sqpoll || matches!(backend, Backend::Uring | Backend::EmulatedUring),
        "SQPOLL requires uring backend"
    );
    let timeout = Duration::from_millis(10_000);
    let rx_cap = 64 * 2 + 16;

    let (peer_addr_opt, mode, ep_rdma_dev) = if let Some(peer_spec) = peer {
        let (addr, mode, dev) =
            parse_zero_config_peer(peer_spec, backend, listen_port, rdma_device)?;
        (Some(addr), mode, dev)
    } else {
        (
            None,
            mode_for_backend(backend),
            rdma_device.map(str::to_string),
        )
    };

    let ifaces = usb4_ip::discover_interfaces();
    let local_speed_mbps = ifaces
        .iter()
        .filter(|i| i.up && (!i.ipv4.is_empty() || !i.ipv6.is_empty()))
        .map(|i| i.speed_mbps)
        .max()
        .unwrap_or(40_000);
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
        speed_mbps: local_speed_mbps,
        controller_group: controller_group("usb4-auto0"),
        transport_kind: TransportKind::Usb4Ip,
        kernel_copies: true,
        fixed_buffers: false,
        sqpoll: false,
        zero_copy_dma: false,
    };

    let mut listener_opt = None;
    let mut remote_opt = None;
    let mut local_addr_opt = None;
    let stream0 = if node == 0 {
        let is_v6 = peer_addr_opt.as_deref().is_some_and(|p| p.starts_with('['));
        let bind_addr = if is_v6 {
            format!("[::]:{listen_port}")
        } else {
            format!("0.0.0.0:{listen_port}")
        };
        let listener = usb4_ip::bind_listener_for_peer(Some(&bind_addr))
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
        let (s, remote, local_addr) = usb4_ip::connect_tcp_with_addr(None, &target, timeout)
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
            let mut transport: Box<dyn StreamTransport> = link;
            if threaded {
                transport = Box::new(
                    usb4_stream_hal::threaded::ThreadedLink::spawn(transport, spin_us)?
                        .with_receive_capacity(rx_cap),
                );
            }
            let cluster = synthesize_two_node_cluster(epoch, 1)?;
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
                    usb4_ip::connect_tcp_lanes(
                        remote_opt.expect("node 1 remote addr"),
                        local_addr_opt,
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
            let cluster = synthesize_two_node_cluster(epoch, agreed_lanes)?;
            Ok((cluster, out))
        }
    }
}

fn controller_group(controller: &str) -> u64 {
    let d = Sha256::digest(controller.as_bytes());
    u64::from_le_bytes([d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7]])
}

fn network_remote_addr(cfg_remote_ep: &str, link_id: &str) -> anyhow::Result<String> {
    match parse_endpoint(cfg_remote_ep)? {
        EndpointSpec::Auto { addr, .. }
        | EndpointSpec::Rdma { addr, .. }
        | EndpointSpec::Usb4Ip { addr } => Ok(addr),
        EndpointSpec::Usb4Stream(_) => {
            anyhow::bail!("cannot mix ConfigFS and network URI on link {link_id}")
        }
    }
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
    let mut out: Vec<Box<dyn StreamTransport>> = Vec::new();
    let mut local_idx = 0usize;
    for l in &c.links {
        anyhow::ensure!(!lifecycle::stopping(), "interrupted while opening links");
        let (peer, cfg_local_ep, cfg_remote_ep, cfg_controller, is_listener) = if l.a == node {
            (l.b, &l.endpoint_a, &l.endpoint_b, &l.controller_a, true)
        } else if l.b == node {
            (l.a, &l.endpoint_b, &l.endpoint_a, &l.controller_b, false)
        } else {
            continue;
        };
        let emulated = matches!(backend, Backend::Emulated | Backend::EmulatedUring);
        let pin_core =
            (ccd_cores.len() > 1).then(|| ccd_cores[1 + (out.len() % (ccd_cores.len() - 1))]);
        if emulated {
            let caps = LinkCapabilities {
                peer,
                speed_mbps: l.speed_mbps,
                controller_group: controller_group(cfg_controller),
                transport_kind: TransportKind::Emulated,
                kernel_copies: false,
                fixed_buffers: matches!(backend, Backend::Uring | Backend::EmulatedUring),
                sqpoll,
                zero_copy_dma: false,
            };
            out.push(open_emulated_link(c, node, l, dir, caps, rt)?);
            continue;
        }

        let local_ep = if let Some(eps) = local_endpoints {
            let ep = eps
                .get(local_idx)
                .ok_or_else(|| anyhow::anyhow!("local endpoint count mismatch"))?;
            local_idx += 1;
            ep.clone()
        } else {
            match parse_endpoint(cfg_local_ep)? {
                EndpointSpec::Usb4Stream(path) => {
                    anyhow::ensure!(
                        !matches!(backend, Backend::Rdma | Backend::Usb4Ip),
                        "ConfigFS endpoint {} on link {} cannot be used with --backend {}",
                        path.display(),
                        l.id,
                        backend.label()
                    );
                    LocalEndpoint {
                        target: LocalTarget::ConfigFs(path),
                        controller: cfg_controller.clone(),
                    }
                }
                EndpointSpec::Auto { addr, rdma_dev } => {
                    anyhow::ensure!(
                        !matches!(
                            backend,
                            Backend::Usb4 | Backend::Usb4BusyPoll | Backend::Uring
                        ),
                        "network endpoint {addr} on link {} cannot be used with --backend {}",
                        l.id,
                        backend.label()
                    );
                    let remote_addr = network_remote_addr(cfg_remote_ep, &l.id)?;
                    let mode = if matches!(backend, Backend::Rdma | Backend::Usb4Ip) {
                        mode_for_backend(backend)
                    } else {
                        NegotiateMode::Auto
                    };
                    LocalEndpoint {
                        target: LocalTarget::Network {
                            bind: Some(addr),
                            peer: (!is_listener).then_some(remote_addr),
                            mode,
                            rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                        },
                        controller: cfg_controller.clone(),
                    }
                }
                EndpointSpec::Rdma { addr, rdma_dev } => {
                    anyhow::ensure!(
                        !matches!(
                            backend,
                            Backend::Usb4
                                | Backend::Usb4BusyPoll
                                | Backend::Uring
                                | Backend::Usb4Ip
                        ),
                        "rdma:// endpoint {addr} on link {} cannot be used with --backend {}",
                        l.id,
                        backend.label()
                    );
                    let remote_addr = network_remote_addr(cfg_remote_ep, &l.id)?;
                    LocalEndpoint {
                        target: LocalTarget::Network {
                            bind: Some(addr),
                            peer: (!is_listener).then_some(remote_addr),
                            mode: NegotiateMode::RdmaOnly,
                            rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                        },
                        controller: cfg_controller.clone(),
                    }
                }
                EndpointSpec::Usb4Ip { addr } => {
                    anyhow::ensure!(
                        !matches!(
                            backend,
                            Backend::Usb4 | Backend::Usb4BusyPoll | Backend::Uring | Backend::Rdma
                        ),
                        "usb4-ip:// endpoint {addr} on link {} cannot be used with --backend {}",
                        l.id,
                        backend.label()
                    );
                    let remote_addr = network_remote_addr(cfg_remote_ep, &l.id)?;
                    LocalEndpoint {
                        target: LocalTarget::Network {
                            bind: Some(addr),
                            peer: (!is_listener).then_some(remote_addr),
                            mode: NegotiateMode::Usb4IpOnly,
                            rdma_dev: None,
                        },
                        controller: cfg_controller.clone(),
                    }
                }
            }
        };

        let base_caps = LinkCapabilities {
            peer,
            speed_mbps: l.speed_mbps,
            controller_group: controller_group(&local_ep.controller),
            transport_kind: TransportKind::Usb4Stream,
            kernel_copies: true,
            fixed_buffers: matches!(backend, Backend::Uring),
            sqpoll,
            zero_copy_dma: false,
        };
        let link = match local_ep.target {
            LocalTarget::ConfigFs(ep_path) => {
                let eff_backend = if matches!(backend, Backend::Auto) {
                    pick_usb4_backend(&ep_path)
                } else {
                    backend
                };
                let mut eff_rt = rt;
                eff_rt.backend = eff_backend;
                eff_rt.threaded = threaded_opt.unwrap_or_else(|| eff_backend.defaults().2);
                let mut caps = base_caps;
                caps.fixed_buffers = matches!(eff_backend, Backend::Uring);
                let ep_str = ep_path.to_string_lossy();
                open_native_link(c, &ep_str, caps, eff_rt, pin_core)?
            }
            LocalTarget::Network {
                bind,
                peer: remote_peer,
                mode,
                rdma_dev,
            } => {
                let timeout = Duration::from_millis(c.timeout_ms);
                let stream = usb4_ip::connect_tcp_peer(
                    bind.as_deref(),
                    remote_peer.as_deref(),
                    remote_peer.is_none(),
                    timeout,
                )
                .with_context(|| format!("connect network link {}", l.id))?;
                let negotiated = negotiate_over_tcp_ex(
                    stream,
                    mode,
                    rdma_dev.as_deref(),
                    1,
                    false,
                    base_caps,
                    rt.rx_cap,
                    timeout,
                )?;
                match negotiated {
                    NegotiatedTransport::Rdma(link) => {
                        let mut transport: Box<dyn StreamTransport> = link;
                        if rt.threaded {
                            transport = Box::new(
                                usb4_stream_hal::threaded::ThreadedLink::spawn(
                                    transport, rt.spin_us,
                                )?
                                .with_receive_capacity(rt.rx_cap),
                            );
                        }
                        transport
                    }
                    NegotiatedTransport::Usb4Ip { stream, caps, .. } => {
                        wrap_usb4_ip_stream(stream, None, caps, rt, pin_core)?
                    }
                }
            }
        };
        out.push(link);
    }
    Ok(out)
}

fn open_emulated_link(
    c: &Cluster,
    node: u32,
    l: &usb4_rdma_core::config::Link,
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
    _c: &Cluster,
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
