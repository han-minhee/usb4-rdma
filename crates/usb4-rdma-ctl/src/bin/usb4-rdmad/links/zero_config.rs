use super::super::Backend;
use super::super::cluster::{mode_for_backend, synthesize_two_node_cluster_with_speeds};
use super::{LinkRuntime, controller_group, wrap_usb4_ip_stream};
use anyhow::Context;
use std::time::Duration;
use usb4_rdma_core::config::Cluster;
use usb4_stream_hal::auto::{
    EndpointSpec, LinkRole, NegotiateMode, NegotiatedTransport, negotiate_over_tcp_ex,
    parse_endpoint,
};
use usb4_stream_hal::{LinkCapabilities, StreamTransport, TransportKind, usb4_ip};

pub(crate) struct ZeroConfigNetOpts<'a> {
    pub(crate) node: u32,
    pub(crate) backend: Backend,
    pub(crate) peer: Option<&'a str>,
    pub(crate) listen_port: u16,
    pub(crate) rdma_device: Option<&'a str>,
    pub(crate) epoch: u64,
    pub(crate) desired_lanes: usize,
    pub(crate) sqpoll: bool,
    pub(crate) threaded: bool,
    pub(crate) usb4_ip_uring: bool,
    pub(crate) usb4_ip_express: bool,
    pub(crate) spin_us: u64,
    pub(crate) ccd_cores: &'a [usize],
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
                !matches!(backend, Backend::Rdma | Backend::Nd2),
                "usb4-ip:// peer cannot be used with --backend {}",
                backend.label()
            );
            Ok((addr, NegotiateMode::Usb4IpOnly, None, iface, role))
        }
        EndpointSpec::Nd2 { addr, iface, role } => {
            anyhow::ensure!(
                !matches!(backend, Backend::Rdma | Backend::Usb4Ip),
                "nd2:// peer cannot be used with --backend {}",
                backend.label()
            );
            Ok((addr, NegotiateMode::Nd2Only, None, iface, role))
        }
    }
}

pub(super) fn iface_speed_pair(
    ifaces: &[usb4_ip::Usb4IpInterface],
    iface_name: Option<&str>,
) -> (u32, u32) {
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
pub(crate) fn open_zero_config_network_cluster(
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
