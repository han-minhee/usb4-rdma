use super::super::Backend;
use super::super::cluster::{LocalEndpoint, LocalTarget, parse_multi_peer_spec, pick_usb4_backend};
use super::open::open_native_link;
use super::zero_config::iface_speed_pair;
use super::{LinkRuntime, controller_group};
use anyhow::Context;
use std::{path::Path, time::Duration};
use usb4_rdma_core::{
    config::{Cluster, RoutingPolicy},
    discovery::{DiscoveryConfig, LocalLinkInfo, converge_topology},
};
#[cfg(unix)]
use usb4_rdma_ctl::lifecycle;
use usb4_stream_hal::auto::{LinkRole, NegotiatedTransport, negotiate_over_tcp_ex};
use usb4_stream_hal::{
    LinkCapabilities, StreamTransport, TransportKind, configfs, stream::StreamLink, usb4_ip,
};

pub(crate) struct MultiPeerNetOpts<'a> {
    pub(crate) node: u32,
    pub(crate) backend: Backend,
    pub(crate) peer_specs: &'a [String],
    pub(crate) listen_port: u16,
    pub(crate) rdma_device: Option<&'a str>,
    pub(crate) epoch: u64,
    pub(crate) routing: RoutingPolicy,
    pub(crate) expect_nodes: Option<usize>,
    pub(crate) emulated_dir: Option<&'a Path>,
    pub(crate) sqpoll: bool,
    pub(crate) threaded: bool,
    pub(crate) usb4_ip_uring: bool,
    pub(crate) spin_us: u64,
    pub(crate) ccd_cores: &'a [usize],
}

/// Establish arbitrary multi-peer links from repeated `--peer <id>=<spec>` entries,
/// converge the global topology via `U4LS`/`U4LC`/`U4LA`, and then wrap links in workers.
pub(crate) fn open_multi_peer_network_cluster(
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
