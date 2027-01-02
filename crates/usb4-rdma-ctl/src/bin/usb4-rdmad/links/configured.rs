use super::super::Backend;
use super::super::cluster::{LocalEndpoint, LocalTarget, mode_for_backend, pick_usb4_backend};
use super::open::{open_emulated_link, open_native_link};
use super::{
    BaseLinkGroup, LinkRuntime, controller_group, network_remote_addr, wrap_usb4_ip_stream,
};
use anyhow::Context;
use std::{path::Path, time::Duration};
use usb4_rdma_core::config::Cluster;
use usb4_stream_hal::auto::{
    EndpointSpec, LinkRole, NegotiateMode, NegotiatedTransport, negotiate_over_tcp_ex,
    parse_endpoint,
};
use usb4_stream_hal::{LinkCapabilities, StreamTransport, TransportKind, configfs, usb4_ip};

#[allow(clippy::too_many_arguments)]
pub(super) fn open_base_link_group(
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
                    Backend::Usb4
                        | Backend::Usb4BusyPoll
                        | Backend::Uring
                        | Backend::Rdma
                        | Backend::Nd2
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
                "nd2:// endpoint {addr} on link {link_id} cannot be used with --backend {}",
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
                    mode: NegotiateMode::Nd2Only,
                    rdma_dev: None,
                    iface,
                    role,
                },
                controller: cfg_controller.to_string(),
            })
        }
    }
}
