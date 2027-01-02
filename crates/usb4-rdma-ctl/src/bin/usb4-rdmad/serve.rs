use super::cli::{Backend, ServeOpts, resolve_backend};
use super::cluster::{self, ClusterOpts, resolve_effective_backend, resolve_serve_cluster};
use super::links::{self, LinkOpts, open_links};
use std::time::Duration;
use usb4_rdma_core::Service;
use usb4_rdma_ctl::common::resolve_socket;
#[cfg(unix)]
use usb4_rdma_ctl::lifecycle;

pub(super) fn cmd_serve(opts: ServeOpts<'_>) -> anyhow::Result<()> {
    use anyhow::Context;
    let ServeOpts {
        config,
        node,
        socket,
        backend,
        emulated_dir,
        endpoints,
        peers,
        routing,
        expect_nodes,
        listen_port,
        rdma_device,
        epoch,
        configfs,
        max_mr_bytes,
        sqpoll,
        spin_us,
        checksum,
        cpu_dma_latency_us,
        allow_cstates,
        oob_iface,
        oob_subnet,
        oob_mtu,
        oob_no_configure,
        active_probe_us,
        threaded,
        pin_cores,
        streams,
        usb4_ip_uring,
        usb4_ip_express,
        shutdown_fd,
        shutdown_timeout_ms,
    } = opts;
    let socket = resolve_socket(socket);
    let backend = resolve_backend(backend, emulated_dir)?;
    lifecycle::install()?;
    let (default_spin_us, default_probe_us, default_threaded) = backend.defaults();
    let pin_cores = pin_cores.unwrap_or(matches!(
        backend,
        Backend::Auto
            | Backend::Usb4
            | Backend::Usb4BusyPoll
            | Backend::Uring
            | Backend::Rdma
            | Backend::Nd2
            | Backend::Usb4Ip
    ));
    let ccd_cores = if pin_cores {
        usb4_stream_hal::affinity::ccd_physical_cores()
    } else {
        Vec::new()
    };
    let multi_peer_mode = config.is_none()
        && endpoints.is_empty()
        && (peers.len() > 1 || peers.iter().any(|p| cluster::is_indexed_peer_spec(p)));
    let single_peer = if !multi_peer_mode {
        peers.first().map(String::as_str)
    } else {
        None
    };
    let use_zero_config_net = config.is_none()
        && !multi_peer_mode
        && !matches!(backend, Backend::Emulated | Backend::EmulatedUring)
        && endpoints.is_empty()
        && (single_peer.is_some()
            || matches!(backend, Backend::Rdma | Backend::Nd2 | Backend::Usb4Ip)
            || (matches!(backend, Backend::Auto)
                && cluster::discover_configfs_endpoints(configfs)?.is_empty()));
    let (c, effective_backend, spin_us, active_probe_us, links) = if multi_peer_mode {
        let spin_us_eff = spin_us.unwrap_or(default_spin_us);
        let probe_us_eff = active_probe_us.unwrap_or(default_probe_us);
        let (c, links) = links::open_multi_peer_network_cluster(links::MultiPeerNetOpts {
            node,
            backend,
            peer_specs: peers,
            listen_port,
            rdma_device,
            epoch,
            routing,
            expect_nodes,
            emulated_dir,
            sqpoll,
            threaded: threaded.unwrap_or(default_threaded),
            usb4_ip_uring,
            spin_us: spin_us_eff,
            ccd_cores: &ccd_cores,
        })?;
        (c, backend, spin_us_eff, probe_us_eff, links)
    } else if use_zero_config_net {
        let spin_us_eff = spin_us.unwrap_or(default_spin_us);
        let probe_us_eff = active_probe_us.unwrap_or(default_probe_us);
        let desired_lanes = streams.unwrap_or(if matches!(backend, Backend::Rdma) {
            1
        } else {
            2
        });
        let (c, links) = links::open_zero_config_network_cluster(links::ZeroConfigNetOpts {
            node,
            backend,
            peer: single_peer,
            listen_port,
            rdma_device,
            epoch,
            desired_lanes,
            sqpoll,
            threaded: threaded.unwrap_or(default_threaded),
            usb4_ip_uring,
            usb4_ip_express,
            spin_us: spin_us_eff,
            ccd_cores: &ccd_cores,
        })?;
        (c, backend, spin_us_eff, probe_us_eff, links)
    } else {
        let (c_raw, local_endpoints) = resolve_serve_cluster(ClusterOpts {
            config,
            node,
            backend,
            endpoints,
            peer: single_peer,
            listen_port,
            rdma_device,
            epoch,
            configfs,
        })?;
        let c = c_raw.expand_lanes()?;
        let effective_backend =
            resolve_effective_backend(backend, &c, node, local_endpoints.as_deref());
        let (eff_spin_default, eff_probe_default, eff_threaded_default) =
            effective_backend.defaults();
        let spin_us_eff = spin_us.unwrap_or(eff_spin_default);
        let probe_us_eff = active_probe_us.unwrap_or(eff_probe_default);
        anyhow::ensure!(!lifecycle::stopping(), "interrupted during startup");
        let vc_count = usb4_rdma_core::Routes::new(&c)?.vc_count();
        let rx_cap = c.queue_depth * vc_count.max(2) + 16;
        let links = open_links(LinkOpts {
            cluster: &c,
            node,
            backend,
            effective_backend,
            dir: emulated_dir,
            local_endpoints: local_endpoints.as_deref(),
            rdma_device,
            sqpoll,
            threaded_opt: threaded,
            default_threaded: eff_threaded_default,
            usb4_ip_uring,
            usb4_ip_express,
            spin_us: spin_us_eff,
            rx_cap,
            ccd_cores: &ccd_cores,
        })?;
        (c, effective_backend, spin_us_eff, probe_us_eff, links)
    };
    let stop_barrier = shutdown_fd
        .map(|fd| {
            let barrier = lifecycle::ShutdownBarrier::from_inherited_fd(
                fd,
                node,
                c.epoch,
                c.digest(),
                Duration::from_millis(shutdown_timeout_ms.unwrap_or(5_000)),
            )?;
            // Close the original inherited descriptor now that ShutdownBarrier owns a CLOEXEC dup.
            // SAFETY: `fd >= 3` was validated by `from_inherited_fd` and is no longer referenced.
            unsafe {
                let _ = libc::close(fd);
            }
            Ok::<_, std::io::Error>(barrier)
        })
        .transpose()?;
    if pin_cores {
        if let Some(&core0) = ccd_cores.first() {
            usb4_stream_hal::affinity::pin_current_thread(core0);
        } else {
            usb4_stream_hal::affinity::promote_realtime_qos();
        }
    }
    for (idx, link) in links.iter().enumerate() {
        let caps = link.capabilities();
        eprintln!(
            "usb4-rdma link[{idx}] peer={} transport={} tx_mbps={} rx_mbps={}",
            caps.peer,
            caps.transport_kind.label(),
            caps.tx_speed_mbps(),
            caps.effective_rx_speed_mbps()
        );
    }
    let effective_dma_latency = if allow_cstates {
        None
    } else {
        cpu_dma_latency_us
            .or_else(|| matches!(effective_backend, Backend::Usb4BusyPoll).then_some(0))
    };
    let _dma_latency_guard = if let Some(us) = effective_dma_latency {
        match usb4_stream_hal::power::CpuDmaLatencyGuard::acquire(us) {
            Ok(guard) => Some(guard),
            Err(err) => {
                eprintln!(
                    "usb4-rdma notice: unable to lock /dev/cpu_dma_latency={us}us ({err}); continuing"
                );
                None
            }
        }
    } else {
        None
    };
    let (oob_cfg, oob_label) = if let Some(ref iface) = oob_iface {
        let prefix = usb4_rdma_core::OobConfig::parse_subnet(&oob_subnet)?;
        let peers = c
            .nodes
            .iter()
            .filter(|n| n.id != node)
            .map(|n| n.id)
            .collect();
        let tun = usb4_rdma_core::TunDevice::open(iface)
            .with_context(|| format!("open TUN interface {iface} for OOB bootstrap"))?;
        let label = if oob_no_configure {
            iface.clone()
        } else {
            match tun.configure_ipv4(prefix, node, oob_mtu) {
                Ok([a, b, c, d]) => format!("{iface}({a}.{b}.{c}.{d}/24,mtu={oob_mtu})"),
                Err(usb4_rdma_core::Error::Io(err))
                    if matches!(err.raw_os_error(), Some(libc::EPERM | libc::EACCES)) =>
                {
                    let ip = usb4_rdma_core::oob::node_ipv4(prefix, node)?;
                    eprintln!(
                        "usb4-rdma warning: insufficient privileges to configure {iface} ({err}); configure manually:\n  sudo ip addr add {}.{}.{}.{}/24 dev {iface} && sudo ip link set dev {iface} mtu {oob_mtu} up",
                        ip[0], ip[1], ip[2], ip[3]
                    );
                    format!("{iface}(unconfigured)")
                }
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("configure IPv4 address and MTU on OOB TUN interface {iface}")
                    });
                }
            }
        };
        (
            Some((
                tun,
                usb4_rdma_core::OobConfig {
                    prefix,
                    mtu: usize::from(oob_mtu),
                    local_node: node,
                    peers,
                },
            )),
            label,
        )
    } else {
        (None, "off".into())
    };
    let fabric = usb4_rdma_core::Fabric::new(&c, node, links)?
        .with_active_probe_interval(Duration::from_micros(active_probe_us))
        .with_checksum_mode(checksum.mode());
    let max_hops = fabric.routes.max_hops();
    if max_hops > usb4_rdma_core::USB4_MAX_ROUTERS {
        eprintln!(
            "usb4-rdma notice: cluster route depth {max_hops} exceeds single-domain USB4 hardware limit of {} routers (host-relayed hops across separate domains are supported up to {})",
            usb4_rdma_core::USB4_MAX_ROUTERS,
            usb4_rdma_core::protocol::MAX_HOPS
        );
    }
    let server = usb4_rdma_core::ipc::Server::bind(
        &socket,
        usb4_rdma_core::ipc::Welcome {
            node,
            epoch: c.epoch,
            digest: c.digest(),
            client: 0,
        },
    )?;
    let dma_lat_label = effective_dma_latency
        .map(|v| format!("{v}us"))
        .unwrap_or_else(|| "off".into());
    eprintln!(
        "usb4-rdma node {node} IPC={} backend={} epoch={} queue_depth={} spin_us={spin_us} active_probe_us={active_probe_us} checksum={} cpu_dma_latency={dma_lat_label} oob={oob_label}",
        socket.display(),
        effective_backend.label(),
        c.epoch,
        c.queue_depth,
        checksum.label(),
    );
    let mut service = Service::with_max_mr_bytes(fabric, server, c.timeout_ms, max_mr_bytes);
    if let Some((tun, cfg)) = oob_cfg {
        service = service.with_oob(Box::new(tun), cfg);
    }
    let report = |failure: usb4_rdma_core::LinkFailure| {
        // open_links supplies the backends in local configuration order.
        let link = c
            .links
            .iter()
            .filter(|link| link.a == node || link.b == node)
            .nth(failure.port)
            .map_or("<unknown>", |link| link.id.as_str());
        eprintln!(
            "usb4-rdma link failure node={node} epoch={} port={} peer={} link={link:?} cause={} local_stop_requested={}",
            c.epoch,
            failure.port,
            failure.peer,
            failure.cause,
            lifecycle::stopping()
        );
    };
    if let Some(barrier) = stop_barrier {
        service.run_with_stop_barrier(
            spin_us,
            lifecycle::stopping,
            report,
            Some(|| barrier.wait().map_err(Into::into)),
        )?;
        return Ok(());
    }
    service.run_with_link_failure_report(spin_us, lifecycle::stopping, report)?;
    Ok(())
}
