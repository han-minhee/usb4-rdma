mod bench;
mod lifecycle;
mod raw;

#[cfg(target_os = "linux")]
use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use usb4_rdma_core::{Service, config::Cluster};
#[cfg(target_os = "linux")]
use usb4_stream_hal::configfs;
use usb4_stream_hal::{LinkCapabilities, StreamTransport, TransportKind, stream::StreamLink};

#[derive(Parser)]
#[command(
    version,
    about = "Generic USB4 RDMA transport and routed fabric daemon"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum Backend {
    Usb4,
    Usb4BusyPoll,
    Ndv2,
    TbRdma,
    Emulated,
    EmulatedUring,
    Uring,
}

#[derive(Subcommand)]
enum Command {
    #[command(subcommand)]
    Bench(bench::Command),
    Doctor {
        #[arg(long, default_value = "/sys/bus/thunderbolt/devices")]
        sysfs: PathBuf,
        /// Require at least one link with two 20 Gbit/s lanes in each direction.
        #[arg(long)]
        require_40g: bool,
        #[arg(long, default_value = "/sys/kernel/config/thunderbolt/stream")]
        configfs: PathBuf,
    },
    Init {
        #[arg(long)]
        service: String,
        #[arg(long, default_value = "u4rd")]
        name: String,
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        in_hopid: i32,
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        out_hopid: i32,
        #[arg(long, default_value_t = 256)]
        ring_size: u32,
        /// Linux io_uring requires zero moderation.
        #[arg(long, default_value_t = 0)]
        throttling_ns: u32,
        /// Enable kernel ring polling on this endpoint.
        #[arg(long)]
        busy_poll: bool,
        #[arg(long)]
        apply: bool,
        #[arg(long, default_value = "/sys/kernel/config/thunderbolt/stream")]
        configfs: PathBuf,
    },
    Serve {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        node: u32,
        #[arg(long)]
        socket: PathBuf,
        #[cfg_attr(target_os = "linux", arg(long, value_enum, default_value = "uring"))]
        #[cfg_attr(windows, arg(long, value_enum, default_value = "ndv2"))]
        #[cfg_attr(target_os = "macos", arg(long, value_enum, default_value = "tb-rdma"))]
        backend: Backend,
        #[arg(long)]
        emulated_dir: Option<PathBuf>,
        /// Maximum total bytes of daemon-mapped client remote MRs (default 2 GiB).
        #[arg(long, default_value_t = usb4_rdma_core::DEFAULT_MAX_MR_BYTES)]
        max_mr_bytes: usize,
        #[arg(long)]
        sqpoll: bool,
        /// Spin after progress in microseconds (USB4 default 200, busy-poll 500, otherwise 0).
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=10000))]
        spin_us: Option<u64>,
        /// Active probe interval in microseconds (USB4 default 100, busy-poll 50, otherwise 1000).
        #[arg(long, value_parser = clap::value_parser!(u64).range(50..=1000))]
        active_probe_us: Option<u64>,
        /// Run each link on a dedicated I/O and CRC32 worker (default true for USB4 and busy-poll).
        #[arg(long, action = clap::ArgAction::Set)]
        threaded: Option<bool>,
        /// Wait for a coordinated stop on an inherited Unix stream descriptor.
        #[cfg(unix)]
        #[arg(long, value_parser = clap::value_parser!(i32).range(3..))]
        shutdown_fd: Option<i32>,
        /// Time allowed for the entire stop exchange (default 5000 ms).
        #[cfg(unix)]
        #[arg(long, requires = "shutdown_fd", value_parser = clap::value_parser!(u64).range(1..=30000))]
        shutdown_timeout_ms: Option<u64>,
    },
    Monitor {
        #[arg(long)]
        socket: PathBuf,
        /// Include payload counters in local config link order.
        #[arg(long)]
        links: bool,
    },
}

fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Bench(command) => return bench::run(command),
        Command::Doctor {
            sysfs,
            configfs,
            require_40g,
        } => {
            #[cfg(any(windows, target_os = "macos"))]
            {
                let _ = (sysfs, configfs, require_40g);
                #[cfg(windows)]
                let report = usb4_stream_hal::windows_doctor::doctor();
                #[cfg(target_os = "macos")]
                let report = usb4_stream_hal::macos_doctor::doctor();
                println!("{}", serde_json::to_string_pretty(&report)?);
                return Ok(());
            }
            #[cfg(target_os = "linux")]
            {
                let report = configfs::doctor(&sysfs, &configfs)?;
                let two_lane_40g = report.links.iter().any(|link| {
                    link.rx_lanes == Some(2)
                        && link.tx_lanes == Some(2)
                        && link.rx_gbps_per_lane == Some(20.0)
                        && link.tx_gbps_per_lane == Some(20.0)
                });
                let mut value = serde_json::to_value(report)?;
                value["two_lane_40g"] = two_lane_40g.into();
                value["thunderbolt_net"] = serde_json::json!({
                    "module_loaded": Path::new("/sys/module/thunderbolt_net").is_dir(),
                    "driver_registered": Path::new("/sys/bus/thunderbolt/drivers/thunderbolt-net").is_dir(),
                });
                println!("{}", serde_json::to_string_pretty(&value)?);
                anyhow::ensure!(
                    !require_40g || two_lane_40g,
                    "no bidirectional 20 Gbit/s × 2 link observed"
                );
            }
        }
        Command::Init {
            service,
            name,
            in_hopid,
            out_hopid,
            ring_size,
            throttling_ns,
            busy_poll,
            apply,
            configfs,
        } => {
            #[cfg(any(windows, target_os = "macos"))]
            {
                let _ = (
                    service,
                    name,
                    in_hopid,
                    out_hopid,
                    ring_size,
                    throttling_ns,
                    busy_poll,
                    configfs,
                );
                #[cfg(windows)]
                anyhow::ensure!(
                    !apply,
                    "Use the NetworkDirect provider to configure Windows USB4 RDMA."
                );
                #[cfg(target_os = "macos")]
                anyhow::ensure!(
                    !apply,
                    "Enable Thunderbolt RDMA in macOS Recovery with rdma_ctl enable."
                );
                #[cfg(windows)]
                let guidance = serde_json::json!({
                    "platform": "windows",
                    "stack": "microsoft/windows-usb4-rdma (NetworkDirect SPI v2)",
                    "registry": {
                        "path": r"HKLM\SYSTEM\CurrentControlSet\Services\Usb4HostRouter\Parameters",
                        "value": "EnableInterDomainRdma",
                        "type": "REG_DWORD",
                        "data": 1,
                    },
                    "provider": "ndprov_install.exe install ndprov.dll",
                    "endpoint_format": "nd://<ipv4>:<port>",
                });
                #[cfg(target_os = "macos")]
                let guidance = serde_json::json!({
                    "platform": "macos",
                    "reference": "Apple Technical Note TN3205 (macOS 26.2+)",
                    "recovery_command": "rdma_ctl enable",
                    "verify_commands": ["ibv_devices", "ibv_devinfo -v rdma_en2"],
                    "endpoint_format": "rdma_en2@<ipv4>:<port>",
                });
                println!("{}", serde_json::to_string_pretty(&guidance)?);
                return Ok(());
            }
            #[cfg(target_os = "linux")]
            {
                let p = configfs::Provision {
                    service,
                    name,
                    in_hopid,
                    out_hopid,
                    ring_size,
                    throttling_ns,
                };
                p.validate()?;
                if busy_poll {
                    let mut report = serde_json::to_value(&p)?;
                    report["busy_poll"] = true.into();
                    println!("{}", serde_json::to_string_pretty(&report)?);
                } else {
                    println!("{}", serde_json::to_string_pretty(&p)?);
                }
                if apply {
                    println!(
                        "device={}",
                        p.apply_with_busy_poll(&configfs, busy_poll)?.display()
                    );
                } else {
                    println!("preview only; pass --apply to provision host USB4STREAM endpoints");
                }
            }
        }
        Command::Serve {
            config,
            node,
            socket,
            backend,
            emulated_dir,
            max_mr_bytes,
            sqpoll,
            spin_us,
            active_probe_us,
            threaded,
            #[cfg(unix)]
            shutdown_fd,
            #[cfg(unix)]
            shutdown_timeout_ms,
        } => {
            let (default_spin_us, default_probe_us) = match backend {
                Backend::Usb4 => (200, 100),
                Backend::Usb4BusyPoll => (500, 50),
                Backend::Ndv2 | Backend::TbRdma => (200, 100),
                _ => (0, 1000),
            };
            let spin_us = spin_us.unwrap_or(default_spin_us);
            let active_probe_us = active_probe_us.unwrap_or(default_probe_us);
            let threaded =
                threaded.unwrap_or(matches!(backend, Backend::Usb4 | Backend::Usb4BusyPoll));
            lifecycle::install()?;
            let c = Cluster::load(&config)?;
            #[cfg(unix)]
            let stop_barrier = shutdown_fd
                .map(|fd| {
                    lifecycle::ShutdownBarrier::from_inherited_fd(
                        fd,
                        node,
                        c.epoch,
                        c.digest(),
                        Duration::from_millis(shutdown_timeout_ms.unwrap_or(5_000)),
                    )
                })
                .transpose()?;
            let links = open_links(
                &c,
                node,
                backend,
                emulated_dir.as_deref(),
                sqpoll,
                threaded,
                spin_us,
            )?;
            let fabric = usb4_rdma_core::Fabric::new(&c, node, links)?
                .with_active_probe_interval(Duration::from_micros(active_probe_us));
            let server = usb4_rdma_core::ipc::Server::bind(
                &socket,
                usb4_rdma_core::ipc::Welcome {
                    node,
                    epoch: c.epoch,
                    digest: c.digest(),
                    client: 0,
                },
            )?;
            eprintln!(
                "usb4-rdma node {node} IPC={} backend={} epoch={} queue_depth={} spin_us={spin_us} active_probe_us={active_probe_us}",
                socket.display(),
                match backend {
                    Backend::Usb4 => "usb4",
                    Backend::Usb4BusyPoll => "usb4-busy-poll",
                    Backend::Ndv2 => "ndv2",
                    Backend::TbRdma => "tb-rdma",
                    Backend::Emulated => "emulated (software only)",
                    Backend::Uring => "uring",
                    Backend::EmulatedUring => "emulated uring (software only)",
                },
                c.epoch,
                c.queue_depth
            );
            let service = Service::with_max_mr_bytes(fabric, server, c.timeout_ms, max_mr_bytes);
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
            #[cfg(unix)]
            if let Some(barrier) = stop_barrier {
                service.run_with_stop_barrier(
                    spin_us,
                    lifecycle::stopping,
                    report,
                    Some(|| barrier.wait().map_err(Into::into)),
                )?;
            } else {
                service.run_with_link_failure_report(spin_us, lifecycle::stopping, report)?;
            }
            #[cfg(not(unix))]
            service.run_with_link_failure_report(spin_us, lifecycle::stopping, report)?;
        }
        Command::Monitor { socket, links } => {
            let mut c = usb4_rdma_core::ipc::Client::connect(&socket)?;
            let slot = c
                .post(
                    usb4_rdma_core::ipc::Descriptor {
                        op: usb4_rdma_core::ipc::OP_STATS,
                        flags: if links {
                            usb4_rdma_core::ipc::STATS_LINKS
                        } else {
                            0
                        },
                        ..Default::default()
                    },
                    &[],
                )?
                .ok_or_else(|| anyhow::anyhow!("monitor queue full"))?;
            let start = Instant::now();
            while !matches!(
                c.state(slot)?,
                usb4_rdma_core::ipc::COMPLETE | usb4_rdma_core::ipc::FAILED
            ) {
                anyhow::ensure!(
                    start.elapsed() < Duration::from_secs(2),
                    "monitor timed out"
                );
                c.alive()?;
                std::thread::sleep(Duration::from_millis(1));
            }
            let mut link_stats = Vec::new();
            if links && c.state(slot)? == usb4_rdma_core::ipc::COMPLETE {
                let len = c.response(slot)?.length as usize;
                anyhow::ensure!(
                    len > 0
                        && len <= usb4_rdma_core::ipc::WINDOW
                        && len.is_multiple_of(usb4_rdma_core::ipc::LINK_STATS_BYTES),
                    "daemon did not return per-link counters"
                );
                let mut bytes = vec![0; len];
                c.read_completed_stats(slot, &mut bytes)?;
                for link in bytes
                    .as_chunks::<{ usb4_rdma_core::ipc::LINK_STATS_BYTES }>()
                    .0
                {
                    let tx = u64::from_le_bytes(link[..8].try_into()?);
                    let rx = u64::from_le_bytes(link[8..].try_into()?);
                    link_stats.push(serde_json::json!({
                        "submitted_payload_bytes": tx,
                        "received_payload_bytes": rx,
                    }));
                }
            }
            let d = c.finish(slot)?;
            let mut report = serde_json::json!({
                "node": c.welcome.node,
                "epoch": c.welcome.epoch,
                "fabric_ready": d.flags == 1,
                "tx_frames": d.connection,
                "rx_frames": d.request,
                "forwarded_frames": d.listener,
                "submitted_payload_bytes": d.total,
                "received_payload_bytes": d.offset,
                "hardware_acceptance": false,
            });
            if links {
                report["links"] = link_stats.into();
                report["config_digest"] = c
                    .welcome
                    .digest
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
                    .into();
            }
            println!("{report}");
            anyhow::ensure!(d.status == 0 && d.flags == 1, "peer handshakes incomplete");
        }
    }
    Ok(())
}

fn open_links(
    c: &Cluster,
    node: u32,
    backend: Backend,
    dir: Option<&Path>,
    sqpoll: bool,
    threaded: bool,
    spin_us: u64,
) -> anyhow::Result<Vec<Box<dyn StreamTransport>>> {
    c.node(node)?;
    anyhow::ensure!(
        !sqpoll || matches!(backend, Backend::Uring | Backend::EmulatedUring),
        "SQPOLL requires uring backend"
    );
    let mut out: Vec<Box<dyn StreamTransport>> = Vec::new();
    for l in &c.links {
        let (peer, endpoint, peer_endpoint, controller) = if l.a == node {
            (l.b, &l.endpoint_a, &l.endpoint_b, &l.controller_a)
        } else if l.b == node {
            (l.a, &l.endpoint_b, &l.endpoint_a, &l.controller_b)
        } else {
            continue;
        };
        use sha2::{Digest, Sha256};
        let group = u64::from_le_bytes(
            Sha256::digest(controller.as_bytes())[..8]
                .try_into()
                .unwrap(),
        );
        let emulated = matches!(backend, Backend::Emulated | Backend::EmulatedUring);
        let caps = LinkCapabilities {
            peer,
            speed_mbps: l.speed_mbps,
            controller_group: group,
            transport_kind: if emulated {
                TransportKind::Emulated
            } else if matches!(backend, Backend::Ndv2) {
                TransportKind::WindowsNdUsb4
            } else if matches!(backend, Backend::TbRdma) {
                TransportKind::MacOsTbRdma
            } else {
                TransportKind::Usb4Stream
            },
            kernel_copies: !emulated && !matches!(backend, Backend::Ndv2 | Backend::TbRdma),
            fixed_buffers: matches!(backend, Backend::Uring | Backend::EmulatedUring),
            sqpoll,
            zero_copy_dma: matches!(backend, Backend::Ndv2 | Backend::TbRdma),
        };
        if emulated {
            let _ = peer_endpoint;
            let dir = dir.ok_or_else(|| {
                anyhow::anyhow!("--emulated-dir is required for software stream testing")
            })?;
            std::fs::create_dir_all(dir)?;
            anyhow::ensure!(
                !l.id.contains('/') && !l.id.contains(".."),
                "invalid emulated link name"
            );
            let path = dir.join(format!("link-{}.sock", l.id));
            #[cfg(unix)]
            {
                let stream =
                    usb4_sim::unix::open(&path, l.a == node, Duration::from_millis(c.timeout_ms))?;
                let transport: Box<dyn StreamTransport> =
                    if matches!(backend, Backend::EmulatedUring) {
                        #[cfg(all(feature = "uring", target_os = "linux"))]
                        {
                            let fd = std::os::fd::OwnedFd::from(stream);
                            Box::new(
                                usb4_stream_hal::uring::UringLink::from_file(
                                    std::fs::File::from(fd),
                                    caps,
                                    sqpoll,
                                )?
                                .with_receive_capacity(c.queue_depth * 2 + 8),
                            )
                        }
                        #[cfg(not(all(feature = "uring", target_os = "linux")))]
                        {
                            anyhow::bail!("emulated-uring requires the uring feature");
                        }
                    } else {
                        let fd = std::os::fd::OwnedFd::from(stream);
                        let file =
                            usb4_stream_hal::stream::ReadyFile::from_file(std::fs::File::from(fd))?;
                        let raw = file.as_raw_fd();
                        let io: Box<dyn usb4_stream_hal::stream::StreamIo> = Box::new(file);
                        Box::new(
                            StreamLink::new(io, caps)
                                .with_raw_fd(raw)
                                .with_tx_capacity(64)
                                .with_receive_capacity(c.queue_depth * 2 + 8),
                        )
                    };
                #[cfg(target_os = "linux")]
                let transport = if threaded {
                    Box::new(usb4_stream_hal::threaded::ThreadedLink::spawn(
                        transport, spin_us,
                    )?) as Box<dyn StreamTransport>
                } else {
                    transport
                };
                out.push(transport);
            }
            #[cfg(windows)]
            {
                anyhow::ensure!(
                    matches!(backend, Backend::Emulated),
                    "Windows emulated mode only supports --backend emulated"
                );
                let _ = (threaded, spin_us);
                let stream =
                    usb4_sim::tcp::open(&path, l.a == node, Duration::from_millis(c.timeout_ms))?;
                let io: Box<dyn usb4_stream_hal::stream::StreamIo> = Box::new(stream);
                out.push(Box::new(
                    StreamLink::new(io, caps)
                        .with_tx_capacity(64)
                        .with_receive_capacity(c.queue_depth * 2 + 8),
                ));
            }
        } else if matches!(backend, Backend::Ndv2) {
            #[cfg(windows)]
            {
                let _ = (peer_endpoint, threaded, spin_us);
                let local_ep = usb4_stream_hal::ndv2::NdEndpoint::parse(endpoint)?;
                let peer_ep = usb4_stream_hal::ndv2::NdEndpoint::parse(peer_endpoint)?;
                out.push(Box::new(usb4_stream_hal::ndv2::NdLink::connect(
                    &local_ep,
                    &peer_ep,
                    l.a == node,
                    caps,
                    Duration::from_millis(c.timeout_ms),
                    c.queue_depth,
                )?));
            }
            #[cfg(not(windows))]
            {
                let _ = (endpoint, peer_endpoint);
                anyhow::bail!("ndv2 backend is only supported on Windows");
            }
        } else if matches!(backend, Backend::TbRdma) {
            #[cfg(target_os = "macos")]
            {
                let local_ep = usb4_stream_hal::tb_rdma_proto::TbRdmaEndpoint::parse(endpoint)?;
                let peer_ep = usb4_stream_hal::tb_rdma_proto::TbRdmaEndpoint::parse(peer_endpoint)?;
                out.push(Box::new(usb4_stream_hal::tb_rdma::TbRdmaLink::connect(
                    &local_ep,
                    &peer_ep,
                    l.a == node,
                    caps,
                    Duration::from_millis(c.timeout_ms),
                    c.queue_depth,
                )?));
            }
            #[cfg(not(target_os = "macos"))]
            {
                let _ = (endpoint, peer_endpoint);
                anyhow::bail!("tb-rdma requires macOS");
            }
        } else {
            #[cfg(target_os = "linux")]
            {
                let _ = peer_endpoint;
                let device = native_device(Path::new(endpoint), Path::new("/dev"), backend)?;
                if matches!(backend, Backend::Uring) {
                    #[cfg(all(feature = "uring", target_os = "linux"))]
                    {
                        let link = usb4_stream_hal::uring::UringLink::open(&device, caps, sqpoll)
                            .with_context(|| {
                            format!("open USB4STREAM device {} with io_uring", device.display())
                        })?;
                        let mut transport: Box<dyn StreamTransport> =
                            Box::new(link.with_receive_capacity(c.queue_depth * 2 + 8));
                        if threaded {
                            transport = Box::new(usb4_stream_hal::threaded::ThreadedLink::spawn(
                                transport, spin_us,
                            )?);
                        }
                        out.push(transport);
                    }
                    #[cfg(not(all(feature = "uring", target_os = "linux")))]
                    {
                        anyhow::bail!("uring backend requires the uring feature");
                    }
                } else if threaded {
                    let file = usb4_stream_hal::stream::open_device(&device)
                        .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
                    let poll_ready = matches!(backend, Backend::Usb4);
                    out.push(Box::new(
                        usb4_stream_hal::threaded::ThreadedLink::spawn_stream(
                            file, caps, spin_us, poll_ready,
                        )?,
                    ));
                } else {
                    let link = if matches!(backend, Backend::Usb4BusyPoll) {
                        let file =
                            usb4_stream_hal::stream::open_device(&device).with_context(|| {
                                format!("open USB4STREAM device {}", device.display())
                            })?;
                        StreamLink::new(Box::new(file), caps)
                    } else {
                        let file = usb4_stream_hal::stream::ReadyFile::open(&device).with_context(
                            || format!("open USB4STREAM device {}", device.display()),
                        )?;
                        let fd = file.as_raw_fd();
                        StreamLink::new(Box::new(file), caps).with_raw_fd(fd)
                    };
                    out.push(Box::new(
                        link.with_tx_capacity(64)
                            .with_receive_capacity(c.queue_depth * 2 + 8),
                    ));
                }
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (endpoint, peer_endpoint, threaded, spin_us);
                anyhow::bail!("Linux USB4STREAM backends require Linux");
            }
        }
    }
    Ok(out)
}

#[cfg(target_os = "linux")]
fn native_device(endpoint: &Path, dev: &Path, backend: Backend) -> anyhow::Result<PathBuf> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serve_accepts_explicit_readiness_backend_and_keeps_platform_default() {
        let args = [
            "usb4-rdma-ctl",
            "serve",
            "--config",
            "fabric.toml",
            "--node",
            "0",
            "--socket",
            "node.sock",
        ];
        #[cfg(target_os = "linux")]
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::Serve {
                backend: Backend::Uring,
                ..
            }
        ));
        #[cfg(windows)]
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::Serve {
                backend: Backend::Ndv2,
                ..
            }
        ));
        #[cfg(target_os = "macos")]
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::Serve {
                backend: Backend::TbRdma,
                ..
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(args.into_iter().chain(["--backend", "usb4"]))
                .unwrap()
                .command,
            Command::Serve {
                backend: Backend::Usb4,
                ..
            }
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn native_backends_require_matching_configfs_profiles() {
        use std::{
            fs,
            time::{SystemTime, UNIX_EPOCH},
        };
        struct Fixture(PathBuf);
        impl Drop for Fixture {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }

        let endpoint = std::env::temp_dir().join(format!(
            "usb4-ctl-profile-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&endpoint).unwrap();
        let fixture = Fixture(endpoint);
        let endpoint = &fixture.0;
        let dev = endpoint.join("dev");
        let device = dev.join("tbstream7");
        let map = |backend| native_device(endpoint, &dev, backend);
        let busy_poll = endpoint.join("busy_poll");
        let throttling = endpoint.join("throttling");
        fs::write(endpoint.join("index"), "7\n").unwrap();
        fs::write(&busy_poll, "0\n").unwrap();
        fs::write(&throttling, "8192\n").unwrap();

        assert_eq!(map(Backend::Usb4).unwrap(), device);
        let profile_error = map(Backend::Usb4BusyPoll).unwrap_err();
        assert!(profile_error.to_string().contains(&format!(
            "resolve the USB4STREAM device for {}",
            endpoint.display()
        )));
        let moderation_error = map(Backend::Uring).unwrap_err();
        assert!(moderation_error.to_string().contains(&format!(
            "io_uring backend requires zero ConfigFS moderation at {}",
            throttling.display()
        )));
        let missing_endpoint = native_device(&device, &dev, Backend::Usb4).unwrap_err();
        assert!(
            missing_endpoint
                .to_string()
                .contains(&format!("inspect USB4STREAM endpoint {}", device.display()))
        );
        assert_eq!(
            missing_endpoint
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .kind(),
            std::io::ErrorKind::NotFound
        );

        fs::write(&busy_poll, "1\n").unwrap();
        fs::write(&throttling, "0\n").unwrap();
        assert!(map(Backend::Usb4).is_err());
        assert_eq!(map(Backend::Usb4BusyPoll).unwrap(), device);
        assert!(map(Backend::Uring).is_err());

        fs::remove_file(busy_poll).unwrap();
        assert_eq!(map(Backend::Usb4).unwrap(), device);
        assert!(map(Backend::Usb4BusyPoll).is_err());
        assert_eq!(map(Backend::Uring).unwrap(), device);
    }
}
