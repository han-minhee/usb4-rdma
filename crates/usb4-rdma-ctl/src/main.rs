mod bench;
mod lifecycle;
mod raw;

use anyhow::Context;
use clap::{Parser, Subcommand, ValueEnum};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use usb4_rdma_core::{Service, config::Cluster};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Backend {
    /// Linux USB4STREAM readiness polling (keeps endpoint moderation).
    Usb4,
    /// Linux USB4STREAM kernel busy-polling (`busy_poll=1`).
    Usb4BusyPoll,
    /// Software emulation over Unix sockets.
    Emulated,
    /// Software emulation backed by Linux `io_uring`.
    EmulatedUring,
    /// Linux `io_uring` over USB4STREAM (`throttling=0`).
    Uring,
}

impl Backend {
    const fn label(self) -> &'static str {
        match self {
            Self::Usb4 => "usb4",
            Self::Usb4BusyPoll => "usb4-busy-poll",
            Self::Emulated => "emulated (software only)",
            Self::Uring => "uring",
            Self::EmulatedUring => "emulated uring (software only)",
        }
    }

    const fn defaults(self) -> (u64, u64, bool) {
        match self {
            Self::Usb4 => (200, 100, true),
            Self::Usb4BusyPoll => (500, 50, true),
            Self::Emulated | Self::EmulatedUring | Self::Uring => (0, 1000, false),
        }
    }
}

/// Parse a positive byte count accepting plain integers and binary suffixes (`K`, `M`, `G`).
pub(crate) fn parse_byte_size(raw: &str) -> Result<u64, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("size must be a positive integer or size like 64K, 4M, 2G".into());
    }
    let split = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (digits, suffix) = trimmed.split_at(split);
    if digits.is_empty() {
        return Err(format!("expected a positive byte size, got `{raw}`"));
    }
    let base: u64 = digits
        .parse()
        .map_err(|_| format!("invalid positive byte size `{raw}`"))?;
    let scale: u64 = match suffix.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        other => {
            return Err(format!(
                "unsupported size suffix `{other}` (use B, K, M, or G)"
            ));
        }
    };
    let value = base
        .checked_mul(scale)
        .ok_or_else(|| format!("byte size `{raw}` overflows u64"))?;
    if value == 0 {
        return Err("byte size must be positive".into());
    }
    Ok(value)
}

pub(crate) fn parse_byte_size_usize(raw: &str) -> Result<usize, String> {
    let value = parse_byte_size(raw)?;
    usize::try_from(value).map_err(|_| format!("byte size `{raw}` overflows platform usize"))
}

fn non_empty_env_path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|v: &OsString| !v.is_empty())
        .map(PathBuf::from)
}

pub(crate) fn resolve_optional_socket(arg: Option<PathBuf>) -> Option<PathBuf> {
    arg.filter(|p| !p.as_os_str().is_empty())
        .or_else(|| non_empty_env_path("USB4_RDMA_SOCKET"))
}

fn resolve_socket(arg: Option<PathBuf>) -> anyhow::Result<PathBuf> {
    resolve_optional_socket(arg)
        .ok_or_else(|| anyhow::anyhow!("--socket is required (or set USB4_RDMA_SOCKET)"))
}

fn resolve_backend(
    backend: Option<Backend>,
    emulated_dir: Option<&Path>,
) -> anyhow::Result<Backend> {
    match (backend, emulated_dir) {
        (Some(b), Some(_)) if !matches!(b, Backend::Emulated | Backend::EmulatedUring) => {
            anyhow::bail!("--emulated-dir only applies to emulated backends")
        }
        (Some(b), _) => Ok(b),
        (None, Some(_)) => Ok(Backend::Emulated),
        (None, None) => Ok(Backend::Uring),
    }
}

#[derive(Subcommand)]
enum Command {
    /// Run raw stream, RDMA, and AllReduce benchmarks.
    #[command(subcommand)]
    Bench(bench::Command),
    /// Inspect USB4/Thunderbolt topology and local driver readiness.
    Doctor {
        /// Thunderbolt sysfs root directory.
        #[arg(long, default_value = "/sys/bus/thunderbolt/devices")]
        sysfs: PathBuf,
        /// Require at least one link with two 20 Gbit/s lanes in each direction.
        #[arg(long)]
        require_40g: bool,
        /// USB4STREAM ConfigFS root directory.
        #[arg(long, default_value = "/sys/kernel/config/thunderbolt/stream")]
        configfs: PathBuf,
    },
    /// Preview or apply USB4STREAM ConfigFS endpoint provisioning.
    Init {
        /// Thunderbolt stream service ID from `doctor` (e.g. 0-1.0).
        #[arg(long)]
        service: String,
        /// ConfigFS endpoint name (max 8 bytes).
        #[arg(long, default_value = "u4rd")]
        name: String,
        /// Inbound HopID (-1 to auto-allocate).
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        in_hopid: i32,
        /// Outbound HopID (-1 to auto-allocate).
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        out_hopid: i32,
        /// Kernel DMA ring entry count.
        #[arg(long, default_value_t = 256)]
        ring_size: u32,
        /// Interrupt moderation in nanoseconds (Linux `io_uring` requires 0).
        #[arg(long, default_value_t = 0)]
        throttling_ns: u32,
        /// Enable kernel ring polling on this endpoint.
        #[arg(long)]
        busy_poll: bool,
        /// Write the ConfigFS attributes instead of only printing a preview.
        #[arg(long)]
        apply: bool,
        /// USB4STREAM ConfigFS root directory.
        #[arg(long, default_value = "/sys/kernel/config/thunderbolt/stream")]
        configfs: PathBuf,
    },
    /// Start the per-host USB4 RDMA fabric daemon.
    Serve {
        /// Cluster topology TOML file.
        #[arg(short = 'c', long)]
        config: PathBuf,
        /// Local node ID from `--config`.
        #[arg(short = 'n', long)]
        node: u32,
        /// Local IPC socket path (defaults to `$USB4_RDMA_SOCKET`).
        #[arg(short = 's', long)]
        socket: Option<PathBuf>,
        /// Transport backend (defaults to `emulated` with `--emulated-dir`, else `uring`).
        #[arg(short = 'b', long, value_enum)]
        backend: Option<Backend>,
        /// Directory for software-emulated links (implies `--backend emulated`).
        #[arg(long)]
        emulated_dir: Option<PathBuf>,
        /// Maximum total bytes of daemon-mapped client remote MRs (accepts K/M/G suffixes).
        #[arg(long, default_value = "2G", value_parser = parse_byte_size_usize)]
        max_mr_bytes: usize,
        /// Enable `IORING_SETUP_SQPOLL` (requires `uring` or `emulated-uring`).
        #[arg(long)]
        sqpoll: bool,
        /// Post-progress spin budget in microseconds (usb4: 200, busy-poll: 500, otherwise: 0).
        #[arg(long, value_parser = clap::value_parser!(u64).range(0..=10000))]
        spin_us: Option<u64>,
        /// Active probe interval in microseconds (usb4: 100, busy-poll: 50, otherwise: 1000).
        #[arg(long, value_parser = clap::value_parser!(u64).range(50..=1000))]
        active_probe_us: Option<u64>,
        /// Run each link on a dedicated I/O worker (default true for `usb4` and `usb4-busy-poll`).
        #[arg(long, action = clap::ArgAction::Set)]
        threaded: Option<bool>,
        /// Pin the reactor and link workers to physical cores on the primary L3 cache/CCD (default true for `usb4` and `usb4-busy-poll`).
        #[arg(long, action = clap::ArgAction::Set)]
        pin_cores: Option<bool>,
        /// Wait for a coordinated stop on an inherited Unix stream descriptor.
        #[arg(long, value_parser = clap::value_parser!(i32).range(3..))]
        shutdown_fd: Option<i32>,
        /// Time allowed for the entire stop exchange in milliseconds.
        #[arg(long, requires = "shutdown_fd", value_parser = clap::value_parser!(u64).range(1..=30000))]
        shutdown_timeout_ms: Option<u64>,
    },
    /// Query live daemon readiness and frame/payload counters.
    Monitor {
        /// Local IPC socket path (defaults to `$USB4_RDMA_SOCKET`).
        #[arg(short = 's', long)]
        socket: Option<PathBuf>,
        /// Include per-link payload counters in local config link order.
        #[arg(short = 'l', long)]
        links: bool,
    },
}

fn main() -> anyhow::Result<()> {
    match Cli::parse().command {
        Command::Bench(command) => bench::run(command),
        Command::Doctor {
            sysfs,
            configfs,
            require_40g,
        } => cmd_doctor(&sysfs, &configfs, require_40g),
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
        } => cmd_init(InitOpts {
            service,
            name,
            in_hopid,
            out_hopid,
            ring_size,
            throttling_ns,
            busy_poll,
            apply,
            configfs: &configfs,
        }),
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
            pin_cores,
            shutdown_fd,
            shutdown_timeout_ms,
        } => cmd_serve(ServeOpts {
            config: &config,
            node,
            socket,
            backend,
            emulated_dir: emulated_dir.as_deref(),
            max_mr_bytes,
            sqpoll,
            spin_us,
            active_probe_us,
            threaded,
            pin_cores,
            shutdown_fd,
            shutdown_timeout_ms,
        }),
        Command::Monitor { socket, links } => cmd_monitor(socket, links),
    }
}

fn cmd_doctor(sysfs: &Path, configfs: &Path, require_40g: bool) -> anyhow::Result<()> {
    let report = configfs::doctor(sysfs, configfs)?;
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
    Ok(())
}

struct InitOpts<'a> {
    service: String,
    name: String,
    in_hopid: i32,
    out_hopid: i32,
    ring_size: u32,
    throttling_ns: u32,
    busy_poll: bool,
    apply: bool,
    configfs: &'a Path,
}

fn cmd_init(opts: InitOpts<'_>) -> anyhow::Result<()> {
    let InitOpts {
        service,
        name,
        in_hopid,
        out_hopid,
        ring_size,
        throttling_ns,
        busy_poll,
        apply,
        configfs,
    } = opts;
    let p = configfs::Provision {
        service,
        name,
        in_hopid,
        out_hopid,
        ring_size,
        throttling_ns,
    };
    p.validate()?;
    let mut report = serde_json::to_value(&p)?;
    if busy_poll {
        report["busy_poll"] = true.into();
    }
    println!("{}", serde_json::to_string_pretty(&report)?);
    if apply {
        println!(
            "device={}",
            p.apply_with_busy_poll(configfs, busy_poll)?.display()
        );
    } else {
        println!("preview only; pass --apply to provision host USB4STREAM endpoints");
    }
    Ok(())
}

struct ServeOpts<'a> {
    config: &'a Path,
    node: u32,
    socket: Option<PathBuf>,
    backend: Option<Backend>,
    emulated_dir: Option<&'a Path>,
    max_mr_bytes: usize,
    sqpoll: bool,
    spin_us: Option<u64>,
    active_probe_us: Option<u64>,
    threaded: Option<bool>,
    pin_cores: Option<bool>,
    shutdown_fd: Option<i32>,
    shutdown_timeout_ms: Option<u64>,
}

fn cmd_serve(opts: ServeOpts<'_>) -> anyhow::Result<()> {
    let ServeOpts {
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
        pin_cores,
        shutdown_fd,
        shutdown_timeout_ms,
    } = opts;
    let socket = resolve_socket(socket)?;
    let backend = resolve_backend(backend, emulated_dir)?;
    let (default_spin_us, default_probe_us, default_threaded) = backend.defaults();
    let spin_us = spin_us.unwrap_or(default_spin_us);
    let active_probe_us = active_probe_us.unwrap_or(default_probe_us);
    let threaded = threaded.unwrap_or(default_threaded);
    let pin_cores = pin_cores.unwrap_or(matches!(backend, Backend::Usb4 | Backend::Usb4BusyPoll));
    let ccd_cores = if pin_cores {
        usb4_stream_hal::affinity::ccd_physical_cores()
    } else {
        Vec::new()
    };
    if let Some(&core0) = ccd_cores.first() {
        usb4_stream_hal::affinity::pin_current_thread(core0);
    }
    lifecycle::install()?;
    let c = Cluster::load(config)?;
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
        emulated_dir,
        sqpoll,
        threaded,
        spin_us,
        &ccd_cores,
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
        backend.label(),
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

fn cmd_monitor(socket: Option<PathBuf>, links: bool) -> anyhow::Result<()> {
    let socket = resolve_socket(socket)?;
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
    Ok(())
}

#[derive(Clone, Copy)]
struct LinkRuntime {
    backend: Backend,
    sqpoll: bool,
    threaded: bool,
    spin_us: u64,
}

#[allow(clippy::too_many_arguments)]
fn open_links(
    c: &Cluster,
    node: u32,
    backend: Backend,
    dir: Option<&Path>,
    sqpoll: bool,
    threaded: bool,
    spin_us: u64,
    ccd_cores: &[usize],
) -> anyhow::Result<Vec<Box<dyn StreamTransport>>> {
    c.node(node)?;
    anyhow::ensure!(
        !sqpoll || matches!(backend, Backend::Uring | Backend::EmulatedUring),
        "SQPOLL requires uring backend"
    );
    let rt = LinkRuntime {
        backend,
        sqpoll,
        threaded,
        spin_us,
    };
    let mut out: Vec<Box<dyn StreamTransport>> = Vec::new();
    for l in &c.links {
        let (peer, endpoint, controller) = if l.a == node {
            (l.b, &l.endpoint_a, &l.controller_a)
        } else if l.b == node {
            (l.a, &l.endpoint_b, &l.controller_b)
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
            } else {
                TransportKind::Usb4Stream
            },
            kernel_copies: !emulated,
            fixed_buffers: matches!(backend, Backend::Uring | Backend::EmulatedUring),
            sqpoll,
            zero_copy_dma: false,
        };
        let pin_core =
            (!ccd_cores.is_empty()).then(|| ccd_cores[(1 + out.len()) % ccd_cores.len()]);
        let link = if emulated {
            open_emulated_link(c, node, l, dir, caps, rt)?
        } else {
            open_native_link(c, endpoint, caps, rt, pin_core)?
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
    let transport: Box<dyn StreamTransport> = if matches!(rt.backend, Backend::EmulatedUring) {
        #[cfg(feature = "uring")]
        {
            let fd = std::os::fd::OwnedFd::from(stream);
            Box::new(
                usb4_stream_hal::uring::UringLink::from_file(
                    std::fs::File::from(fd),
                    caps,
                    rt.sqpoll,
                )?
                .with_receive_capacity(c.queue_depth * 2 + 8),
            )
        }
        #[cfg(not(feature = "uring"))]
        {
            anyhow::bail!("emulated-uring requires the uring feature");
        }
    } else {
        let fd = std::os::fd::OwnedFd::from(stream);
        let file = usb4_stream_hal::stream::ReadyFile::from_file(std::fs::File::from(fd))?;
        let raw = file.as_raw_fd();
        let io: Box<dyn usb4_stream_hal::stream::StreamIo> = Box::new(file);
        Box::new(
            StreamLink::new(io, caps)
                .with_raw_fd(raw)
                .with_tx_capacity(64)
                .with_receive_capacity(c.queue_depth * 2 + 8),
        )
    };
    let transport = if rt.threaded {
        Box::new(usb4_stream_hal::threaded::ThreadedLink::spawn(
            transport, rt.spin_us,
        )?) as Box<dyn StreamTransport>
    } else {
        transport
    };
    Ok(transport)
}

fn open_native_link(
    c: &Cluster,
    endpoint: &str,
    caps: LinkCapabilities,
    rt: LinkRuntime,
    pin_core: Option<usize>,
) -> anyhow::Result<Box<dyn StreamTransport>> {
    let device = native_device(Path::new(endpoint), Path::new("/dev"), rt.backend)?;
    if matches!(rt.backend, Backend::Uring) {
        #[cfg(feature = "uring")]
        {
            let link = usb4_stream_hal::uring::UringLink::open(&device, caps, rt.sqpoll)
                .with_context(|| {
                    format!("open USB4STREAM device {} with io_uring", device.display())
                })?;
            let mut transport: Box<dyn StreamTransport> =
                Box::new(link.with_receive_capacity(c.queue_depth * 2 + 8));
            if rt.threaded {
                transport = Box::new(usb4_stream_hal::threaded::ThreadedLink::spawn(
                    transport, rt.spin_us,
                )?);
            }
            Ok(transport)
        }
        #[cfg(not(feature = "uring"))]
        {
            anyhow::bail!("uring backend requires the uring feature");
        }
    } else if rt.threaded {
        let file = usb4_stream_hal::stream::open_device(&device)
            .with_context(|| format!("open USB4STREAM device {}", device.display()))?;
        let poll_ready = matches!(rt.backend, Backend::Usb4);
        Ok(Box::new(
            usb4_stream_hal::threaded::ThreadedLink::spawn_stream_pinned(
                file, caps, rt.spin_us, poll_ready, pin_core,
            )?,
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
            link.with_tx_capacity(64)
                .with_receive_capacity(c.queue_depth * 2 + 8),
        ))
    }
}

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
        let Command::Serve {
            backend,
            emulated_dir,
            ..
        } = Cli::try_parse_from(args).unwrap().command
        else {
            unreachable!();
        };
        assert_eq!(
            resolve_backend(backend, emulated_dir.as_deref()).unwrap(),
            Backend::Uring
        );
        let Command::Serve {
            backend,
            emulated_dir,
            ..
        } = Cli::try_parse_from(args.into_iter().chain(["--backend", "usb4"]))
            .unwrap()
            .command
        else {
            unreachable!();
        };
        assert_eq!(
            resolve_backend(backend, emulated_dir.as_deref()).unwrap(),
            Backend::Usb4
        );
    }

    #[test]
    fn cli_shortcuts_and_backend_resolution() {
        let Command::Serve {
            config,
            node,
            socket,
            backend,
            emulated_dir,
            max_mr_bytes,
            ..
        } = Cli::try_parse_from([
            "usb4-rdma-ctl",
            "serve",
            "-c",
            "cluster.toml",
            "-n",
            "1",
            "-s",
            "n1.sock",
            "--emulated-dir",
            "/tmp/emu",
            "--max-mr-bytes",
            "512M",
        ])
        .unwrap()
        .command
        else {
            unreachable!();
        };
        assert_eq!(config, PathBuf::from("cluster.toml"));
        assert_eq!(node, 1);
        assert_eq!(socket, Some(PathBuf::from("n1.sock")));
        assert_eq!(max_mr_bytes, 512 * 1024 * 1024);
        assert_eq!(
            resolve_backend(backend, emulated_dir.as_deref()).unwrap(),
            Backend::Emulated
        );
        assert!(resolve_backend(Some(Backend::Usb4), emulated_dir.as_deref()).is_err());

        assert!(matches!(
            Cli::try_parse_from(["usb4-rdma-ctl", "monitor", "-s", "n0.sock", "-l"])
                .unwrap()
                .command,
            Command::Monitor {
                socket: Some(_),
                links: true
            }
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "usb4-rdma-ctl",
                "bench",
                "client",
                "-p",
                "198.51.100.2",
                "--socket",
                "n0.sock",
                "--bw-total-bytes",
                "64M"
            ])
            .unwrap()
            .command,
            Command::Bench(bench::Command::Client { .. })
        ));
    }

    #[test]
    fn parse_byte_size_supports_binary_suffixes_and_rejects_invalid() {
        assert_eq!(parse_byte_size("64").unwrap(), 64);
        assert_eq!(parse_byte_size("4K").unwrap(), 4 * 1024);
        assert_eq!(parse_byte_size("4kib").unwrap(), 4 * 1024);
        assert_eq!(parse_byte_size("64M").unwrap(), 64 * 1024 * 1024);
        assert_eq!(parse_byte_size("2G").unwrap(), 2 * 1024 * 1024 * 1024);
        assert!(parse_byte_size("0").is_err());
        assert!(parse_byte_size("").is_err());
        assert!(parse_byte_size("16T").is_err());
    }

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
