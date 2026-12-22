#[path = "../common.rs"]
mod common;
#[path = "../lifecycle.rs"]
mod lifecycle;

use anyhow::Context;
use clap::{Parser, ValueEnum};
use common::{parse_byte_size_usize, resolve_socket};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use usb4_rdma_core::{ChecksumMode, Service, config::Cluster};
use usb4_stream_hal::auto::{EndpointSpec, NegotiateMode, negotiate_over_tcp, parse_endpoint};
use usb4_stream_hal::configfs;
use usb4_stream_hal::usb4_ip;
use usb4_stream_hal::{LinkCapabilities, StreamTransport, TransportKind, stream::StreamLink};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum ChecksumArg {
    /// Validate frame headers only (rely on USB4 RS-FEC, Transport HEC, and PCIe LCRC for bulk payloads).
    Header,
    /// Validate full header + payload software CRC32 on every frame.
    Full,
}

impl ChecksumArg {
    const fn label(self) -> &'static str {
        match self {
            Self::Header => "header",
            Self::Full => "full",
        }
    }

    const fn mode(self) -> ChecksumMode {
        match self {
            Self::Header => ChecksumMode::HeaderOnly,
            Self::Full => ChecksumMode::FullPayload,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Backend {
    /// Automatically pick the fastest compatible transport (USB4STREAM -> Thunderbolt RDMA -> USB4-IP).
    Auto,
    /// Linux USB4STREAM readiness polling (keeps endpoint moderation).
    Usb4,
    /// Linux USB4STREAM kernel busy-polling (`busy_poll=1`).
    Usb4BusyPoll,
    /// Native RDMA Verbs (macOS Thunderbolt RDMA via `librdma`, or Linux `libibverbs`).
    #[value(alias = "thunderbolt-rdma")]
    Rdma,
    /// TCP over USB4-IP / Thunderbolt Bridge (`thunderbolt-net` <-> macOS Thunderbolt Bridge).
    #[value(alias = "tcp")]
    Usb4Ip,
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
            Self::Auto => "auto",
            Self::Usb4 => "usb4",
            Self::Usb4BusyPoll => "usb4-busy-poll",
            Self::Rdma => "rdma",
            Self::Usb4Ip => "usb4-ip",
            Self::Emulated => "emulated (software only)",
            Self::Uring => "uring",
            Self::EmulatedUring => "emulated uring (software only)",
        }
    }

    const fn defaults(self) -> (u64, u64, bool) {
        match self {
            Self::Auto | Self::Rdma | Self::Usb4Ip => (0, 200, false),
            Self::Usb4 | Self::Uring => (200, 100, true),
            Self::Usb4BusyPoll => (500, 50, true),
            Self::Emulated | Self::EmulatedUring => (0, 1000, false),
        }
    }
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
        (None, None) => Ok(Backend::Auto),
    }
}

#[derive(Parser)]
#[command(
    name = "usb4-rdmad",
    version,
    about = "Per-host USB4 RDMA fabric daemon"
)]
struct Cli {
    /// Cluster topology TOML file (omit for zero-config two-node mode).
    #[arg(short = 'c', long)]
    config: Option<PathBuf>,
    /// Local node ID (`0` or `1` in zero-config mode, or from `--config`).
    #[arg(short = 'n', long, default_value_t = 0)]
    node: u32,
    /// Local IPC socket path (defaults to `$USB4_RDMA_SOCKET` or runtime dir).
    #[arg(short = 's', long)]
    socket: Option<PathBuf>,
    /// Transport backend (defaults to `emulated` with `--emulated-dir`, else `auto`).
    #[arg(short = 'b', long, value_enum)]
    backend: Option<Backend>,
    /// Directory for software-emulated links (implies `--backend emulated`).
    #[arg(long)]
    emulated_dir: Option<PathBuf>,
    /// Explicit endpoint path(s) or URIs (`auto://...`, `rdma://...`, `usb4-ip://...`) for zero-config two-node mode.
    #[arg(
        short = 'e',
        long = "endpoint",
        value_name = "SPEC",
        conflicts_with = "config"
    )]
    endpoints: Vec<String>,
    /// Peer IP or `host[:port]` for zero-config USB4-IP / Thunderbolt RDMA mode.
    #[arg(
        long,
        value_name = "HOST[:PORT]",
        conflicts_with_all = ["config", "endpoints"]
    )]
    peer: Option<String>,
    /// TCP listen/bootstrap port for zero-config USB4-IP / Thunderbolt RDMA mode.
    #[arg(long, default_value_t = usb4_ip::DEFAULT_TCP_PORT)]
    listen_port: u16,
    /// Optional RDMA Verbs device name override (e.g. `rdma_en1`).
    #[arg(long, value_name = "DEV", help_heading = "Tuning")]
    rdma_device: Option<String>,
    /// Cluster epoch for zero-config two-node mode.
    #[arg(long, default_value_t = 1, conflicts_with = "config")]
    epoch: u64,
    /// USB4STREAM ConfigFS root for zero-config endpoint discovery.
    #[arg(
        long,
        default_value = "/sys/kernel/config/thunderbolt/stream",
        help_heading = "Advanced"
    )]
    configfs: PathBuf,
    /// Maximum total bytes of daemon-mapped client remote MRs (accepts K/M/G suffixes).
    #[arg(
        long,
        default_value = "2G",
        value_parser = parse_byte_size_usize,
        help_heading = "Tuning"
    )]
    max_mr_bytes: usize,
    /// Enable `IORING_SETUP_SQPOLL` (requires `uring` or `emulated-uring`).
    #[arg(long, help_heading = "Tuning")]
    sqpoll: bool,
    /// Post-progress spin budget in microseconds (usb4/uring: 200, busy-poll: 500, otherwise: 0).
    #[arg(long, value_parser = clap::value_parser!(u64).range(0..=1_000_000), help_heading = "Tuning")]
    spin_us: Option<u64>,
    /// Wire CRC32 mode (`header` skips software payload hashing; `full` hashes payload bytes too).
    #[arg(long, value_enum, default_value_t = ChecksumArg::Header, help_heading = "Tuning")]
    checksum: ChecksumArg,
    /// Hold `/dev/cpu_dma_latency` at `<us>` microseconds during daemon lifetime (default `0` for `usb4-busy-poll`).
    #[arg(long, value_name = "US", help_heading = "Tuning")]
    cpu_dma_latency_us: Option<u32>,
    /// Disable automatic `/dev/cpu_dma_latency=0` locking under `usb4-busy-poll`.
    #[arg(long, conflicts_with = "cpu_dma_latency_us", help_heading = "Tuning")]
    allow_cstates: bool,
    /// Optional layer-3 TUN interface name (e.g. `usb4-oob0`) multiplexed over `Kind::OobPacket`.
    #[arg(long, value_name = "IFNAME", help_heading = "Tuning")]
    oob_iface: Option<String>,
    /// Three-octet IPv4 subnet prefix for `--oob-iface` (`<prefix>.(node+1)`).
    #[arg(long, default_value = "10.254.0", help_heading = "Tuning")]
    oob_subnet: String,
    /// MTU in bytes for `--oob-iface`.
    #[arg(long, default_value_t = 1500, value_parser = clap::value_parser!(u16).range(68..=65535), help_heading = "Tuning")]
    oob_mtu: u16,
    /// Skip automatic IPv4/MTU/UP netlink configuration on `--oob-iface`.
    #[arg(long, help_heading = "Tuning")]
    oob_no_configure: bool,
    /// Active probe interval in microseconds (usb4/uring: 100, busy-poll: 50, otherwise: 1000).
    #[arg(long, value_parser = clap::value_parser!(u64).range(50..=1000), help_heading = "Tuning")]
    active_probe_us: Option<u64>,
    /// Run each link on a dedicated I/O worker (default true for `usb4`, `uring`, and `usb4-busy-poll`).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    threaded: Option<bool>,
    /// Pin the reactor and link workers to physical cores on the primary L3 cache/CCD (default true for `usb4`, `uring`, and `usb4-busy-poll`).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    pin_cores: Option<bool>,
    /// Wait for a coordinated stop on an inherited Unix stream descriptor.
    #[arg(long, hide = true, value_parser = clap::value_parser!(i32).range(3..))]
    shutdown_fd: Option<i32>,
    /// Time allowed for the entire stop exchange in milliseconds.
    #[arg(long, hide = true, requires = "shutdown_fd", value_parser = clap::value_parser!(u64).range(1..=30000))]
    shutdown_timeout_ms: Option<u64>,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    cmd_serve(ServeOpts {
        config: cli.config.as_deref(),
        node: cli.node,
        socket: cli.socket,
        backend: cli.backend,
        emulated_dir: cli.emulated_dir.as_deref(),
        endpoints: &cli.endpoints,
        peer: cli.peer.as_deref(),
        listen_port: cli.listen_port,
        rdma_device: cli.rdma_device.as_deref(),
        epoch: cli.epoch,
        configfs: &cli.configfs,
        max_mr_bytes: cli.max_mr_bytes,
        sqpoll: cli.sqpoll,
        spin_us: cli.spin_us,
        checksum: cli.checksum,
        cpu_dma_latency_us: cli.cpu_dma_latency_us,
        allow_cstates: cli.allow_cstates,
        oob_iface: cli.oob_iface,
        oob_subnet: cli.oob_subnet,
        oob_mtu: cli.oob_mtu,
        oob_no_configure: cli.oob_no_configure,
        active_probe_us: cli.active_probe_us,
        threaded: cli.threaded,
        pin_cores: cli.pin_cores,
        shutdown_fd: cli.shutdown_fd,
        shutdown_timeout_ms: cli.shutdown_timeout_ms,
    })
}

struct ServeOpts<'a> {
    config: Option<&'a Path>,
    node: u32,
    socket: Option<PathBuf>,
    backend: Option<Backend>,
    emulated_dir: Option<&'a Path>,
    endpoints: &'a [String],
    peer: Option<&'a str>,
    listen_port: u16,
    rdma_device: Option<&'a str>,
    epoch: u64,
    configfs: &'a Path,
    max_mr_bytes: usize,
    sqpoll: bool,
    spin_us: Option<u64>,
    checksum: ChecksumArg,
    cpu_dma_latency_us: Option<u32>,
    allow_cstates: bool,
    oob_iface: Option<String>,
    oob_subnet: String,
    oob_mtu: u16,
    oob_no_configure: bool,
    active_probe_us: Option<u64>,
    threaded: Option<bool>,
    pin_cores: Option<bool>,
    shutdown_fd: Option<i32>,
    shutdown_timeout_ms: Option<u64>,
}

#[derive(Clone)]
enum LocalTarget {
    ConfigFs(PathBuf),
    Network {
        bind: Option<String>,
        peer: Option<String>,
        mode: NegotiateMode,
        rdma_dev: Option<String>,
    },
}

#[derive(Clone)]
struct LocalEndpoint {
    target: LocalTarget,
    controller: String,
}

fn endpoint_controller_label(endpoint: &Path) -> String {
    endpoint
        .parent()
        .and_then(Path::file_name)
        .map(|n| n.to_string_lossy().into_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| endpoint.display().to_string())
}

fn discover_configfs_endpoints(configfs: &Path) -> anyhow::Result<Vec<LocalEndpoint>> {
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

fn mode_for_backend(backend: Backend) -> NegotiateMode {
    match backend {
        Backend::Rdma => NegotiateMode::RdmaOnly,
        Backend::Usb4Ip => NegotiateMode::Usb4IpOnly,
        _ => NegotiateMode::Auto,
    }
}

fn pick_usb4_backend(endpoint: &Path) -> Backend {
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

fn synthesize_two_node_cluster(epoch: u64, link_count: usize) -> anyhow::Result<Cluster> {
    anyhow::ensure!(epoch > 0, "--epoch must be positive");
    anyhow::ensure!(link_count > 0, "at least one link is required");
    let links = (0..link_count)
        .map(|i| usb4_rdma_core::config::Link {
            id: format!("link{i}"),
            a: 0,
            b: 1,
            endpoint_a: format!("auto-{i}"),
            endpoint_b: format!("auto-{i}"),
            controller_a: format!("ctrl{i}"),
            controller_b: format!("ctrl{i}"),
            speed_mbps: 40000,
        })
        .collect();
    let cluster = Cluster {
        epoch,
        nodes: vec![
            usb4_rdma_core::config::Node {
                id: 0,
                name: "node0".into(),
            },
            usb4_rdma_core::config::Node {
                id: 1,
                name: "node1".into(),
            },
        ],
        links,
        queue_depth: 64,
        timeout_ms: 10000,
    };
    cluster.validate()?;
    Ok(cluster)
}

#[allow(clippy::too_many_arguments)]
fn resolve_serve_cluster(
    config: Option<&Path>,
    node: u32,
    backend: Backend,
    endpoints: &[String],
    peer: Option<&str>,
    listen_port: u16,
    rdma_device: Option<&str>,
    epoch: u64,
    configfs: &Path,
) -> anyhow::Result<(Cluster, Option<Vec<LocalEndpoint>>)> {
    if let Some(path) = config {
        return Ok((Cluster::load(path)?, None));
    }
    anyhow::ensure!(
        node <= 1,
        "zero-config mode supports nodes 0 and 1; pass --config for larger topologies"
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
        let (peer_addr, mode, ep_rdma_dev) = match parsed {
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
                )
            }
            EndpointSpec::Auto { addr, rdma_dev } => {
                let mode = if matches!(backend, Backend::Rdma | Backend::Usb4Ip) {
                    mode_for_backend(backend)
                } else {
                    NegotiateMode::Auto
                };
                (
                    addr,
                    mode,
                    rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                )
            }
            EndpointSpec::Rdma { addr, rdma_dev } => {
                anyhow::ensure!(
                    !matches!(backend, Backend::Usb4Ip),
                    "rdma:// peer cannot be used with --backend usb4-ip"
                );
                (
                    addr,
                    NegotiateMode::RdmaOnly,
                    rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                )
            }
            EndpointSpec::Usb4Ip { addr } => {
                anyhow::ensure!(
                    !matches!(backend, Backend::Rdma),
                    "usb4-ip:// peer cannot be used with --backend rdma"
                );
                (addr, NegotiateMode::Usb4IpOnly, None)
            }
        };
        let is_v6 = peer_addr.starts_with('[');
        let bind_addr = if is_v6 {
            format!("[::]:{listen_port}")
        } else {
            format!("0.0.0.0:{listen_port}")
        };
        let ep = LocalEndpoint {
            target: LocalTarget::Network {
                bind: (node == 0).then_some(bind_addr),
                peer: (node == 1).then_some(peer_addr),
                mode,
                rdma_dev: ep_rdma_dev,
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
                EndpointSpec::Auto { addr, rdma_dev } => {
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
                    out.push(LocalEndpoint {
                        controller: format!("net{idx}"),
                        target: LocalTarget::Network {
                            bind: (node == 0).then(|| addr.clone()),
                            peer: (node == 1).then_some(addr),
                            mode,
                            rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                        },
                    });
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
                        "rdma:// endpoint {addr} cannot be used with --backend {}",
                        backend.label()
                    );
                    out.push(LocalEndpoint {
                        controller: format!("rdma{idx}"),
                        target: LocalTarget::Network {
                            bind: (node == 0).then(|| addr.clone()),
                            peer: (node == 1).then_some(addr),
                            mode: NegotiateMode::RdmaOnly,
                            rdma_dev: rdma_dev.or_else(|| rdma_device.map(str::to_string)),
                        },
                    });
                }
                EndpointSpec::Usb4Ip { addr } => {
                    anyhow::ensure!(
                        !matches!(
                            backend,
                            Backend::Usb4 | Backend::Usb4BusyPoll | Backend::Uring | Backend::Rdma
                        ),
                        "usb4-ip:// endpoint {addr} cannot be used with --backend {}",
                        backend.label()
                    );
                    out.push(LocalEndpoint {
                        controller: format!("ip{idx}"),
                        target: LocalTarget::Network {
                            bind: (node == 0).then(|| addr.clone()),
                            peer: (node == 1).then_some(addr),
                            mode: NegotiateMode::Usb4IpOnly,
                            rdma_dev: None,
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
        },
    }])
}

fn resolve_effective_backend(
    backend: Backend,
    c: &Cluster,
    node: u32,
    local_endpoints: Option<&[LocalEndpoint]>,
) -> Backend {
    if !matches!(backend, Backend::Auto) {
        return backend;
    }
    if let Some(eps) = local_endpoints {
        if let Some(first) = eps.first()
            && eps
                .iter()
                .all(|ep| matches!(ep.target, LocalTarget::ConfigFs(_)))
            && let LocalTarget::ConfigFs(ref path) = first.target
        {
            return pick_usb4_backend(path);
        }
        return Backend::Auto;
    }
    for l in &c.links {
        let local_ep = if l.a == node {
            &l.endpoint_a
        } else if l.b == node {
            &l.endpoint_b
        } else {
            continue;
        };
        if let Ok(EndpointSpec::Usb4Stream(path)) = parse_endpoint(local_ep) {
            return pick_usb4_backend(&path);
        }
        break;
    }
    Backend::Auto
}

fn cmd_serve(opts: ServeOpts<'_>) -> anyhow::Result<()> {
    let ServeOpts {
        config,
        node,
        socket,
        backend,
        emulated_dir,
        endpoints,
        peer,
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
        shutdown_fd,
        shutdown_timeout_ms,
    } = opts;
    let socket = resolve_socket(socket);
    let backend = resolve_backend(backend, emulated_dir)?;
    lifecycle::install()?;
    let (c, local_endpoints) = resolve_serve_cluster(
        config,
        node,
        backend,
        endpoints,
        peer,
        listen_port,
        rdma_device,
        epoch,
        configfs,
    )?;
    let effective_backend =
        resolve_effective_backend(backend, &c, node, local_endpoints.as_deref());
    let (default_spin_us, default_probe_us, default_threaded) = effective_backend.defaults();
    let spin_us = spin_us.unwrap_or(default_spin_us);
    let active_probe_us = active_probe_us.unwrap_or(default_probe_us);
    let pin_cores = pin_cores.unwrap_or(matches!(
        effective_backend,
        Backend::Usb4 | Backend::Usb4BusyPoll | Backend::Uring
    ));
    let ccd_cores = if pin_cores {
        usb4_stream_hal::affinity::ccd_physical_cores()
    } else {
        Vec::new()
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
    anyhow::ensure!(!lifecycle::stopping(), "interrupted during startup");
    let vc_count = usb4_rdma_core::Routes::new(&c)?.vc_count();
    let rx_cap = c.queue_depth * vc_count.max(2) + 16;
    let links = open_links(
        &c,
        node,
        backend,
        effective_backend,
        emulated_dir,
        local_endpoints.as_deref(),
        rdma_device,
        sqpoll,
        threaded,
        default_threaded,
        spin_us,
        rx_cap,
        &ccd_cores,
    )?;
    if let Some(&core0) = ccd_cores.first() {
        usb4_stream_hal::affinity::pin_current_thread(core0);
    }
    for (idx, link) in links.iter().enumerate() {
        let caps = link.capabilities();
        eprintln!(
            "usb4-rdma link[{idx}] peer={} transport={} speed_mbps={}",
            caps.peer,
            caps.transport_kind.label(),
            caps.speed_mbps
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
            "usb4-rdma warning: cluster route depth {max_hops} exceeds USB4 specification limit of {} routers",
            usb4_rdma_core::USB4_MAX_ROUTERS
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

#[derive(Clone, Copy)]
struct LinkRuntime {
    backend: Backend,
    #[cfg_attr(not(all(target_os = "linux", feature = "uring")), allow(dead_code))]
    sqpoll: bool,
    threaded: bool,
    spin_us: u64,
    rx_cap: usize,
}

#[allow(clippy::too_many_arguments)]
fn open_links(
    c: &Cluster,
    node: u32,
    backend: Backend,
    effective_backend: Backend,
    dir: Option<&Path>,
    local_endpoints: Option<&[LocalEndpoint]>,
    rdma_device: Option<&str>,
    sqpoll: bool,
    threaded_opt: Option<bool>,
    default_threaded: bool,
    spin_us: u64,
    rx_cap: usize,
    ccd_cores: &[usize],
) -> anyhow::Result<Vec<Box<dyn StreamTransport>>> {
    c.node(node)?;
    anyhow::ensure!(
        !sqpoll || matches!(effective_backend, Backend::Uring | Backend::EmulatedUring),
        "SQPOLL requires uring backend"
    );
    let rt = LinkRuntime {
        backend,
        sqpoll,
        threaded: threaded_opt.unwrap_or(default_threaded),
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
            use sha2::{Digest, Sha256};
            let group = u64::from_le_bytes(
                Sha256::digest(cfg_controller.as_bytes())[..8]
                    .try_into()
                    .unwrap(),
            );
            let caps = LinkCapabilities {
                peer,
                speed_mbps: l.speed_mbps,
                controller_group: group,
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
                    let remote_addr = match parse_endpoint(cfg_remote_ep)? {
                        EndpointSpec::Auto { addr: ra, .. }
                        | EndpointSpec::Rdma { addr: ra, .. }
                        | EndpointSpec::Usb4Ip { addr: ra } => ra,
                        EndpointSpec::Usb4Stream(_) => {
                            anyhow::bail!("cannot mix ConfigFS and network URI on link {}", l.id)
                        }
                    };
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
                    let remote_addr = match parse_endpoint(cfg_remote_ep)? {
                        EndpointSpec::Auto { addr: ra, .. }
                        | EndpointSpec::Rdma { addr: ra, .. }
                        | EndpointSpec::Usb4Ip { addr: ra } => ra,
                        EndpointSpec::Usb4Stream(_) => {
                            anyhow::bail!("cannot mix ConfigFS and network URI on link {}", l.id)
                        }
                    };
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
                    let remote_addr = match parse_endpoint(cfg_remote_ep)? {
                        EndpointSpec::Auto { addr: ra, .. }
                        | EndpointSpec::Rdma { addr: ra, .. }
                        | EndpointSpec::Usb4Ip { addr: ra } => ra,
                        EndpointSpec::Usb4Stream(_) => {
                            anyhow::bail!("cannot mix ConfigFS and network URI on link {}", l.id)
                        }
                    };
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

        use sha2::{Digest, Sha256};
        let group = u64::from_le_bytes(
            Sha256::digest(local_ep.controller.as_bytes())[..8]
                .try_into()
                .unwrap(),
        );
        let base_caps = LinkCapabilities {
            peer,
            speed_mbps: l.speed_mbps,
            controller_group: group,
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
                let mut transport = negotiate_over_tcp(
                    stream,
                    mode,
                    rdma_dev.as_deref(),
                    base_caps,
                    rt.rx_cap,
                    timeout,
                )?;
                if rt.threaded {
                    transport = Box::new(
                        usb4_stream_hal::threaded::ThreadedLink::spawn(transport, rt.spin_us)?
                            .with_receive_capacity(rt.rx_cap),
                    );
                }
                transport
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
    let transport: Box<dyn StreamTransport> = if matches!(rt.backend, Backend::EmulatedUring) {
        #[cfg(all(target_os = "linux", feature = "uring"))]
        {
            let fd = std::os::fd::OwnedFd::from(stream);
            Box::new(
                usb4_stream_hal::uring::UringLink::from_file(
                    std::fs::File::from(fd),
                    caps,
                    rt.sqpoll,
                )?
                .with_receive_capacity(rt.rx_cap),
            )
        }
        #[cfg(not(all(target_os = "linux", feature = "uring")))]
        {
            anyhow::bail!("emulated-uring requires Linux with the uring feature");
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
                .with_receive_capacity(rt.rx_cap),
        )
    };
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
            let link = usb4_stream_hal::uring::UringLink::open(&device, caps, rt.sqpoll)
                .with_context(|| {
                    format!("open USB4STREAM device {} with io_uring", device.display())
                })?;
            let mut transport: Box<dyn StreamTransport> =
                Box::new(link.with_receive_capacity(rt.rx_cap));
            if rt.threaded {
                transport = Box::new(
                    usb4_stream_hal::threaded::ThreadedLink::spawn(transport, rt.spin_us)?
                        .with_receive_capacity(rt.rx_cap),
                );
            }
            Ok(transport)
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
            "usb4-rdmad",
            "--config",
            "fabric.toml",
            "--node",
            "0",
            "--socket",
            "node.sock",
        ];
        let cli = Cli::try_parse_from(args).unwrap();
        assert_eq!(
            resolve_backend(cli.backend, cli.emulated_dir.as_deref()).unwrap(),
            Backend::Auto
        );
        let cli = Cli::try_parse_from(args.iter().copied().chain(["--backend", "usb4"])).unwrap();
        assert_eq!(
            resolve_backend(cli.backend, cli.emulated_dir.as_deref()).unwrap(),
            Backend::Usb4
        );
        for (flag, expected) in [
            ("uring", Backend::Uring),
            ("rdma", Backend::Rdma),
            ("thunderbolt-rdma", Backend::Rdma),
            ("usb4-ip", Backend::Usb4Ip),
            ("tcp", Backend::Usb4Ip),
        ] {
            let cli = Cli::try_parse_from(args.iter().copied().chain(["--backend", flag])).unwrap();
            assert_eq!(
                resolve_backend(cli.backend, cli.emulated_dir.as_deref()).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn cli_shortcuts_and_backend_resolution() {
        let cli = Cli::try_parse_from([
            "usb4-rdmad",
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
        .unwrap();
        assert_eq!(cli.config, Some(PathBuf::from("cluster.toml")));
        assert_eq!(cli.node, 1);
        assert_eq!(cli.socket, Some(PathBuf::from("n1.sock")));
        assert_eq!(cli.max_mr_bytes, 512 * 1024 * 1024);
        assert_eq!(
            resolve_backend(cli.backend, cli.emulated_dir.as_deref()).unwrap(),
            Backend::Emulated
        );
        assert!(resolve_backend(Some(Backend::Usb4), cli.emulated_dir.as_deref()).is_err());

        let defaults = Cli::try_parse_from(["usb4-rdmad"]).unwrap();
        assert_eq!(defaults.config, None);
        assert_eq!(defaults.node, 0);
        assert_eq!(defaults.epoch, 1);
        assert_eq!(defaults.socket, None);
    }

    #[test]
    fn zero_config_cluster_symmetry_and_validation() {
        let c0 = synthesize_two_node_cluster(1, 2).unwrap();
        let c1 = synthesize_two_node_cluster(1, 2).unwrap();
        assert_eq!(c0.digest(), c1.digest());
        assert_eq!(c0.links.len(), 2);

        assert!(
            resolve_serve_cluster(
                None,
                2,
                Backend::Emulated,
                &[],
                None,
                usb4_ip::DEFAULT_TCP_PORT,
                None,
                1,
                Path::new("/nonexistent")
            )
            .is_err()
        );
        assert!(
            resolve_serve_cluster(
                None,
                0,
                Backend::Emulated,
                &[],
                None,
                usb4_ip::DEFAULT_TCP_PORT,
                None,
                0,
                Path::new("/nonexistent")
            )
            .is_err()
        );
        let (peer_c, peer_eps) = resolve_serve_cluster(
            None,
            1,
            Backend::Auto,
            &[],
            Some("169.254.1.1"),
            19450,
            None,
            7,
            Path::new("/nonexistent"),
        )
        .unwrap();
        assert_eq!(peer_c.links.len(), 1);
        assert!(matches!(
            peer_eps.unwrap()[0].target,
            LocalTarget::Network {
                bind: None,
                peer: Some(ref p),
                mode: NegotiateMode::Auto,
                ..
            } if p == "169.254.1.1:19450"
        ));
    }

    #[test]
    fn configfs_endpoint_discovery_sorts_and_filters() {
        use std::{
            fs,
            time::{SystemTime, UNIX_EPOCH},
        };
        let root = std::env::temp_dir().join(format!(
            "usb4-ctl-disc-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(root.join("1-1.0/u4rd")).unwrap();
        fs::create_dir_all(root.join("0-1.0/u4rd1")).unwrap();
        fs::create_dir_all(root.join("0-1.0/u4rd0")).unwrap();
        fs::create_dir_all(root.join("0-1.0/incomplete")).unwrap();
        fs::write(root.join("1-1.0/u4rd/index"), "2\n").unwrap();
        fs::write(root.join("0-1.0/u4rd1/index"), "1\n").unwrap();
        fs::write(root.join("0-1.0/u4rd0/index"), "0\n").unwrap();

        let eps = discover_configfs_endpoints(&root).unwrap();
        let names: Vec<(&str, String)> = eps
            .iter()
            .map(|ep| {
                let LocalTarget::ConfigFs(ref path) = ep.target else {
                    unreachable!()
                };
                (
                    ep.controller.as_str(),
                    path.file_name().unwrap().to_string_lossy().into(),
                )
            })
            .collect();
        assert_eq!(
            names,
            vec![
                ("0-1.0", "u4rd0".to_string()),
                ("0-1.0", "u4rd1".to_string()),
                ("1-1.0", "u4rd".to_string()),
            ]
        );
        let _ = fs::remove_dir_all(&root);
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

    #[test]
    fn high_optimization_cli_flags_parse() {
        let cli = Cli::try_parse_from([
            "usb4-rdmad",
            "--checksum",
            "full",
            "--spin-us",
            "50000",
            "--cpu-dma-latency-us",
            "0",
            "--oob-iface",
            "usb4-oob0",
            "--oob-subnet",
            "10.254.1",
            "--oob-mtu",
            "1400",
        ])
        .unwrap();
        assert_eq!(cli.checksum, ChecksumArg::Full);
        assert_eq!(cli.spin_us, Some(50_000));
        assert_eq!(cli.cpu_dma_latency_us, Some(0));
        assert!(!cli.allow_cstates);
        assert_eq!(cli.oob_iface.as_deref(), Some("usb4-oob0"));
        assert_eq!(cli.oob_subnet, "10.254.1");
        assert_eq!(cli.oob_mtu, 1400);

        let default_cli = Cli::try_parse_from(["usb4-rdmad"]).unwrap();
        assert_eq!(default_cli.checksum, ChecksumArg::Header);

        assert!(
            Cli::try_parse_from(["usb4-rdmad", "--allow-cstates", "--cpu-dma-latency-us", "0"])
                .is_err()
        );
    }
}
