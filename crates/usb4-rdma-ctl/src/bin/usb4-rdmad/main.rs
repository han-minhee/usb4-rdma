mod cluster;
mod links;

use clap::{Parser, ValueEnum};
use cluster::{ClusterOpts, resolve_effective_backend, resolve_serve_cluster};
use links::{LinkOpts, open_links};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use usb4_rdma_core::{ChecksumMode, RoutingPolicy, Service};
use usb4_rdma_ctl::common::{parse_byte_size_usize, resolve_socket};
#[cfg(unix)]
use usb4_rdma_ctl::lifecycle;
use usb4_stream_hal::usb4_ip;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum RoutingArg {
    /// Equal-cost multi-path striping across shortest paths.
    Ecmp,
    /// Bandwidth-weighted multi-path striping across shortest/widest paths.
    Wcmp,
    /// Maximize directional bottleneck bandwidth (may pick higher-speed multi-hop paths).
    MaxBandwidth,
}

impl RoutingArg {
    const fn policy(self) -> RoutingPolicy {
        match self {
            Self::Ecmp => RoutingPolicy::Ecmp,
            Self::Wcmp => RoutingPolicy::Wcmp,
            Self::MaxBandwidth => RoutingPolicy::MaxBandwidth,
        }
    }
}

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
    Rdma,
    /// TCP over USB4-IP / Thunderbolt Bridge (`thunderbolt-net` <-> macOS Thunderbolt Bridge).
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
            Self::Auto | Self::Rdma | Self::Usb4Ip => (200, 200, true),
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
    /// Peer IP, `host[:port]`, or repeatable `<peer_id>=<endpoint>` for zero-config multi-node discovery.
    #[arg(
        long = "peer",
        value_name = "HOST[:PORT]|ID=SPEC",
        conflicts_with_all = ["config", "endpoints"]
    )]
    peers: Vec<String>,
    /// Routing policy for zero-config multi-peer discovery (`ecmp`, `wcmp`, `max-bandwidth`).
    #[arg(long, value_enum, conflicts_with = "config")]
    routing: Option<RoutingArg>,
    /// Minimum expected node count before closing multi-peer `U4LS` topology discovery.
    #[arg(long, value_parser = clap::value_parser!(u16).range(2..=256), conflicts_with = "config")]
    expect_nodes: Option<u16>,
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
    /// Run each link on a dedicated I/O worker (default true for hardware and network backends).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    threaded: Option<bool>,
    /// Pin the reactor and link workers to primary L3/CCD physical cores on Linux (or promote P-core QoS on macOS).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    pin_cores: Option<bool>,
    /// Parallel TCP lanes to negotiate in zero-config USB4-IP / auto mode (`1..=8`; default `2`).
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..=8), help_heading = "Tuning")]
    streams: Option<u8>,
    /// Use Linux `io_uring` direct zero-copy worker for USB4-IP TCP sockets (default false; opt-in on Linux with `uring`).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    usb4_ip_uring: Option<bool>,
    /// Pair each zero-config USB4-IP lane with a dedicated express control TCP socket (default true).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    usb4_ip_express: Option<bool>,
    /// Wait for a coordinated stop on an inherited Unix stream descriptor.
    #[arg(long, hide = true, value_parser = clap::value_parser!(i32).range(3..))]
    shutdown_fd: Option<i32>,
    /// Time allowed for the entire stop exchange in milliseconds.
    #[arg(long, hide = true, requires = "shutdown_fd", value_parser = clap::value_parser!(u64).range(1..=30000))]
    shutdown_timeout_ms: Option<u64>,
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn parse_backend_env(raw: &str) -> anyhow::Result<Backend> {
    <Backend as ValueEnum>::from_str(raw, true)
        .map_err(|e| anyhow::anyhow!("invalid USB4_RDMA_BACKEND '{raw}': {e}"))
}

fn parse_routing_env(raw: &str) -> anyhow::Result<RoutingArg> {
    <RoutingArg as ValueEnum>::from_str(raw, true)
        .map_err(|e| anyhow::anyhow!("invalid USB4_RDMA_ROUTING '{raw}': {e}"))
}

fn parse_checksum_env(raw: &str) -> anyhow::Result<ChecksumArg> {
    <ChecksumArg as ValueEnum>::from_str(raw, true)
        .map_err(|e| anyhow::anyhow!("invalid USB4_RDMA_CHECKSUM '{raw}': {e}"))
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let config = cli
        .config
        .or_else(|| env_nonempty("USB4_RDMA_CONFIG").map(PathBuf::from));
    let node = if cli.node != 0 {
        cli.node
    } else if let Some(raw) = env_nonempty("USB4_RDMA_NODE") {
        raw.parse::<u32>()
            .map_err(|e| anyhow::anyhow!("invalid USB4_RDMA_NODE '{raw}': {e}"))?
    } else {
        0
    };
    let socket = cli
        .socket
        .or_else(|| env_nonempty("USB4_RDMA_SOCKET").map(PathBuf::from));
    let backend = match cli.backend {
        Some(b) => Some(b),
        None => env_nonempty("USB4_RDMA_BACKEND")
            .map(|s| parse_backend_env(&s))
            .transpose()?,
    };
    let peers: Vec<String> = if !cli.peers.is_empty() {
        cli.peers
    } else if let Some(raw) = env_nonempty("USB4_RDMA_PEER") {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect()
    } else {
        Vec::new()
    };
    let routing = match cli.routing {
        Some(r) => r.policy(),
        None => env_nonempty("USB4_RDMA_ROUTING")
            .map(|s| parse_routing_env(&s))
            .transpose()?
            .map_or(RoutingPolicy::Ecmp, RoutingArg::policy),
    };
    let checksum = if cli.checksum != ChecksumArg::Header {
        cli.checksum
    } else if let Some(raw) = env_nonempty("USB4_RDMA_CHECKSUM") {
        parse_checksum_env(&raw)?
    } else {
        ChecksumArg::Header
    };
    let default_max_mr = 2usize * 1024 * 1024 * 1024;
    let max_mr_bytes = if cli.max_mr_bytes != default_max_mr {
        cli.max_mr_bytes
    } else if let Some(raw) = env_nonempty("USB4_RDMA_MAX_MR_BYTES") {
        parse_byte_size_usize(&raw)
            .map_err(|e| anyhow::anyhow!("invalid USB4_RDMA_MAX_MR_BYTES '{raw}': {e}"))?
    } else {
        default_max_mr
    };
    let oob_iface = cli
        .oob_iface
        .or_else(|| env_nonempty("USB4_RDMA_OOB_IFACE"));
    let streams = match cli.streams {
        Some(n) => Some(usize::from(n)),
        None => env_nonempty("USB4_RDMA_STREAMS")
            .map(|raw| {
                raw.parse::<usize>()
                    .ok()
                    .filter(|&n| (1..=8).contains(&n))
                    .ok_or_else(|| {
                        anyhow::anyhow!("invalid USB4_RDMA_STREAMS '{raw}' (expected 1..=8)")
                    })
            })
            .transpose()?,
    };
    let usb4_ip_uring = cli.usb4_ip_uring.unwrap_or(false);
    let usb4_ip_express = match cli.usb4_ip_express {
        Some(v) => v,
        None => !env_nonempty("USB4_RDMA_USB4_IP_EXPRESS")
            .is_some_and(|v| matches!(v.as_str(), "0" | "false" | "off")),
    };

    cmd_serve(ServeOpts {
        config: config.as_deref(),
        node,
        socket,
        backend,
        emulated_dir: cli.emulated_dir.as_deref(),
        endpoints: &cli.endpoints,
        peers: &peers,
        routing,
        expect_nodes: cli.expect_nodes.map(usize::from),
        listen_port: cli.listen_port,
        rdma_device: cli.rdma_device.as_deref(),
        epoch: cli.epoch,
        configfs: &cli.configfs,
        max_mr_bytes,
        sqpoll: cli.sqpoll,
        spin_us: cli.spin_us,
        checksum,
        cpu_dma_latency_us: cli.cpu_dma_latency_us,
        allow_cstates: cli.allow_cstates,
        oob_iface,
        oob_subnet: cli.oob_subnet,
        oob_mtu: cli.oob_mtu,
        oob_no_configure: cli.oob_no_configure,
        active_probe_us: cli.active_probe_us,
        threaded: cli.threaded,
        pin_cores: cli.pin_cores,
        streams,
        usb4_ip_uring,
        usb4_ip_express,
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
    peers: &'a [String],
    routing: RoutingPolicy,
    expect_nodes: Option<usize>,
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
    streams: Option<usize>,
    usb4_ip_uring: bool,
    usb4_ip_express: bool,
    shutdown_fd: Option<i32>,
    shutdown_timeout_ms: Option<u64>,
}

fn cmd_serve(opts: ServeOpts<'_>) -> anyhow::Result<()> {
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
            || matches!(backend, Backend::Rdma | Backend::Usb4Ip)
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

#[cfg(test)]
mod tests {
    use super::cluster::{
        ClusterOpts, LocalTarget, discover_configfs_endpoints, resolve_serve_cluster,
        synthesize_two_node_cluster,
    };
    use super::links::native_device;
    use super::*;
    use usb4_stream_hal::auto::NegotiateMode;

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
            ("usb4-ip", Backend::Usb4Ip),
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
            resolve_serve_cluster(ClusterOpts {
                config: None,
                node: 2,
                backend: Backend::Emulated,
                endpoints: &[],
                peer: None,
                listen_port: usb4_ip::DEFAULT_TCP_PORT,
                rdma_device: None,
                epoch: 1,
                configfs: Path::new("/nonexistent"),
            })
            .is_err()
        );
        assert!(
            resolve_serve_cluster(ClusterOpts {
                config: None,
                node: 0,
                backend: Backend::Emulated,
                endpoints: &[],
                peer: None,
                listen_port: usb4_ip::DEFAULT_TCP_PORT,
                rdma_device: None,
                epoch: 0,
                configfs: Path::new("/nonexistent"),
            })
            .is_err()
        );
        let (peer_c, peer_eps) = resolve_serve_cluster(ClusterOpts {
            config: None,
            node: 1,
            backend: Backend::Auto,
            endpoints: &[],
            peer: Some("169.254.1.1"),
            listen_port: 19450,
            rdma_device: None,
            epoch: 7,
            configfs: Path::new("/nonexistent"),
        })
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
        assert_eq!(default_cli.streams, None);
        assert_eq!(default_cli.usb4_ip_uring, None);
        assert_eq!(default_cli.usb4_ip_express, None);

        let multi = Cli::try_parse_from([
            "usb4-rdmad",
            "--streams",
            "4",
            "--usb4-ip-uring",
            "false",
            "--usb4-ip-express",
            "false",
        ])
        .unwrap();
        assert_eq!(multi.streams, Some(4));
        assert_eq!(multi.usb4_ip_uring, Some(false));
        assert_eq!(multi.usb4_ip_express, Some(false));
        assert!(Cli::try_parse_from(["usb4-rdmad", "--streams", "0"]).is_err());
        assert!(Cli::try_parse_from(["usb4-rdmad", "--streams", "9"]).is_err());

        assert!(
            Cli::try_parse_from(["usb4-rdmad", "--allow-cstates", "--cpu-dma-latency-us", "0"])
                .is_err()
        );
    }
}
