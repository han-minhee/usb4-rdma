use clap::{Parser, ValueEnum};
use std::path::{Path, PathBuf};
use usb4_rdma_core::{ChecksumMode, RoutingPolicy};
use usb4_rdma_ctl::common::parse_byte_size_usize;
use usb4_stream_hal::usb4_ip;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum RoutingArg {
    /// Equal-cost multi-path striping across shortest paths.
    Ecmp,
    /// Bandwidth-weighted multi-path striping across shortest/widest paths.
    Wcmp,
    /// Maximize directional bottleneck bandwidth (may pick higher-speed multi-hop paths).
    MaxBandwidth,
}

impl RoutingArg {
    pub(super) const fn policy(self) -> RoutingPolicy {
        match self {
            Self::Ecmp => RoutingPolicy::Ecmp,
            Self::Wcmp => RoutingPolicy::Wcmp,
            Self::MaxBandwidth => RoutingPolicy::MaxBandwidth,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum ChecksumArg {
    /// Validate frame headers only (rely on USB4 RS-FEC, Transport HEC, and PCIe LCRC for bulk payloads).
    Header,
    /// Validate full header + payload software CRC32 on every frame.
    Full,
}

impl ChecksumArg {
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Header => "header",
            Self::Full => "full",
        }
    }

    pub(super) const fn mode(self) -> ChecksumMode {
        match self {
            Self::Header => ChecksumMode::HeaderOnly,
            Self::Full => ChecksumMode::FullPayload,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum Backend {
    /// Automatically pick the fastest compatible transport (USB4STREAM -> Thunderbolt RDMA -> USB4-IP).
    Auto,
    /// Linux USB4STREAM readiness polling (keeps endpoint moderation).
    Usb4,
    /// Linux USB4STREAM kernel busy-polling (`busy_poll=1`).
    Usb4BusyPoll,
    /// Native RDMA Verbs (macOS Thunderbolt RDMA via `librdma`, or Linux `libibverbs`).
    Rdma,
    /// Windows 11 `microsoft/windows-usb4-rdma` NDv2 (`ndprov.dll`) two-sided RDMA.
    Nd2,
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
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Usb4 => "usb4",
            Self::Usb4BusyPoll => "usb4-busy-poll",
            Self::Rdma => "rdma",
            Self::Nd2 => "nd2",
            Self::Usb4Ip => "usb4-ip",
            Self::Emulated => "emulated (software only)",
            Self::Uring => "uring",
            Self::EmulatedUring => "emulated uring (software only)",
        }
    }

    pub(super) const fn defaults(self) -> (u64, u64, bool) {
        match self {
            Self::Auto | Self::Rdma | Self::Nd2 | Self::Usb4Ip => (200, 200, true),
            Self::Usb4 | Self::Uring => (200, 100, true),
            Self::Usb4BusyPoll => (500, 50, true),
            Self::Emulated | Self::EmulatedUring => (0, 1000, false),
        }
    }
}

pub(super) fn resolve_backend(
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
pub(super) struct Cli {
    /// Cluster topology TOML file (omit for zero-config two-node mode).
    #[arg(short = 'c', long)]
    pub(super) config: Option<PathBuf>,
    /// Local node ID (`0` or `1` in zero-config mode, or from `--config`).
    #[arg(short = 'n', long, default_value_t = 0)]
    pub(super) node: u32,
    /// Local IPC socket path (defaults to `$USB4_RDMA_SOCKET` or runtime dir).
    #[arg(short = 's', long)]
    pub(super) socket: Option<PathBuf>,
    /// Transport backend (defaults to `emulated` with `--emulated-dir`, else `auto`).
    #[arg(short = 'b', long, value_enum)]
    pub(super) backend: Option<Backend>,
    /// Directory for software-emulated links (implies `--backend emulated`).
    #[arg(long)]
    pub(super) emulated_dir: Option<PathBuf>,
    /// Explicit endpoint path(s) or URIs (`auto://...`, `rdma://...`, `usb4-ip://...`) for zero-config two-node mode.
    #[arg(
        short = 'e',
        long = "endpoint",
        value_name = "SPEC",
        conflicts_with = "config"
    )]
    pub(super) endpoints: Vec<String>,
    /// Peer IP, `host[:port]`, or repeatable `<peer_id>=<endpoint>` for zero-config multi-node discovery.
    #[arg(
        long = "peer",
        value_name = "HOST[:PORT]|ID=SPEC",
        conflicts_with_all = ["config", "endpoints"]
    )]
    pub(super) peers: Vec<String>,
    /// Routing policy for zero-config multi-peer discovery (`ecmp`, `wcmp`, `max-bandwidth`).
    #[arg(long, value_enum, conflicts_with = "config")]
    pub(super) routing: Option<RoutingArg>,
    /// Minimum expected node count before closing multi-peer `U4LS` topology discovery.
    #[arg(long, value_parser = clap::value_parser!(u16).range(2..=256), conflicts_with = "config")]
    pub(super) expect_nodes: Option<u16>,
    /// TCP listen/bootstrap port for zero-config USB4-IP / Thunderbolt RDMA mode.
    #[arg(long, default_value_t = usb4_ip::DEFAULT_TCP_PORT)]
    pub(super) listen_port: u16,
    /// Optional RDMA Verbs device name override (e.g. `rdma_en1`).
    #[arg(long, value_name = "DEV", help_heading = "Tuning")]
    pub(super) rdma_device: Option<String>,
    /// Cluster epoch for zero-config two-node mode.
    #[arg(long, default_value_t = 1, conflicts_with = "config")]
    pub(super) epoch: u64,
    /// USB4STREAM ConfigFS root for zero-config endpoint discovery.
    #[arg(
        long,
        default_value = "/sys/kernel/config/thunderbolt/stream",
        help_heading = "Advanced"
    )]
    pub(super) configfs: PathBuf,
    /// Maximum total bytes of daemon-mapped client remote MRs (accepts K/M/G suffixes).
    #[arg(
        long,
        default_value = "2G",
        value_parser = parse_byte_size_usize,
        help_heading = "Tuning"
    )]
    pub(super) max_mr_bytes: usize,
    /// Enable `IORING_SETUP_SQPOLL` (requires `uring` or `emulated-uring`).
    #[arg(long, help_heading = "Tuning")]
    pub(super) sqpoll: bool,
    /// Post-progress spin budget in microseconds (usb4/uring: 200, busy-poll: 500, otherwise: 0).
    #[arg(long, value_parser = clap::value_parser!(u64).range(0..=1_000_000), help_heading = "Tuning")]
    pub(super) spin_us: Option<u64>,
    /// Wire CRC32 mode (`header` skips software payload hashing; `full` hashes payload bytes too).
    #[arg(long, value_enum, default_value_t = ChecksumArg::Header, help_heading = "Tuning")]
    pub(super) checksum: ChecksumArg,
    /// Hold `/dev/cpu_dma_latency` at `<us>` microseconds during daemon lifetime (default `0` for `usb4-busy-poll`).
    #[arg(long, value_name = "US", help_heading = "Tuning")]
    pub(super) cpu_dma_latency_us: Option<u32>,
    /// Disable automatic `/dev/cpu_dma_latency=0` locking under `usb4-busy-poll`.
    #[arg(long, conflicts_with = "cpu_dma_latency_us", help_heading = "Tuning")]
    pub(super) allow_cstates: bool,
    /// Optional layer-3 TUN interface name (e.g. `usb4-oob0`) multiplexed over `Kind::OobPacket`.
    #[arg(long, value_name = "IFNAME", help_heading = "Tuning")]
    pub(super) oob_iface: Option<String>,
    /// Three-octet IPv4 subnet prefix for `--oob-iface` (`<prefix>.(node+1)`).
    #[arg(long, default_value = "10.254.0", help_heading = "Tuning")]
    pub(super) oob_subnet: String,
    /// MTU in bytes for `--oob-iface`.
    #[arg(long, default_value_t = 1500, value_parser = clap::value_parser!(u16).range(68..=65535), help_heading = "Tuning")]
    pub(super) oob_mtu: u16,
    /// Skip automatic IPv4/MTU/UP netlink configuration on `--oob-iface`.
    #[arg(long, help_heading = "Tuning")]
    pub(super) oob_no_configure: bool,
    /// Active probe interval in microseconds (usb4/uring: 100, busy-poll: 50, otherwise: 1000).
    #[arg(long, value_parser = clap::value_parser!(u64).range(50..=1000), help_heading = "Tuning")]
    pub(super) active_probe_us: Option<u64>,
    /// Run each link on a dedicated I/O worker (default true for hardware and network backends).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    pub(super) threaded: Option<bool>,
    /// Pin the reactor and link workers to primary L3/CCD physical cores on Linux (or promote P-core QoS on macOS).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    pub(super) pin_cores: Option<bool>,
    /// Parallel TCP lanes to negotiate in zero-config USB4-IP / auto mode (`1..=8`; default `2`).
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..=8), help_heading = "Tuning")]
    pub(super) streams: Option<u8>,
    /// Use Linux `io_uring` direct zero-copy worker for USB4-IP TCP sockets (default false; opt-in on Linux with `uring`).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    pub(super) usb4_ip_uring: Option<bool>,
    /// Pair each zero-config USB4-IP lane with a dedicated express control TCP socket (default true).
    #[arg(long, action = clap::ArgAction::Set, help_heading = "Tuning")]
    pub(super) usb4_ip_express: Option<bool>,
    /// Wait for a coordinated stop on an inherited Unix stream descriptor.
    #[arg(long, hide = true, value_parser = clap::value_parser!(i32).range(3..))]
    pub(super) shutdown_fd: Option<i32>,
    /// Time allowed for the entire stop exchange in milliseconds.
    #[arg(long, hide = true, requires = "shutdown_fd", value_parser = clap::value_parser!(u64).range(1..=30000))]
    pub(super) shutdown_timeout_ms: Option<u64>,
}

pub(super) fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

pub(super) fn parse_backend_env(raw: &str) -> anyhow::Result<Backend> {
    <Backend as ValueEnum>::from_str(raw, true)
        .map_err(|e| anyhow::anyhow!("invalid USB4_RDMA_BACKEND '{raw}': {e}"))
}

pub(super) fn parse_routing_env(raw: &str) -> anyhow::Result<RoutingArg> {
    <RoutingArg as ValueEnum>::from_str(raw, true)
        .map_err(|e| anyhow::anyhow!("invalid USB4_RDMA_ROUTING '{raw}': {e}"))
}

pub(super) fn parse_checksum_env(raw: &str) -> anyhow::Result<ChecksumArg> {
    <ChecksumArg as ValueEnum>::from_str(raw, true)
        .map_err(|e| anyhow::anyhow!("invalid USB4_RDMA_CHECKSUM '{raw}': {e}"))
}

pub(super) struct ServeOpts<'a> {
    pub(super) config: Option<&'a Path>,
    pub(super) node: u32,
    pub(super) socket: Option<PathBuf>,
    pub(super) backend: Option<Backend>,
    pub(super) emulated_dir: Option<&'a Path>,
    pub(super) endpoints: &'a [String],
    pub(super) peers: &'a [String],
    pub(super) routing: RoutingPolicy,
    pub(super) expect_nodes: Option<usize>,
    pub(super) listen_port: u16,
    pub(super) rdma_device: Option<&'a str>,
    pub(super) epoch: u64,
    pub(super) configfs: &'a Path,
    pub(super) max_mr_bytes: usize,
    pub(super) sqpoll: bool,
    pub(super) spin_us: Option<u64>,
    pub(super) checksum: ChecksumArg,
    pub(super) cpu_dma_latency_us: Option<u32>,
    pub(super) allow_cstates: bool,
    pub(super) oob_iface: Option<String>,
    pub(super) oob_subnet: String,
    pub(super) oob_mtu: u16,
    pub(super) oob_no_configure: bool,
    pub(super) active_probe_us: Option<u64>,
    pub(super) threaded: Option<bool>,
    pub(super) pin_cores: Option<bool>,
    pub(super) streams: Option<usize>,
    pub(super) usb4_ip_uring: bool,
    pub(super) usb4_ip_express: bool,
    pub(super) shutdown_fd: Option<i32>,
    pub(super) shutdown_timeout_ms: Option<u64>,
}
