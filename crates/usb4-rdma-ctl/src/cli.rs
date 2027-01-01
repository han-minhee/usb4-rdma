use clap::{Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[cfg(feature = "bench")]
use super::bench;

const AFTER_HELP: &str = "\
Quick start:
  usb4-rdma-ctl doctor --json               Inspect USB4/Thunderbolt topology & driver readiness
  usb4-rdma-ctl init --apply                Provision USB4STREAM ConfigFS endpoints
  usb4-rdma-ctl monitor --links             Query live daemon readiness and link counters
  usb4-rdma-ctl topology generate chain --nodes 2
  usb4-rdma-ctl completions bash            Generate shell completions
";

#[derive(Parser)]
#[command(
    name = "usb4-rdma-ctl",
    version,
    about = "USB4 RDMA link management, monitoring, and benchmarks",
    styles = super::output::clap_styles(),
    after_help = AFTER_HELP,
)]
pub(super) struct Cli {
    /// Emit machine-readable JSON output where supported.
    #[arg(long, global = true, default_value_t = false)]
    pub(super) json: bool,
    /// Suppress non-essential output.
    #[arg(short = 'q', long, global = true, default_value_t = false)]
    pub(super) quiet: bool,
    /// Increase diagnostic output verbosity.
    #[arg(short = 'v', long, global = true, default_value_t = false)]
    pub(super) verbose: bool,
    #[command(subcommand)]
    pub(super) command: Command,
}

#[derive(Subcommand)]
pub(super) enum Command {
    /// Run raw stream, RDMA, and AllReduce benchmarks.
    #[cfg(feature = "bench")]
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
    /// Preview, apply, or tear down USB4STREAM ConfigFS endpoint provisioning.
    Init {
        /// Thunderbolt stream service ID from `doctor` (auto-selected when only one exists).
        #[arg(long, conflicts_with = "all")]
        service: Option<String>,
        /// Provision, reset, or tear down every supported USB4STREAM service discovered in sysfs.
        #[arg(long, conflicts_with = "service")]
        all: bool,
        /// ConfigFS endpoint name (max 8 bytes).
        #[arg(long, default_value = "u4rd")]
        name: String,
        /// Inbound HopID (-1 to auto-allocate).
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        in_hopid: i32,
        /// Outbound HopID (-1 to auto-allocate).
        #[arg(long, default_value_t = -1, allow_hyphen_values = true)]
        out_hopid: i32,
        /// Enable kernel ring polling on this endpoint.
        #[arg(long)]
        busy_poll: bool,
        /// Tear down any existing ConfigFS endpoint before applying (resets USB4 hop credits).
        #[arg(long)]
        reset: bool,
        /// Remove the endpoint directory instead of provisioning it.
        #[arg(long, conflicts_with = "reset")]
        teardown: bool,
        /// Write the ConfigFS attributes instead of only printing a preview.
        #[arg(long)]
        apply: bool,
        /// Kernel DMA ring entry count.
        #[arg(long, default_value_t = 256, help_heading = "Advanced")]
        ring_size: u32,
        /// Interrupt moderation in nanoseconds (Linux `io_uring` requires 0).
        #[arg(long, default_value_t = 0, help_heading = "Advanced")]
        throttling_ns: u32,
        /// USB4STREAM ConfigFS root directory.
        #[arg(
            long,
            default_value = "/sys/kernel/config/thunderbolt/stream",
            help_heading = "Advanced"
        )]
        configfs: PathBuf,
        /// Thunderbolt sysfs root directory for `--service` auto-detection.
        #[arg(
            long,
            default_value = "/sys/bus/thunderbolt/devices",
            help_heading = "Advanced"
        )]
        sysfs: PathBuf,
    },
    /// Preview, apply, or tear down Linux 7.5+ USB4STREAM ConfigFS hardware-hop coupling.
    Couple {
        /// ConfigFS coupling entry name.
        name: String,
        /// First remote stream service ID (e.g. `0-1.0`).
        #[arg(required_unless_present = "teardown")]
        left: Option<String>,
        /// Second remote stream service ID (e.g. `1-1.0`).
        #[arg(required_unless_present = "teardown")]
        right: Option<String>,
        /// Tear down existing coupling before recreating it (resets hop credits).
        #[arg(long)]
        reset: bool,
        /// Remove the coupling directory instead of creating it.
        #[arg(long, conflicts_with = "reset")]
        teardown: bool,
        /// Write the ConfigFS coupling attributes instead of only printing a preview.
        #[arg(long)]
        apply: bool,
        /// USB4STREAM ConfigFS root directory.
        #[arg(
            long,
            default_value = "/sys/kernel/config/thunderbolt/stream",
            help_heading = "Advanced"
        )]
        configfs: PathBuf,
    },
    /// Query live daemon readiness and frame/payload counters.
    Monitor {
        /// Local IPC socket path (defaults to `$USB4_RDMA_SOCKET` or runtime dir).
        #[arg(short = 's', long)]
        socket: Option<PathBuf>,
        /// Include per-link payload counters in local config link order.
        #[arg(short = 'l', long)]
        links: bool,
    },
    /// Generate or inspect cluster topology files.
    #[command(subcommand)]
    Topology(TopologyCommand),
    /// Generate shell completion scripts (bash, zsh, fish, powershell).
    Completions {
        /// Target shell.
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum TopologyKind {
    Chain,
    Ring,
    Mesh,
    Star,
    Tree,
    Grid,
    Torus,
    SkipChain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum TopologyTransportArg {
    Usb4stream,
    Auto,
    Rdma,
    Usb4Ip,
    Emulated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum TopologyRoutingArg {
    Ecmp,
    Wcmp,
    MaxBandwidth,
}

impl TopologyRoutingArg {
    pub(super) const fn policy(self) -> usb4_rdma_core::RoutingPolicy {
        match self {
            Self::Ecmp => usb4_rdma_core::RoutingPolicy::Ecmp,
            Self::Wcmp => usb4_rdma_core::RoutingPolicy::Wcmp,
            Self::MaxBandwidth => usb4_rdma_core::RoutingPolicy::MaxBandwidth,
        }
    }
}

#[derive(Subcommand)]
pub(super) enum TopologyCommand {
    /// Generate a cluster topology TOML configuration.
    Generate {
        /// Topology family (chain, ring, mesh, star, tree, grid, torus, or skip-chain).
        #[arg(value_enum)]
        kind: TopologyKind,
        /// Number of nodes (2..=256; >= 3 for ring/star; 2..=64 for mesh; >= 4 for skip-chain).
        #[arg(long, default_value_t = 3)]
        nodes: usize,
        /// Branching factor for `tree` topologies (>= 2).
        #[arg(long, default_value_t = 2)]
        branching: usize,
        /// Row count for `grid` and `torus` topologies (>= 2).
        #[arg(long, default_value_t = 2)]
        rows: usize,
        /// Column count for `grid` and `torus` topologies (>= 2).
        #[arg(long, default_value_t = 2)]
        cols: usize,
        /// Skip edge stride for `skip-chain` topologies (2 <= stride < nodes).
        #[arg(long, default_value_t = 2)]
        skip_stride: usize,
        /// Parallel links per hop.
        #[arg(long, default_value_t = 1)]
        links_per_hop: usize,
        /// Per-link speed in Mbit/s.
        #[arg(long, default_value_t = 40000)]
        speed_mbps: u32,
        /// Optional comma-separated link speeds in Mbit/s (cycles across links).
        #[arg(long, value_name = "CSV")]
        hop_speeds: Option<String>,
        /// Optional directional asymmetric link speeds as `A_TO_B:B_TO_A` in Mbit/s (e.g. `120000:40000`).
        #[arg(long, value_name = "A_TO_B:B_TO_A")]
        asymmetric_speed: Option<String>,
        /// Fabric routing policy (`ecmp`, `wcmp`, or `max-bandwidth`).
        #[arg(long, value_enum, default_value_t = TopologyRoutingArg::Ecmp)]
        routing: TopologyRoutingArg,
        /// Optional sub-lane TCP stream count per link (`1..=8`).
        #[arg(long, value_parser = clap::value_parser!(u8).range(1..=8))]
        streams: Option<u8>,
        /// Endpoint URI scheme to populate in generated links.
        #[arg(long, value_enum, default_value_t = TopologyTransportArg::Usb4stream)]
        transport: TopologyTransportArg,
        /// Per-VC link queue depth (2..=256).
        #[arg(long, default_value_t = 64)]
        queue_depth: usize,
        /// Handshake and heartbeat timeout in milliseconds.
        #[arg(long, default_value_t = 10000)]
        timeout_ms: u64,
        /// Immutable cluster session epoch (> 0).
        #[arg(long, default_value_t = 1)]
        epoch: u64,
    },
    /// Validate a topology TOML and report shortest-path ECMP routes and virtual channels.
    Inspect {
        /// Cluster topology TOML file.
        config: PathBuf,
    },
}
