use clap::{Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum Suite {
    All,
    Latency,
    Bandwidth,
    Allreduce,
    SendBw,
    Mixed,
    IdleWake,
    Verify,
}

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum TransportSelect {
    Both,
    Rdma,
    Tcp,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Transfer and verify raw USB4STREAM bytes, independently of RDMA framing.
    Raw {
        /// ConfigFS endpoint directory.
        #[arg(short = 'e', long)]
        endpoint: PathBuf,
        /// Total bytes to transfer (accepts K/M/G suffixes).
        #[arg(long, default_value = "64M", value_parser = crate::parse_byte_size)]
        bytes: u64,
        /// Run as receiver and verify incoming pattern bytes.
        #[arg(long)]
        receive: bool,
        /// Use busy-poll (`busy_poll=1`) endpoint mapping.
        #[arg(long)]
        busy_poll: bool,
        /// Transfer timeout in seconds.
        #[arg(long, default_value_t = 30)]
        timeout_secs: u64,
    },
    /// Run benchmark responder on the peer node.
    Server {
        /// Control TCP bind address (e.g. `0.0.0.0:19400` or `198.51.100.2:19400`).
        #[arg(short = 'b', long, default_value = "0.0.0.0:19400")]
        bind: String,
        /// Local `usb4-rdma-ctl` IPC socket path (defaults to `$USB4_RDMA_SOCKET` or runtime dir).
        #[arg(short = 's', long)]
        socket: Option<PathBuf>,
        /// Pre-allocated RDMA memory region size (accepts K/M/G suffixes).
        #[arg(long, default_value = "64M", value_parser = crate::parse_byte_size_usize, help_heading = "Tuning")]
        mr_bytes: usize,
        /// Handle one client session and exit cleanly.
        #[arg(long)]
        once: bool,
    },
    /// Run benchmark initiator and compare USB4 RDMA vs Ethernet TCP.
    Client {
        /// Server control TCP address (`host[:port]`, default port `19400`).
        peer: String,
        /// Local `usb4-rdma-ctl` IPC socket path (defaults to `$USB4_RDMA_SOCKET` or runtime dir).
        #[arg(short = 's', long)]
        socket: Option<PathBuf>,
        /// Which benchmark suites to execute.
        #[arg(long, value_enum, default_value = "all")]
        suite: Suite,
        /// Which transports to benchmark.
        #[arg(long, value_enum, default_value = "both")]
        only: TransportSelect,
        /// Comma-separated latency message sizes (accepts K/M/G suffixes).
        #[arg(long, default_value = "64,4K,64K,256K,1M", help_heading = "Tuning")]
        lat_sizes: String,
        /// Comma-separated bandwidth message sizes (accepts K/M/G suffixes).
        #[arg(long, default_value = "64K,1M,4M,16M", help_heading = "Tuning")]
        bw_sizes: String,
        /// Comma-separated `f32` element counts for 2-node AllReduce.
        #[arg(long, default_value = "16384,262144,1048576", help_heading = "Tuning")]
        allreduce_elems: String,
        /// Measured latency iterations per size.
        #[arg(long, default_value_t = 100, help_heading = "Tuning")]
        lat_iters: usize,
        /// Warmup iterations before latency timing.
        #[arg(long, default_value_t = 10, help_heading = "Tuning")]
        warmup: usize,
        /// Target total bytes transferred per bandwidth test point (accepts K/M/G suffixes).
        #[arg(long, default_value = "128M", value_parser = crate::parse_byte_size, help_heading = "Tuning")]
        bw_total_bytes: u64,
        /// Local RDMA memory region size (accepts K/M/G suffixes).
        #[arg(long, default_value = "64M", value_parser = crate::parse_byte_size_usize, help_heading = "Tuning")]
        mr_bytes: usize,
        /// Concurrent in-flight RDMA requests during bandwidth/send-bw suites (1..=32).
        #[arg(long, default_value_t = 1, help_heading = "Tuning")]
        inflight: usize,
        /// Bulk RDMA_WRITE size for the `mixed` contention suite (accepts K/M/G suffixes).
        #[arg(long, default_value = "4M", value_parser = crate::parse_byte_size_usize, help_heading = "Tuning")]
        mixed_bulk_size: usize,
        /// Comma-separated latency message sizes for the `mixed` suite (accepts K/M/G suffixes).
        #[arg(long, default_value = "64,4K", help_heading = "Tuning")]
        mixed_lat_sizes: String,
        /// Idle sleep before each `idle-wake` ping-pong iteration in milliseconds.
        #[arg(long, default_value_t = 10, help_heading = "Tuning")]
        idle_ms: u64,
        /// Optional path to write structured JSON results.
        #[arg(short = 'o', long = "output")]
        output: Option<PathBuf>,
    },
}
