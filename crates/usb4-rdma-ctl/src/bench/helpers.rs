use anyhow::{Context as _, Result, ensure};
use clap::{Subcommand, ValueEnum};
use proto::{ControlReq, ControlResp, recv_json, send_json};
use stats::{
    AllReduceResult, BandwidthResult, BenchReport, DuplexTiming, IdleWakeResult, LatencyResult,
    MixedResult, VerifyResult, print_report, summarize_latency,
};
use std::{
    io::{BufReader, Read, Write},
    net::{IpAddr, SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use usb4_rdma_core::{
    AccessFlags, CompletionQueue, Context, EndpointHandle, Listener, OwnedMr, ProtectionDomain,
    QueuePair, WcOpcode, WcStatus,
};

#[allow(unused_imports)]
use super::client::*;
#[allow(unused_imports)]
use super::server::*;
#[allow(unused_imports)]
use super::*;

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
        #[arg(short = 's', long, alias = "rdma-socket")]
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
        #[arg(short = 'p', long)]
        peer: String,
        /// Local `usb4-rdma-ctl` IPC socket path (defaults to `$USB4_RDMA_SOCKET` or runtime dir).
        #[arg(short = 's', long, alias = "rdma-socket")]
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
        #[arg(short = 'o', long)]
        json: Option<PathBuf>,
    },
}

#[inline]
pub(super) fn sum_f32_le_slice(local: &[f32], recv_bytes: &[u8], out: &mut [f32]) {
    #[cfg(target_endian = "little")]
    {
        // SAFETY: only reads aligned f32 elements when prefix and suffix are empty;
        // fallback below handles any unaligned offsets safely.
        let (prefix, aligned, suffix) = unsafe { recv_bytes.align_to::<f32>() };
        if prefix.is_empty() && suffix.is_empty() && aligned.len() == local.len() {
            for ((dst, &a), &b) in out.iter_mut().zip(local).zip(aligned) {
                *dst = a + b;
            }
            return;
        }
    }
    for ((dst, &a), chunk) in out
        .iter_mut()
        .zip(local)
        .zip(recv_bytes.as_chunks::<4>().0.iter())
    {
        *dst = a + f32::from_le_bytes(*chunk);
    }
}

pub(super) fn parse_sizes(s: &str) -> Result<Vec<usize>> {
    s.split(',')
        .map(|field| crate::parse_byte_size_usize(field).map_err(anyhow::Error::msg))
        .collect()
}

pub(super) fn parse_positive_counts(s: &str) -> Result<Vec<usize>> {
    s.split(',')
        .map(|field| {
            let count = field
                .trim()
                .parse::<usize>()
                .context("expected a positive element count")?;
            ensure!(count > 0, "element counts must be positive");
            Ok(count)
        })
        .collect()
}

pub(super) const MAX_BENCH_BYTES: usize = 256 * 1024 * 1024;

pub(super) const DATA_ACCEPT_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) fn normalize_peer(peer: &str) -> String {
    let trimmed = peer.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        if rest.contains("]:") {
            return trimmed.to_string();
        }
        return format!("{trimmed}:19400");
    }
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => format!("{v4}:19400"),
            IpAddr::V6(v6) => format!("[{v6}]:19400"),
        };
    }
    if trimmed.contains(':') {
        trimmed.to_string()
    } else {
        format!("{trimmed}:19400")
    }
}

pub(super) fn accept_data(listener: &TcpListener, expected_ip: IpAddr) -> Result<TcpStream> {
    listener.set_nonblocking(true)?;
    let start = Instant::now();
    loop {
        match listener.accept() {
            Ok((stream, addr)) => {
                let _ = listener.set_nonblocking(false);
                stream.set_nonblocking(false)?;
                ensure!(
                    addr.ip() == expected_ip,
                    "data connection IP mismatch: got {} expected {expected_ip}",
                    addr.ip()
                );
                setup_tcp_stream(&stream)?;
                return Ok(stream);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                ensure!(
                    start.elapsed() < DATA_ACCEPT_TIMEOUT,
                    "timed out waiting for benchmark data connection"
                );
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(e) => {
                let _ = listener.set_nonblocking(false);
                return Err(e.into());
            }
        }
    }
}

pub(super) fn fill_pattern(buf: &mut [u8], seed: u8) {
    for (i, b) in buf.iter_mut().enumerate() {
        *b = seed.wrapping_add((i.wrapping_mul(31) & 0xFF) as u8);
    }
}

pub(super) fn setup_tcp_stream(s: &TcpStream) -> Result<()> {
    s.set_nodelay(true)?;
    s.set_read_timeout(Some(Duration::from_secs(30)))?;
    s.set_write_timeout(Some(Duration::from_secs(30)))?;
    Ok(())
}

pub(super) struct RdmaPeer {
    pub(super) ctx: Context,
    pub(super) pd: ProtectionDomain,
    pub(super) cq: CompletionQueue,
    pub(super) qp: QueuePair,
    pub(super) mr: OwnedMr,
    pub(super) dummy_mr: OwnedMr,
    pub(super) remote_rkey: u64,
    pub(super) remote_mr_len: usize,
    pub(super) listener: Option<Listener>,
    pub(super) server_handle: Option<EndpointHandle>,
}

pub(super) const VERIFY_BOUNDARY_SIZES: &[usize] = &[
    1, 63, 64, 65, 4095, 4096, 4097, 65_536, 1_048_576, 1_048_591, 2_097_165,
];

pub(super) const VERIFY_IMM_SEQ: &[u64] = &[0xDEAD_0001, 0xDEAD_0002, 0xDEAD_FFFF];

pub(super) fn rdma_counters(r: &RdmaPeer) -> Result<(u64, u64)> {
    let s = r.ctx.stats()?;
    Ok((s.tx_payload_bytes, s.rx_payload_bytes))
}

pub(super) fn rdma_delta(r: &RdmaPeer, start: (u64, u64)) -> Result<(u64, u64)> {
    let end = rdma_counters(r)?;
    Ok((end.0.saturating_sub(start.0), end.1.saturating_sub(start.1)))
}

pub(super) fn write_pattern_mr(mr: &OwnedMr, off: usize, size: usize, seed: u8) -> Result<u32> {
    let mut buf = vec![0u8; size];
    fill_pattern(&mut buf, seed);
    mr.write_bytes(off, &buf)?;
    Ok(crc32fast::hash(&buf))
}

pub(super) fn read_crc_mr(mr: &OwnedMr, off: usize, size: usize) -> Result<u32> {
    let mut buf = vec![0u8; size];
    mr.read_bytes(off, &mut buf)?;
    Ok(crc32fast::hash(&buf))
}

pub(super) fn send_done(writer: &mut TcpStream, crc32: u32, bytes: u64) -> Result<()> {
    send_json(writer, &ControlResp::Done { crc32, bytes })
}

pub(super) fn drive_pipelined_cq(
    cq: &CompletionQueue,
    iters: usize,
    depth: usize,
    mut post: impl FnMut(usize) -> Result<()>,
    mut check: impl FnMut(&usb4_rdma_core::WorkCompletion) -> Result<()>,
) -> Result<()> {
    let depth = depth.max(1);
    let mut posted = 0usize;
    let mut completed = 0usize;
    while completed < iters {
        while posted < iters && posted - completed < depth {
            post(posted)?;
            posted += 1;
        }
        let wc = cq.poll_blocking(Duration::from_secs(30))?;
        check(&wc)?;
        completed += 1;
    }
    Ok(())
}

pub(super) fn tcp_allreduce_round(
    data: &mut TcpStream,
    send_bytes: &[u8],
    recv_bytes: &mut [u8],
    local_vals: &[f32],
    out_vals: &mut [f32],
) -> Result<()> {
    let mut tx = data.try_clone()?;
    std::thread::scope(|s| -> Result<()> {
        let t = s.spawn(|| -> Result<()> {
            tx.write_all(send_bytes)?;
            Ok(())
        });
        data.read_exact(recv_bytes)?;
        t.join().expect("allreduce tcp tx")?;
        Ok(())
    })?;
    sum_f32_le_slice(local_vals, recv_bytes, out_vals);
    Ok(())
}

pub(super) fn rdma_allreduce_round(
    r: &RdmaPeer,
    round: usize,
    base_wr: u64,
    bytes: usize,
    imm: u64,
    local_vals: &[f32],
    out_vals: &mut [f32],
) -> Result<()> {
    let needed = bytes
        .checked_mul(3)
        .ok_or_else(|| anyhow::anyhow!("AllReduce buffer size overflow"))?;
    ensure!(
        needed <= r.mr.len(),
        "MR must hold send + double-buffered recv halves"
    );
    let recv_off = bytes + (round % 2) * bytes;
    r.qp.post_recv(base_wr, &r.dummy_mr, 0..16, 0)?;
    r.qp.post_rdma_write_imm(
        base_wr + 1,
        &r.mr,
        0..bytes,
        r.remote_rkey,
        recv_off as u64,
        imm,
    )?;
    let mut got_send = false;
    let mut got_recv = false;
    while !(got_send && got_recv) {
        let wc = r.cq.poll_blocking(Duration::from_secs(30))?;
        ensure!(
            wc.status == WcStatus::Success,
            "RDMA AllReduce error: {wc:?}"
        );
        match wc.opcode {
            WcOpcode::RdmaWrite => got_send = true,
            WcOpcode::RecvRdmaWithImm => got_recv = true,
            other => anyhow::bail!("unexpected opcode {other:?}"),
        }
    }
    // SAFETY: completion of RecvRdmaWithImm guarantees remote write to [recv_off..recv_off+bytes]
    // has landed in the shared MR before this read; `bytes * 3 <= r.mr.len()` checked above.
    let recv_slice = unsafe { std::slice::from_raw_parts(r.mr.as_ptr().add(recv_off), bytes) };
    sum_f32_le_slice(local_vals, recv_slice, out_vals);
    Ok(())
}

pub(super) fn alloc_rdma_base(
    sock: &std::path::Path,
    mr_bytes: usize,
) -> Result<(Context, ProtectionDomain, CompletionQueue, OwnedMr, OwnedMr)> {
    let ctx = Context::open(sock).with_context(|| format!("open RDMA {}", sock.display()))?;
    let pd = ctx.alloc_pd();
    let cq = ctx.create_cq()?;
    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let mr = pd.alloc_mr(mr_bytes, all)?;
    let dummy_mr = pd.alloc_mr(64, all)?;
    Ok((ctx, pd, cq, mr, dummy_mr))
}

pub(super) fn poll_send_recv(
    cq: &CompletionQueue,
    send_wr: u64,
    recv_wr: u64,
    idle: bool,
    label: &str,
) -> Result<usb4_rdma_core::WorkCompletion> {
    let mut got_send = false;
    let mut recv_wc = None;
    while !(got_send && recv_wc.is_some()) {
        let wc = if idle {
            cq.poll_blocking_idle(Duration::ZERO, Some(Duration::from_secs(30)))?
        } else {
            cq.poll_blocking(Duration::from_secs(30))?
        };
        ensure!(
            wc.status == WcStatus::Success,
            "{label} completion failed: {wc:?}"
        );
        if wc.wr_id == send_wr && wc.opcode == WcOpcode::Send {
            got_send = true;
        } else if wc.wr_id == recv_wr && wc.opcode == WcOpcode::Recv {
            recv_wc = Some(wc);
        } else {
            anyhow::bail!("unexpected {label} completion: {wc:?}");
        }
    }
    Ok(recv_wc.expect("recv completion"))
}

impl AllReduceResult {
    pub(super) fn from_samples(
        transport: &str,
        elems: usize,
        bytes: usize,
        iters: usize,
        samples: &mut [f64],
        (rdma_tx_bytes_delta, rdma_rx_bytes_delta): (u64, u64),
    ) -> Self {
        let (_, p50_us, _, p99_us, mean_us) = summarize_latency(samples);
        Self {
            transport: transport.into(),
            elems,
            bytes,
            iters,
            mean_us,
            p50_us,
            p99_us,
            algbw_gbytes_per_sec: (bytes as f64) / (mean_us * 1e-6).max(1e-9) / 1e9,
            rdma_tx_bytes_delta,
            rdma_rx_bytes_delta,
        }
    }
}

impl LatencyResult {
    pub(super) fn from_samples(
        transport: &str,
        op: &str,
        size_bytes: usize,
        iters: usize,
        samples: &mut [f64],
        (rdma_tx_bytes_delta, rdma_rx_bytes_delta): (u64, u64),
    ) -> Self {
        let (min_us, p50_us, p95_us, p99_us, mean_us) = summarize_latency(samples);
        Self {
            transport: transport.into(),
            op: op.into(),
            size_bytes,
            iters,
            min_us,
            p50_us,
            p95_us,
            p99_us,
            mean_us,
            rdma_tx_bytes_delta,
            rdma_rx_bytes_delta,
        }
    }
}

impl BandwidthResult {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn from_transfer(
        transport: &str,
        op: &str,
        size_bytes: usize,
        iters: usize,
        total_bytes: u64,
        elapsed_secs: f64,
        verified_crc32: u32,
        duplex_timing: Option<DuplexTiming>,
        inflight: Option<usize>,
        (rdma_tx_bytes_delta, rdma_rx_bytes_delta): (u64, u64),
    ) -> Self {
        let elapsed_secs = elapsed_secs.max(1e-9);
        Self {
            transport: transport.into(),
            op: op.into(),
            size_bytes,
            iters,
            total_bytes,
            elapsed_secs,
            gbytes_per_sec: (total_bytes as f64) / elapsed_secs / 1e9,
            gib_per_sec: (total_bytes as f64) / elapsed_secs / (1024.0 * 1024.0 * 1024.0),
            gbits_per_sec: (total_bytes as f64) * 8.0 / elapsed_secs / 1e9,
            verified_crc32,
            duplex_timing,
            inflight,
            ops_per_sec: Some((iters as f64) / elapsed_secs),
            rdma_tx_bytes_delta,
            rdma_rx_bytes_delta,
        }
    }
}

pub(super) fn poll_exact(
    cq: &CompletionQueue,
    expected_wr_id: u64,
) -> Result<usb4_rdma_core::WorkCompletion> {
    let wc = cq.poll_blocking(Duration::from_secs(30))?;
    ensure!(
        wc.status == WcStatus::Success,
        "RDMA work completion failed: wr_id={} status={:?} opcode={:?}",
        wc.wr_id,
        wc.status,
        wc.opcode
    );
    ensure!(
        wc.wr_id == expected_wr_id,
        "unexpected wr_id: got {} expected {}",
        wc.wr_id,
        expected_wr_id
    );
    Ok(wc)
}
