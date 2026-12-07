use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplexTiming {
    TransferCompletion,
    TransferAndRemoteCrc,
}

#[derive(Debug, Clone, Serialize)]
pub struct LatencyResult {
    pub transport: String,
    pub op: String,
    pub size_bytes: usize,
    pub iters: usize,
    pub min_us: f64,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub mean_us: f64,
    pub rdma_tx_bytes_delta: u64,
    pub rdma_rx_bytes_delta: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct BandwidthResult {
    pub transport: String,
    pub op: String,
    pub size_bytes: usize,
    pub iters: usize,
    pub total_bytes: u64,
    pub elapsed_secs: f64,
    pub gbytes_per_sec: f64,
    pub gib_per_sec: f64,
    pub gbits_per_sec: f64,
    pub verified_crc32: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duplex_timing: Option<DuplexTiming>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inflight: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ops_per_sec: Option<f64>,
    pub rdma_tx_bytes_delta: u64,
    pub rdma_rx_bytes_delta: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct AllReduceResult {
    pub transport: String,
    pub elems: usize,
    pub bytes: usize,
    pub iters: usize,
    pub mean_us: f64,
    pub p50_us: f64,
    pub p99_us: f64,
    pub algbw_gbytes_per_sec: f64,
    pub rdma_tx_bytes_delta: u64,
    pub rdma_rx_bytes_delta: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MixedResult {
    pub transport: String,
    pub bulk_size_bytes: usize,
    pub bulk_iters: usize,
    pub bulk_total_bytes: u64,
    pub bulk_gbytes_per_sec: f64,
    pub lat_size_bytes: usize,
    pub lat_iters: usize,
    pub lat_p50_us: f64,
    pub lat_p99_us: f64,
    pub lat_max_us: f64,
    pub rdma_tx_bytes_delta: u64,
    pub rdma_rx_bytes_delta: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct IdleWakeResult {
    pub transport: String,
    pub size_bytes: usize,
    pub idle_ms: u64,
    pub iters: usize,
    pub min_us: f64,
    pub p50_us: f64,
    pub p99_us: f64,
    pub mean_us: f64,
    pub rdma_tx_bytes_delta: u64,
    pub rdma_rx_bytes_delta: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct VerifyResult {
    pub check: String,
    pub size_bytes: usize,
    pub passed: bool,
    pub crc32: u32,
    pub detail: String,
    pub rdma_tx_bytes_delta: u64,
    pub rdma_rx_bytes_delta: u64,
}

#[derive(Debug, Serialize)]
pub struct BenchReport {
    pub peer: String,
    pub rdma_socket: Option<String>,
    pub latency: Vec<LatencyResult>,
    pub bandwidth: Vec<BandwidthResult>,
    pub allreduce: Vec<AllReduceResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mixed: Vec<MixedResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub idle_wake: Vec<IdleWakeResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub verify: Vec<VerifyResult>,
}

pub fn summarize_latency(samples_us: &mut [f64]) -> (f64, f64, f64, f64, f64) {
    assert!(!samples_us.is_empty());
    samples_us.sort_by(|a, b| a.total_cmp(b));
    let n = samples_us.len();
    let min = samples_us[0];
    let p50 = samples_us[n / 2];
    let p95 = samples_us[(n * 95 / 100).min(n - 1)];
    let p99 = samples_us[(n * 99 / 100).min(n - 1)];
    let mean = samples_us.iter().sum::<f64>() / n as f64;
    (min, p50, p95, p99, mean)
}

pub fn print_report(report: &BenchReport) {
    if !report.latency.is_empty() {
        println!(
            "\n=== Latency (us, half-RTT for ping-pong; full completion RTT for one-sided) ==="
        );
        println!(
            "{:<10} {:<16} {:>10} {:>9} {:>9} {:>9} {:>10} {:>12}",
            "Transport", "Op", "Size(B)", "p50(us)", "p95(us)", "p99(us)", "Mean(us)", "RDMA_Bytes"
        );
        for r in &report.latency {
            println!(
                "{:<10} {:<16} {:>10} {:>9.1} {:>9.1} {:>9.1} {:>10.1} {:>12}",
                r.transport,
                r.op,
                r.size_bytes,
                r.p50_us,
                r.p95_us,
                r.p99_us,
                r.mean_us,
                r.rdma_tx_bytes_delta + r.rdma_rx_bytes_delta
            );
        }
    }

    if !report.bandwidth.is_empty() {
        println!("\n=== Bandwidth / Goodput ===");
        println!(
            "{:<10} {:<16} {:>10} {:>10} {:>10} {:>10} {:>14}",
            "Transport", "Op", "Size(B)", "GB/s", "GiB/s", "Gb/s", "RDMA_Bytes"
        );
        for r in &report.bandwidth {
            println!(
                "{:<10} {:<16} {:>10} {:>10.3} {:>10.3} {:>10.2} {:>14}",
                r.transport,
                r.op,
                r.size_bytes,
                r.gbytes_per_sec,
                r.gib_per_sec,
                r.gbits_per_sec,
                r.rdma_tx_bytes_delta + r.rdma_rx_bytes_delta
            );
        }
        if report
            .bandwidth
            .iter()
            .any(|row| row.duplex_timing == Some(DuplexTiming::TransferAndRemoteCrc))
        {
            println!("RDMA duplex timing includes remote CRC verification with this peer.");
        }
    }

    if !report.allreduce.is_empty() {
        println!("\n=== 2-Node Host f32 SUM AllReduce ===");
        println!(
            "{:<10} {:>10} {:>10} {:>9} {:>9} {:>11} {:>14}",
            "Transport", "Elems", "Bytes", "p50(us)", "p99(us)", "AlgBW(GB/s)", "RDMA_Bytes"
        );
        for r in &report.allreduce {
            println!(
                "{:<10} {:>10} {:>10} {:>9.1} {:>9.1} {:>11.3} {:>14}",
                r.transport,
                r.elems,
                r.bytes,
                r.p50_us,
                r.p99_us,
                r.algbw_gbytes_per_sec,
                r.rdma_tx_bytes_delta + r.rdma_rx_bytes_delta
            );
        }
    }

    if !report.mixed.is_empty() {
        println!("\n=== Mixed Background Bulk + Concurrent Latency ===");
        println!(
            "{:<10} {:>10} {:>10} {:>9} {:>9} {:>9} {:>9} {:>14}",
            "Transport",
            "Bulk(B)",
            "Lat(B)",
            "BulkGB/s",
            "p50(us)",
            "p99(us)",
            "max(us)",
            "RDMA_Bytes"
        );
        for r in &report.mixed {
            println!(
                "{:<10} {:>10} {:>10} {:>9.3} {:>9.1} {:>9.1} {:>9.1} {:>14}",
                r.transport,
                r.bulk_size_bytes,
                r.lat_size_bytes,
                r.bulk_gbytes_per_sec,
                r.lat_p50_us,
                r.lat_p99_us,
                r.lat_max_us,
                r.rdma_tx_bytes_delta + r.rdma_rx_bytes_delta
            );
        }
    }

    if !report.idle_wake.is_empty() {
        println!("\n=== Idle-Wakeup Latency (blocked poll_blocking_idle) ===");
        println!(
            "{:<10} {:>10} {:>8} {:>9} {:>9} {:>9} {:>9} {:>14}",
            "Transport",
            "Size(B)",
            "Idle(ms)",
            "min(us)",
            "p50(us)",
            "p99(us)",
            "mean(us)",
            "RDMA_Bytes"
        );
        for r in &report.idle_wake {
            println!(
                "{:<10} {:>10} {:>8} {:>9.1} {:>9.1} {:>9.1} {:>9.1} {:>14}",
                r.transport,
                r.size_bytes,
                r.idle_ms,
                r.min_us,
                r.p50_us,
                r.p99_us,
                r.mean_us,
                r.rdma_tx_bytes_delta + r.rdma_rx_bytes_delta
            );
        }
    }

    if !report.verify.is_empty() {
        println!("\n=== Protocol & Integrity Verification ===");
        println!(
            "{:<22} {:>10} {:<8} {:>10} Detail",
            "Check", "Size(B)", "Status", "CRC32"
        );
        for r in &report.verify {
            println!(
                "{:<22} {:>10} {:<8} 0x{:08x} {}",
                r.check,
                r.size_bytes,
                if r.passed { "PASS" } else { "FAIL" },
                r.crc32,
                r.detail
            );
        }
    }
}
