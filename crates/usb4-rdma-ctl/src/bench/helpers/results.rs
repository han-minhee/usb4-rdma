use super::super::stats::{
    AllReduceResult, BandwidthResult, DuplexTiming, LatencyResult, summarize_latency,
};

impl AllReduceResult {
    pub(in crate::bench) fn from_samples(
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
    pub(in crate::bench) fn from_samples(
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
    pub(in crate::bench) fn from_transfer(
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
