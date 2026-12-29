mod cli;
mod cluster;
mod links;
mod serve;
#[cfg(test)]
mod tests;

use clap::Parser;
use cli::{
    Backend, ChecksumArg, Cli, RoutingArg, ServeOpts, env_nonempty, parse_backend_env,
    parse_checksum_env, parse_routing_env,
};
use serve::cmd_serve;
use std::path::PathBuf;
use usb4_rdma_core::RoutingPolicy;
use usb4_rdma_ctl::common::parse_byte_size_usize;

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
