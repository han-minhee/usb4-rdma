mod bench;
mod raw;

pub(crate) use usb4_rdma_ctl::common::{
    parse_byte_size, parse_byte_size_usize, resolve_optional_socket, resolve_socket,
};

use clap::{Parser, Subcommand, ValueEnum};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use usb4_stream_hal::{configfs, power};

#[derive(Parser)]
#[command(
    name = "usb4-rdma-ctl",
    version,
    about = "USB4 RDMA link management, monitoring, and benchmarks"
)]
struct Cli {
    /// Emit machine-readable JSON output where supported.
    #[arg(long, default_value_t = false)]
    json: bool,
    #[command(subcommand)]
    command: Command,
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
        /// Emit machine-readable JSON output.
        #[arg(long, default_value_t = false)]
        json: bool,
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
        /// Emit machine-readable JSON output.
        #[arg(long, default_value_t = false)]
        json: bool,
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
        /// Emit machine-readable JSON output.
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Query live daemon readiness and frame/payload counters.
    Monitor {
        /// Local IPC socket path (defaults to `$USB4_RDMA_SOCKET` or runtime dir).
        #[arg(short = 's', long)]
        socket: Option<PathBuf>,
        /// Include per-link payload counters in local config link order.
        #[arg(short = 'l', long)]
        links: bool,
        /// Emit machine-readable JSON output.
        #[arg(long, default_value_t = false)]
        json: bool,
    },
    /// Generate or inspect cluster topology files.
    #[command(subcommand)]
    Topology(TopologyCommand),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum TopologyKind {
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
enum TopologyTransportArg {
    Usb4stream,
    Auto,
    Rdma,
    Usb4Ip,
    Emulated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum TopologyRoutingArg {
    Ecmp,
    Wcmp,
    MaxBandwidth,
}

impl TopologyRoutingArg {
    const fn policy(self) -> usb4_rdma_core::RoutingPolicy {
        match self {
            Self::Ecmp => usb4_rdma_core::RoutingPolicy::Ecmp,
            Self::Wcmp => usb4_rdma_core::RoutingPolicy::Wcmp,
            Self::MaxBandwidth => usb4_rdma_core::RoutingPolicy::MaxBandwidth,
        }
    }
}

#[derive(Subcommand)]
enum TopologyCommand {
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
        /// Emit machine-readable JSON output.
        #[arg(long, default_value_t = false)]
        json: bool,
    },
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let as_json = cli.json;
    match cli.command {
        Command::Bench(command) => bench::run(command),
        Command::Doctor {
            sysfs,
            configfs,
            require_40g,
            json,
        } => cmd_doctor(&sysfs, &configfs, require_40g, as_json || json),
        Command::Init {
            service,
            all,
            name,
            in_hopid,
            out_hopid,
            ring_size,
            throttling_ns,
            busy_poll,
            reset,
            teardown,
            apply,
            configfs,
            sysfs,
            json,
        } => {
            let as_json = as_json || json;
            if teardown {
                cmd_teardown(service, all, name, &configfs, &sysfs, apply, as_json)
            } else {
                cmd_init(InitOpts {
                    service,
                    all,
                    name,
                    in_hopid,
                    out_hopid,
                    ring_size,
                    throttling_ns,
                    busy_poll,
                    reset,
                    apply,
                    configfs: &configfs,
                    sysfs: &sysfs,
                    as_json,
                })
            }
        }
        Command::Couple {
            name,
            left,
            right,
            reset,
            teardown,
            apply,
            configfs,
            json,
        } => cmd_couple(CoupleOpts {
            name,
            left,
            right,
            reset,
            teardown,
            apply,
            configfs: &configfs,
            as_json: as_json || json,
        }),
        Command::Monitor {
            socket,
            links,
            json,
        } => cmd_monitor(socket, links, as_json || json),
        Command::Topology(command) => cmd_topology(command, as_json),
    }
}

fn cmd_doctor(
    sysfs: &Path,
    configfs: &Path,
    require_40g: bool,
    as_json: bool,
) -> anyhow::Result<()> {
    let mut report = configfs::doctor(sysfs, configfs)?;
    if !cfg!(target_os = "linux") {
        report.notes.clear();
    }
    let two_lane_40g = report.links.iter().any(|link| {
        link.rx_gbps.is_some_and(|v| v >= 40.0) && link.tx_gbps.is_some_and(|v| v >= 40.0)
            || (link.rx_lanes == Some(2)
                && link.tx_lanes == Some(2)
                && link.rx_gbps_per_lane.is_some_and(|v| v >= 20.0)
                && link.tx_gbps_per_lane.is_some_and(|v| v >= 20.0))
    });
    let usb4_v2_80g = report.links.iter().any(|link| {
        link.rx_gbps.is_some_and(|v| v >= 75.0) && link.tx_gbps.is_some_and(|v| v >= 75.0)
    });
    let usb4_v2_asymmetric_120g = report.links.iter().any(|link| {
        link.asymmetric
            && (link.rx_gbps.is_some_and(|v| v >= 110.0)
                || link.tx_gbps.is_some_and(|v| v >= 110.0))
    });
    let usb4_ip_interfaces = usb4_stream_hal::usb4_ip::discover_interfaces();
    let thunderbolt_rdma = usb4_stream_hal::rdma_verbs::discover_rdma_devices();
    let has_active_rdma = thunderbolt_rdma.devices.iter().any(|d| d.port_active);
    let has_up_usb4_ip = usb4_ip_interfaces
        .iter()
        .any(|i| i.up && (!i.ipv4.is_empty() || !i.ipv6.is_empty()));
    let recommended_backend = if cfg!(target_os = "linux")
        && report.configfs_available
        && report.services.iter().any(|s| s.supported)
    {
        "usb4"
    } else if has_active_rdma {
        "thunderbolt-rdma"
    } else if has_up_usb4_ip {
        "usb4-ip"
    } else {
        "emulated"
    };

    let usb4_ip_tuning = usb4_stream_hal::usb4_ip::inspect_usb4_ip_tuning(&usb4_ip_interfaces);
    let mut value = serde_json::to_value(&report)?;
    value["os"] = std::env::consts::OS.into();
    value["recommended_backend"] = recommended_backend.into();
    value["usb4_ip_interfaces"] = serde_json::to_value(&usb4_ip_interfaces)?;
    value["usb4_ip_tuning"] = serde_json::to_value(&usb4_ip_tuning)?;
    value["thunderbolt_rdma"] = serde_json::to_value(&thunderbolt_rdma)?;
    value["two_lane_40g"] = two_lane_40g.into();
    value["usb4_v2_80g"] = usb4_v2_80g.into();
    value["usb4_v2_asymmetric_120g"] = usb4_v2_asymmetric_120g.into();
    if cfg!(target_os = "linux") {
        let host_tuning =
            power::inspect_host_tuning(sysfs, configfs, &report.links, &report.services);
        value["thunderbolt_net"] = serde_json::json!({
            "module_loaded": Path::new("/sys/module/thunderbolt_net").is_dir(),
            "driver_registered": Path::new("/sys/bus/thunderbolt/drivers/thunderbolt-net").is_dir(),
        });
        value["oob_tun_available"] = Path::new("/dev/net/tun").exists().into();
        value["host_tuning"] = serde_json::to_value(host_tuning)?;
    } else {
        value["oob_tun_available"] = false.into();
        if !has_active_rdma && !usb4_ip_interfaces.is_empty() {
            value["macos_rdma_hint"] = serde_json::json!(
                "No active Thunderbolt RDMA ports detected. Apple restricts `rdma_ctl enable` to Recovery OS on Thunderbolt 5 Macs; Thunderbolt 4 Macs are not natively supported. Native Linux <-> macOS RDMA interop also requires an out-of-tree Linux XDomain 0xFA57 libibverbs provider; otherwise `--backend auto` uses tuned multi-lane USB4-IP."
            );
        }
    }
    let to_opt = |v: u64| (v != libc::RLIM_INFINITY).then_some(v);
    let sufficient =
        report.memlock_soft == libc::RLIM_INFINITY || report.memlock_soft >= 8 * 1024 * 1024;
    value["memlock_limit_bytes"] = serde_json::json!({
        "soft": to_opt(report.memlock_soft),
        "hard": to_opt(report.memlock_hard),
        "sufficient_for_uring": sufficient,
    });
    if as_json {
        println!("{}", serde_json::to_string_pretty(&value)?);
    } else {
        println!(
            "OS: {} | Recommended backend: {recommended_backend} | 40G+: {two_lane_40g} | 80G+: {usb4_v2_80g} | 120G asym: {usb4_v2_asymmetric_120g}",
            std::env::consts::OS
        );
        println!(
            "USB4STREAM configfs: {} | Services: {} | Links: {} | RDMA devices: {} | USB4-IP ifaces: {}",
            report.configfs_available,
            report.services.len(),
            report.links.len(),
            thunderbolt_rdma.devices.len(),
            usb4_ip_interfaces.len()
        );
        for link in &report.links {
            if link.asymmetric || link.router_depth.is_some_and(|d| d > 1) {
                println!(
                    "  link {}: rx={:?} Gbps tx={:?} Gbps depth={:?} asymmetric={}",
                    link.name, link.rx_gbps, link.tx_gbps, link.router_depth, link.asymmetric
                );
            }
        }
        println!("Memlock sufficient for io_uring: {sufficient}");
        for hint in &usb4_ip_tuning {
            println!("USB4-IP tuning: {hint}");
        }
    }
    anyhow::ensure!(
        !require_40g || two_lane_40g,
        "no bidirectional >= 40 Gbit/s link observed"
    );
    Ok(())
}

struct InitOpts<'a> {
    service: Option<String>,
    all: bool,
    name: String,
    in_hopid: i32,
    out_hopid: i32,
    ring_size: u32,
    throttling_ns: u32,
    busy_poll: bool,
    reset: bool,
    apply: bool,
    configfs: &'a Path,
    sysfs: &'a Path,
    as_json: bool,
}

struct CoupleOpts<'a> {
    name: String,
    left: Option<String>,
    right: Option<String>,
    reset: bool,
    teardown: bool,
    apply: bool,
    configfs: &'a Path,
    as_json: bool,
}

fn resolve_init_service(
    service: Option<String>,
    services: &[configfs::Service],
    sysfs: &Path,
) -> anyhow::Result<String> {
    if let Some(service) = service {
        return Ok(service);
    }
    let supported: Vec<&str> = services
        .iter()
        .filter(|s| s.supported)
        .map(|s| s.name.as_str())
        .collect();
    match supported.as_slice() {
        [] => anyhow::bail!(
            "no supported USB4STREAM service found under {}; run `usb4-rdma-ctl doctor` or pass --service <id>",
            sysfs.display()
        ),
        [only] => Ok((*only).to_string()),
        many => anyhow::bail!(
            "multiple USB4STREAM services found ({}); pass --service <id>",
            many.join(", ")
        ),
    }
}

fn resolve_init_targets(
    service: Option<String>,
    all: bool,
    base_name: &str,
    services: &[configfs::Service],
    sysfs: &Path,
) -> anyhow::Result<Vec<(String, String, Option<configfs::Service>)>> {
    if all {
        let supported: Vec<&configfs::Service> = services.iter().filter(|s| s.supported).collect();
        anyhow::ensure!(
            !supported.is_empty(),
            "no supported USB4STREAM services found under {}; run `usb4-rdma-ctl doctor`",
            sysfs.display()
        );
        let multi = supported.len() > 1;
        let out = supported
            .into_iter()
            .enumerate()
            .map(|(i, svc)| {
                let ep_name = if multi {
                    format!("{base_name}{i}")
                } else {
                    base_name.to_string()
                };
                (svc.name.clone(), ep_name, Some(svc.clone()))
            })
            .collect();
        return Ok(out);
    }
    let chosen = resolve_init_service(service, services, sysfs)?;
    let meta = services.iter().find(|s| s.name == chosen).cloned();
    Ok(vec![(chosen, base_name.to_string(), meta)])
}

fn cmd_init(opts: InitOpts<'_>) -> anyhow::Result<()> {
    let InitOpts {
        service,
        all,
        name,
        in_hopid,
        out_hopid,
        ring_size,
        throttling_ns,
        busy_poll,
        reset,
        apply,
        configfs,
        sysfs,
        as_json,
    } = opts;
    let services = if service.is_none() || all {
        configfs::discover(sysfs)?
    } else {
        Vec::new()
    };
    let targets = resolve_init_targets(service, all, &name, &services, sysfs)?;
    let mut reports = Vec::with_capacity(targets.len());
    for (svc_name, ep_name, meta) in targets {
        let p = configfs::Provision {
            service: svc_name,
            name: ep_name,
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
        if reset {
            report["reset"] = true.into();
        }
        if let Some(m) = &meta {
            report["peer_uuid"] = serde_json::to_value(&m.peer_uuid)?;
            report["tx_gbps"] = serde_json::to_value(m.tx_gbps)?;
            report["rx_gbps"] = serde_json::to_value(m.rx_gbps)?;
            report["router_depth"] = serde_json::to_value(m.router_depth)?;
        }
        if !as_json {
            let meta_note = meta
                .as_ref()
                .map(|m| {
                    format!(
                        " peer_uuid={} tx_gbps={:?} rx_gbps={:?} depth={:?}",
                        m.peer_uuid.as_deref().unwrap_or("-"),
                        m.tx_gbps,
                        m.rx_gbps,
                        m.router_depth
                    )
                })
                .unwrap_or_default();
            println!(
                "endpoint {}/{} (in_hopid={}, out_hopid={}, ring={}, throttling_ns={}, busy_poll={}, reset={}){meta_note}",
                p.service,
                p.name,
                p.in_hopid,
                p.out_hopid,
                p.ring_size,
                p.throttling_ns,
                busy_poll,
                reset
            );
        }
        if apply {
            let device = if reset {
                p.reset_and_apply_with_busy_poll(configfs, busy_poll)?
            } else {
                p.apply_with_busy_poll(configfs, busy_poll)?
            };
            let ep_dir = configfs.join(&p.service).join(&p.name);
            let in_hop = std::fs::read_to_string(ep_dir.join("in_hopid"))
                .ok()
                .map(|s| s.trim().to_string());
            let out_hop = std::fs::read_to_string(ep_dir.join("out_hopid"))
                .ok()
                .map(|s| s.trim().to_string());
            report["device"] = device.display().to_string().into();
            if !as_json {
                match (in_hop.as_deref(), out_hop.as_deref()) {
                    (Some(in_id), Some(out_id)) => {
                        println!(
                            "device={} in_hopid={in_id} out_hopid={out_id}",
                            device.display()
                        );
                        if p.in_hopid == -1 || p.out_hopid == -1 {
                            let mut peer_cmd = format!(
                                "peer: sudo usb4-rdma-ctl init --in-hopid {out_id} --out-hopid {in_id} --apply"
                            );
                            if p.name != "u4rd" {
                                peer_cmd.push_str(&format!(" --name {}", p.name));
                            }
                            if busy_poll {
                                peer_cmd.push_str(" --busy-poll");
                            }
                            println!("{peer_cmd}");
                        }
                    }
                    _ => println!("device={}", device.display()),
                }
            }
        } else if !as_json {
            println!("preview only; pass --apply to provision host USB4STREAM endpoints");
        }
        reports.push(report);
    }
    if as_json {
        if all {
            println!("{}", serde_json::to_string_pretty(&reports)?);
        } else {
            println!("{}", serde_json::to_string_pretty(&reports[0])?);
        }
    }
    Ok(())
}

fn cmd_teardown(
    service: Option<String>,
    all: bool,
    name: String,
    configfs: &Path,
    sysfs: &Path,
    apply: bool,
    as_json: bool,
) -> anyhow::Result<()> {
    let services = if service.is_none() || all {
        configfs::discover(sysfs)?
    } else {
        Vec::new()
    };
    let targets = resolve_init_targets(service, all, &name, &services, sysfs)?;
    let mut reports = Vec::with_capacity(targets.len());
    for (svc_name, ep_name, _) in targets {
        let p = configfs::Provision {
            service: svc_name,
            name: ep_name,
            in_hopid: -1,
            out_hopid: -1,
            ring_size: 256,
            throttling_ns: 0,
        };
        let removed = if apply { p.teardown(configfs)? } else { false };
        let report = serde_json::json!({
            "service": p.service,
            "name": p.name,
            "teardown": true,
            "applied": apply,
            "removed": removed,
        });
        if !as_json {
            if apply {
                println!("teardown {}/{}: removed={removed}", p.service, p.name);
            } else {
                println!(
                    "preview only; pass --apply to tear down {}/{}",
                    p.service, p.name
                );
            }
        }
        reports.push(report);
    }
    if as_json {
        if all {
            println!("{}", serde_json::to_string_pretty(&reports)?);
        } else {
            println!("{}", serde_json::to_string_pretty(&reports[0])?);
        }
    }
    Ok(())
}

fn cmd_couple(opts: CoupleOpts<'_>) -> anyhow::Result<()> {
    let CoupleOpts {
        name,
        left,
        right,
        reset,
        teardown,
        apply,
        configfs,
        as_json,
    } = opts;
    if teardown {
        anyhow::ensure!(
            !name.is_empty()
                && name != "."
                && name != ".."
                && !name.contains('/')
                && !name.contains('\\'),
            "invalid USB4STREAM coupling name"
        );
        let report = serde_json::json!({
            "name": name,
            "reset": reset,
            "teardown": true,
        });
        if as_json {
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        if apply {
            let dir = configfs.join("coupling").join(&name);
            let removed = if dir.exists() {
                std::fs::remove_dir(&dir)?;
                true
            } else {
                false
            };
            if !as_json {
                println!("coupling {name}: removed={removed}");
            }
        } else if !as_json {
            println!("preview only; pass --apply to remove coupling {name}");
        }
        return Ok(());
    }
    let left = left.ok_or_else(|| anyhow::anyhow!("LEFT service ID is required"))?;
    let right = right.ok_or_else(|| anyhow::anyhow!("RIGHT service ID is required"))?;
    let c = configfs::Coupling { name, left, right };
    c.validate()?;
    let mut report = serde_json::to_value(&c)?;
    report["reset"] = reset.into();
    report["teardown"] = false.into();
    if as_json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        println!(
            "coupling {} ({} <-> {}, reset={reset})",
            c.name, c.left, c.right
        );
    }
    if apply {
        let dir = c.apply(configfs, reset)?;
        if !as_json {
            println!("coupling={}", dir.display());
        }
    } else if !as_json {
        println!("preview only; pass --apply to write Linux 7.5+ USB4STREAM coupling");
    }
    Ok(())
}

fn query_stats_slot(c: &mut usb4_rdma_core::ipc::Client, flags: u32) -> anyhow::Result<usize> {
    let slot = c
        .post(
            usb4_rdma_core::ipc::Descriptor {
                op: usb4_rdma_core::ipc::OP_STATS,
                flags,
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
    Ok(slot)
}

fn cmd_monitor(socket: Option<PathBuf>, links: bool, as_json: bool) -> anyhow::Result<()> {
    let socket = resolve_socket(socket);
    let mut c = usb4_rdma_core::ipc::Client::connect(&socket)?;
    let mut slot = query_stats_slot(
        &mut c,
        if links {
            usb4_rdma_core::ipc::STATS_LINKS_V2
        } else {
            0
        },
    )?;
    let mut is_v2 = links;
    if links && c.state(slot)? == usb4_rdma_core::ipc::COMPLETE && c.response(slot)?.length == 0 {
        let _ = c.finish(slot)?;
        slot = query_stats_slot(&mut c, usb4_rdma_core::ipc::STATS_LINKS)?;
        is_v2 = false;
    }
    let mut link_stats = Vec::new();
    if links && c.state(slot)? == usb4_rdma_core::ipc::COMPLETE {
        let len = c.response(slot)?.length as usize;
        if is_v2 {
            anyhow::ensure!(
                len > 0
                    && len <= usb4_rdma_core::ipc::WINDOW
                    && len.is_multiple_of(usb4_rdma_core::ipc::LINK_STATS_V2_BYTES),
                "daemon did not return valid V2 per-link telemetry"
            );
            let mut bytes = vec![0; len];
            c.read_completed_stats(slot, &mut bytes)?;
            for rec in bytes
                .as_chunks::<{ usb4_rdma_core::ipc::LINK_STATS_V2_BYTES }>()
                .0
            {
                let st = usb4_rdma_core::ipc::decode_link_stats_v2(rec);
                link_stats.push(serde_json::json!({
                    "peer": st.peer,
                    "transport": st.transport_kind.label(),
                    "tx_speed_mbps": st.tx_speed_mbps,
                    "rx_speed_mbps": st.rx_speed_mbps,
                    "controller_group": st.controller_group,
                    "ready": st.ready,
                    "submitted_payload_bytes": st.tx_payload_bytes,
                    "received_payload_bytes": st.rx_payload_bytes,
                }));
            }
        } else {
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
    }
    let d = c.finish(slot)?;
    let meta = usb4_rdma_core::ipc::unpack_stats_meta(d.rkey);
    let mut report = serde_json::json!({
        "node": c.welcome.node,
        "epoch": c.welcome.epoch,
        "fabric_ready": d.flags == 1,
        "tx_frames": d.connection,
        "rx_frames": d.request,
        "forwarded_frames": d.listener,
        "submitted_payload_bytes": d.total,
        "received_payload_bytes": d.offset,
        "checksum_mode": if meta.checksum_full { "full" } else { "header" },
        "oob_enabled": meta.oob_enabled,
        "oob_tx_packets": d.remote_offset,
        "oob_rx_packets": d.tag_or_imm,
        "max_hops": meta.max_hops,
        "transit_vcs": meta.transit_vcs,
        "link_count": meta.link_count,
        "hardware_acceptance": false,
    });
    if as_json {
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
    } else {
        println!(
            "node={} epoch={} ready={} links={} hops={} tx_frames={} rx_frames={} tx_bytes={} rx_bytes={} checksum={}",
            c.welcome.node,
            c.welcome.epoch,
            d.flags == 1,
            meta.link_count,
            meta.max_hops,
            d.connection,
            d.request,
            d.total,
            d.offset,
            if meta.checksum_full { "full" } else { "header" }
        );
        if links {
            for (i, ls) in link_stats.iter().enumerate() {
                if ls.get("peer").is_some() {
                    println!(
                        "  link[{i}] peer={} transport={} tx_mbps={} rx_mbps={} ready={} tx_bytes={} rx_bytes={}",
                        ls["peer"],
                        ls["transport"].as_str().unwrap_or(""),
                        ls["tx_speed_mbps"],
                        ls["rx_speed_mbps"],
                        ls["ready"],
                        ls["submitted_payload_bytes"],
                        ls["received_payload_bytes"]
                    );
                } else {
                    println!(
                        "  link[{i}] tx_bytes={} rx_bytes={}",
                        ls["submitted_payload_bytes"], ls["received_payload_bytes"]
                    );
                }
            }
        }
    }
    anyhow::ensure!(
        d.status == 0,
        "monitor request failed with status {}",
        d.status
    );
    anyhow::ensure!(d.flags == 1, "peer handshakes incomplete");
    Ok(())
}

fn inspect_topology_value(
    cluster: &usb4_rdma_core::config::Cluster,
    routes: &usb4_rdma_core::Routes,
) -> anyhow::Result<serde_json::Value> {
    routes.verify_acyclic()?;
    let mut node_ids: Vec<u32> = cluster.nodes.iter().map(|n| n.id).collect();
    node_ids.sort_unstable();
    let asymmetric_links = cluster.links.iter().filter(|l| l.is_asymmetric()).count();
    let mut route_entries = Vec::new();
    for &src in &node_ids {
        for &dst in &node_ids {
            if src == dst {
                continue;
            }
            let list = routes.routes(src, dst)?;
            let aggregate_bw: u64 = list.iter().map(|r| r.bottleneck_mbps).sum();
            let paths: Vec<serde_json::Value> = list
                .iter()
                .map(|r| {
                    let weight = if aggregate_bw > 0 {
                        (r.bottleneck_mbps as f64) / (aggregate_bw as f64)
                    } else {
                        0.0
                    };
                    serde_json::json!({
                        "nodes": r.nodes,
                        "vc": r.vc,
                        "bottleneck_mbps": r.bottleneck_mbps,
                        "weight": weight,
                    })
                })
                .collect();
            let hops = list.first().map_or(0, |r| r.nodes.len().saturating_sub(1));
            route_entries.push(serde_json::json!({
                "source": src,
                "destination": dst,
                "hops": hops,
                "path_count": paths.len(),
                "aggregate_bottleneck_mbps": aggregate_bw,
                "paths": paths,
            }));
        }
    }
    let digest: String = routes
        .digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Ok(serde_json::json!({
        "epoch": routes.epoch,
        "digest": digest,
        "routing": cluster.routing,
        "node_count": cluster.nodes.len(),
        "link_count": cluster.links.len(),
        "asymmetric_links": asymmetric_links,
        "max_hops": routes.max_hops(),
        "transit_vcs": routes.transit_vc_count(),
        "acyclic": true,
        "routes": route_entries,
    }))
}

fn parse_asymmetric_speed(spec: &str) -> anyhow::Result<(u32, u32)> {
    let (a, b) = spec
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("expected A_TO_B:B_TO_A in --asymmetric-speed '{spec}'"))?;
    let a_mbps = a
        .trim()
        .parse::<u32>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid forward speed '{a}' in --asymmetric-speed"))?;
    let b_mbps = b
        .trim()
        .parse::<u32>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid reverse speed '{b}' in --asymmetric-speed"))?;
    Ok((a_mbps, b_mbps))
}

fn cmd_topology(command: TopologyCommand, as_json: bool) -> anyhow::Result<()> {
    match command {
        TopologyCommand::Generate {
            kind,
            nodes,
            branching,
            rows,
            cols,
            skip_stride,
            links_per_hop,
            speed_mbps,
            hop_speeds,
            asymmetric_speed,
            routing,
            streams,
            transport,
            queue_depth,
            timeout_ms,
            epoch,
        } => {
            let mut cluster = match kind {
                TopologyKind::Chain => usb4_rdma_core::config::Cluster::chain(
                    nodes,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Ring => usb4_rdma_core::config::Cluster::ring(
                    nodes,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Mesh => usb4_rdma_core::config::Cluster::mesh(
                    nodes,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Star => usb4_rdma_core::config::Cluster::star(
                    nodes,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Tree => usb4_rdma_core::config::Cluster::tree(
                    nodes,
                    branching,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Grid => usb4_rdma_core::config::Cluster::grid(
                    rows,
                    cols,
                    false,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::Torus => usb4_rdma_core::config::Cluster::grid(
                    rows,
                    cols,
                    true,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
                TopologyKind::SkipChain => usb4_rdma_core::config::Cluster::skip_chain(
                    nodes,
                    skip_stride,
                    links_per_hop,
                    speed_mbps,
                    queue_depth,
                    timeout_ms,
                    epoch,
                )?,
            };
            cluster.routing = routing.policy();
            let speeds_list: Option<Vec<u32>> = hop_speeds
                .as_deref()
                .map(|csv| {
                    csv.split(',')
                        .map(|tok| {
                            tok.trim()
                                .parse::<u32>()
                                .ok()
                                .filter(|&v| v > 0)
                                .ok_or_else(|| {
                                    anyhow::anyhow!("invalid speed '{tok}' in --hop-speeds")
                                })
                        })
                        .collect::<anyhow::Result<Vec<_>>>()
                        .and_then(|v| {
                            anyhow::ensure!(!v.is_empty(), "--hop-speeds cannot be empty");
                            Ok(v)
                        })
                })
                .transpose()?;
            let asym = asymmetric_speed
                .as_deref()
                .map(parse_asymmetric_speed)
                .transpose()?;
            for (idx, l) in cluster.links.iter_mut().enumerate() {
                if let Some(list) = speeds_list.as_ref() {
                    l.speed_mbps = list[idx % list.len()];
                }
                if let Some((a_to_b, b_to_a)) = asym {
                    l.speed_mbps = a_to_b.min(b_to_a);
                    if a_to_b != b_to_a {
                        l.speed_a_to_b_mbps = Some(a_to_b);
                        l.speed_b_to_a_mbps = Some(b_to_a);
                    }
                }
                if let Some(k) = streams {
                    l.streams = Some(k);
                }
                match transport {
                    TopologyTransportArg::Usb4stream => {}
                    TopologyTransportArg::Auto => {
                        let ep = format!("auto://127.0.0.1:{}", 19400 + idx);
                        l.endpoint_a = ep.clone();
                        l.endpoint_b = ep;
                    }
                    TopologyTransportArg::Rdma => {
                        let ep = format!("rdma://127.0.0.1:{}", 19400 + idx);
                        l.endpoint_a = ep.clone();
                        l.endpoint_b = ep;
                    }
                    TopologyTransportArg::Usb4Ip => {
                        let ep = format!("usb4-ip://127.0.0.1:{}", 19400 + idx);
                        l.endpoint_a = ep.clone();
                        l.endpoint_b = ep;
                    }
                    TopologyTransportArg::Emulated => {
                        let ep = format!("emu://{}", l.id);
                        l.endpoint_a = ep.clone();
                        l.endpoint_b = ep;
                    }
                }
            }
            cluster.validate()?;
            print!("{}", cluster.to_toml()?);
        }
        TopologyCommand::Inspect { config, json } => {
            let as_json = as_json || json;
            let cluster = usb4_rdma_core::config::Cluster::load(&config)?.expand_lanes()?;
            let routes = usb4_rdma_core::Routes::new(&cluster)?;
            let value = inspect_topology_value(&cluster, &routes)?;
            if as_json {
                println!("{}", serde_json::to_string_pretty(&value)?);
            } else {
                println!(
                    "epoch={} routing={:?} nodes={} links={} asymmetric_links={} max_hops={} transit_vcs={} acyclic=true digest={}",
                    routes.epoch,
                    cluster.routing,
                    cluster.nodes.len(),
                    cluster.links.len(),
                    value["asymmetric_links"],
                    routes.max_hops(),
                    routes.transit_vc_count(),
                    value["digest"].as_str().unwrap_or("")
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_shortcuts_and_subcommands() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
        assert!(matches!(
            Cli::try_parse_from(["usb4-rdma-ctl", "--json", "monitor", "-s", "n0.sock", "-l"])
                .unwrap(),
            Cli {
                json: true,
                command: Command::Monitor {
                    socket: Some(_),
                    links: true,
                    json: false,
                }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["usb4-rdma-ctl", "monitor", "--json", "-s", "n0.sock", "-l"])
                .unwrap(),
            Cli {
                json: false,
                command: Command::Monitor {
                    socket: Some(_),
                    links: true,
                    json: true,
                }
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["usb4-rdma-ctl", "monitor"])
                .unwrap()
                .command,
            Command::Monitor {
                socket: None,
                links: false,
                json: false,
            }
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "usb4-rdma-ctl",
                "bench",
                "client",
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
        assert!(matches!(
            Cli::try_parse_from([
                "usb4-rdma-ctl",
                "bench",
                "client",
                "198.51.100.2",
                "--json",
                "out.json",
            ])
            .unwrap()
            .command,
            Command::Bench(bench::Command::Client { json: Some(_), .. })
        ));
        assert!(Cli::try_parse_from(["usb4-rdma-ctl", "teardown"]).is_err());
    }

    #[test]
    fn init_service_auto_selection() {
        let svc = |name: &str, supported: bool| configfs::Service {
            name: name.into(),
            protocol: "stream".into(),
            protocol_id: Some(1),
            protocol_version: Some(1),
            supported,
            negotiated_speed: None,
            rx_gbps: None,
            tx_gbps: None,
            rx_lanes: None,
            tx_lanes: None,
            router_depth: None,
            peer_uuid: None,
            controller: None,
        };
        let sysfs = Path::new("/sys/bus/thunderbolt/devices");
        assert!(resolve_init_service(None, &[], sysfs).is_err());
        assert!(resolve_init_service(None, &[svc("0-1.0", false)], sysfs).is_err());
        assert_eq!(
            resolve_init_service(None, &[svc("0-1.0", true), svc("0-2.0", false)], sysfs).unwrap(),
            "0-1.0"
        );
        assert!(
            resolve_init_service(None, &[svc("0-1.0", true), svc("1-1.0", true)], sysfs).is_err()
        );
        let multi = resolve_init_targets(
            None,
            true,
            "u4rd",
            &[svc("0-1.0", true), svc("0-2.0", false), svc("1-1.0", true)],
            sysfs,
        )
        .unwrap();
        let pairs: Vec<(&str, &str)> = multi
            .iter()
            .map(|(s, n, _)| (s.as_str(), n.as_str()))
            .collect();
        assert_eq!(pairs, vec![("0-1.0", "u4rd0"), ("1-1.0", "u4rd1")]);
        let single =
            resolve_init_targets(None, true, "u4rd", &[svc("0-1.0", true)], sysfs).unwrap();
        assert_eq!(single[0].0, "0-1.0");
        assert_eq!(single[0].1, "u4rd");
    }

    #[test]
    fn topology_new_families_and_flags_parse_and_inspect() {
        for args in [
            vec![
                "usb4-rdma-ctl",
                "topology",
                "generate",
                "star",
                "--nodes",
                "5",
            ],
            vec![
                "usb4-rdma-ctl",
                "topology",
                "generate",
                "tree",
                "--nodes",
                "7",
                "--branching",
                "2",
            ],
            vec![
                "usb4-rdma-ctl",
                "topology",
                "generate",
                "grid",
                "--rows",
                "2",
                "--cols",
                "3",
            ],
            vec![
                "usb4-rdma-ctl",
                "topology",
                "generate",
                "torus",
                "--rows",
                "2",
                "--cols",
                "3",
            ],
            vec![
                "usb4-rdma-ctl",
                "topology",
                "generate",
                "skip-chain",
                "--nodes",
                "6",
                "--skip-stride",
                "2",
                "--hop-speeds",
                "80000,40000",
                "--asymmetric-speed",
                "120000:40000",
                "--routing",
                "wcmp",
                "--streams",
                "2",
                "--transport",
                "usb4-ip",
            ],
        ] {
            let parsed = Cli::try_parse_from(args).unwrap();
            assert!(matches!(
                parsed.command,
                Command::Topology(TopologyCommand::Generate { .. })
            ));
        }
        let (a, b) = parse_asymmetric_speed("120000:40000").unwrap();
        assert_eq!((a, b), (120_000, 40_000));
        assert!(parse_asymmetric_speed("0:40000").is_err());

        let mut c = usb4_rdma_core::config::Cluster::ring(4, 1, 80_000, 16, 4000, 9).unwrap();
        c.routing = usb4_rdma_core::RoutingPolicy::Wcmp;
        c.links[2].speed_mbps = 40_000;
        c.links[3].speed_mbps = 40_000;
        c.links[0].speed_a_to_b_mbps = Some(120_000);
        c.links[0].speed_b_to_a_mbps = Some(40_000);
        let routes = usb4_rdma_core::Routes::new(&c).unwrap();
        let report = inspect_topology_value(&c, &routes).unwrap();
        assert_eq!(report["routing"], "wcmp");
        assert_eq!(report["asymmetric_links"], 1);
        let pair_02 = report["routes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["source"] == 0 && r["destination"] == 2)
            .unwrap();
        assert!(pair_02["aggregate_bottleneck_mbps"].as_u64().unwrap() > 0);
        assert!(pair_02["paths"][0]["weight"].as_f64().unwrap() > 0.0);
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
    fn topology_cli_parses_and_inspects_ring() {
        assert!(matches!(
            Cli::try_parse_from([
                "usb4-rdma-ctl",
                "topology",
                "generate",
                "ring",
                "--nodes",
                "4",
                "--links-per-hop",
                "2",
            ])
            .unwrap()
            .command,
            Command::Topology(TopologyCommand::Generate {
                kind: TopologyKind::Ring,
                nodes: 4,
                links_per_hop: 2,
                ..
            })
        ));
        assert!(matches!(
            Cli::try_parse_from(["usb4-rdma-ctl", "topology", "inspect", "examples/ring.toml",])
                .unwrap()
                .command,
            Command::Topology(TopologyCommand::Inspect { .. })
        ));

        let cluster = usb4_rdma_core::config::Cluster::ring(4, 1, 40000, 16, 5000, 7).unwrap();
        let routes = usb4_rdma_core::Routes::new(&cluster).unwrap();
        let report = inspect_topology_value(&cluster, &routes).unwrap();
        assert_eq!(report["max_hops"], 2);
        assert_eq!(report["transit_vcs"], 2);
        assert_eq!(report["acyclic"], true);
        let pair_02 = report["routes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["source"] == 0 && r["destination"] == 2)
            .unwrap();
        assert_eq!(pair_02["path_count"], 2);
    }

    #[test]
    fn init_reset_teardown_and_couple_cli_parse() {
        assert!(matches!(
            Cli::try_parse_from(["usb4-rdma-ctl", "init", "--reset", "--busy-poll"])
                .unwrap()
                .command,
            Command::Init {
                reset: true,
                busy_poll: true,
                ..
            }
        ));
        assert!(matches!(
            Cli::try_parse_from(["usb4-rdma-ctl", "init", "--teardown", "--service", "0-1.0"])
                .unwrap()
                .command,
            Command::Init {
                teardown: true,
                service: Some(_),
                ..
            }
        ));
        assert!(matches!(
            Cli::try_parse_from([
                "usb4-rdma-ctl",
                "couple",
                "hop0",
                "0-1.0",
                "1-1.0",
                "--reset",
            ])
            .unwrap()
            .command,
            Command::Couple { reset: true, .. }
        ));
    }

    #[test]
    fn llms_txt_links_and_cli_subcommands_stay_in_sync() {
        use clap::CommandFactory;

        let Some(root) = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
        else {
            return;
        };
        let llms_path = root.join("llms.txt");
        if !llms_path.is_file() {
            return;
        }
        let llms_text = std::fs::read_to_string(&llms_path).unwrap();
        for sub in Cli::command().get_subcommands() {
            let name = sub.get_name();
            if name == "help" {
                continue;
            }
            assert!(
                llms_text.contains(name),
                "usb4-rdma-ctl subcommand `{name}` missing from llms.txt"
            );
        }
        for doc_name in ["llms.txt", "AGENTS.md"] {
            let doc_text = std::fs::read_to_string(root.join(doc_name)).unwrap();
            let mut rest = doc_text.as_str();
            while let Some(open) = rest.find("](") {
                let after = &rest[open + 2..];
                let Some(close) = after.find(')') else {
                    break;
                };
                let target = after[..close].split_whitespace().next().unwrap_or("");
                if !target.is_empty()
                    && !target.starts_with("http://")
                    && !target.starts_with("https://")
                    && !target.starts_with("mailto:")
                    && !target.starts_with('#')
                {
                    let rel = target.split('#').next().unwrap_or(target);
                    assert!(
                        root.join(rel).exists(),
                        "{doc_name} has broken relative link: {target}"
                    );
                }
                rest = &after[close + 1..];
            }
        }
    }
}
