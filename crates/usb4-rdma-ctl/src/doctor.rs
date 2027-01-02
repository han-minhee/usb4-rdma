use std::path::Path;
use usb4_stream_hal::{configfs, power};

pub(super) fn cmd_doctor(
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
    let windows_nd2 = usb4_stream_hal::nd2::probe_nd2();
    let has_active_rdma = thunderbolt_rdma.devices.iter().any(|d| d.port_active);
    let has_up_usb4_ip = usb4_ip_interfaces
        .iter()
        .any(|i| i.up && (!i.ipv4.is_empty() || !i.ipv6.is_empty()));
    let recommended_backend = if cfg!(target_os = "linux")
        && report.configfs_available
        && report.services.iter().any(|s| s.supported)
    {
        "usb4"
    } else if cfg!(target_os = "windows") && windows_nd2.available {
        "windows-nd2"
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
    value["windows_nd2"] = serde_json::to_value(&windows_nd2)?;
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
        if cfg!(target_os = "windows") || windows_nd2.available {
            println!(
                "Windows NDv2 (windows-usb4-rdma): available={} dll_loaded={} addrs={:?}",
                windows_nd2.available, windows_nd2.dll_loaded, windows_nd2.adapter_addresses
            );
            for w in &windows_nd2.analysis.warnings {
                println!("  warning: {w}");
            }
            for h in &windows_nd2.hints {
                println!("  hint: {h}");
            }
        }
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
