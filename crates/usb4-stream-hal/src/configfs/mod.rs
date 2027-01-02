use serde::Serialize;
use std::{
    fs,
    path::{Component, Path, PathBuf},
};
use usb4_proto::{Error, Result};

mod provision;
#[cfg(test)]
mod tests;

pub use provision::{Coupling, Provision, map_device, map_device_with_busy_poll};

#[derive(Clone, Debug, Serialize)]
pub struct Service {
    pub name: String,
    pub protocol: String,
    pub protocol_id: Option<u32>,
    pub protocol_version: Option<u32>,
    pub supported: bool,
    pub negotiated_speed: Option<String>,
    pub rx_gbps: Option<f64>,
    pub tx_gbps: Option<f64>,
    pub rx_lanes: Option<u32>,
    pub tx_lanes: Option<u32>,
    pub router_depth: Option<u32>,
    pub peer_uuid: Option<String>,
    pub controller: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct Doctor {
    pub linux: bool,
    pub configfs_available: bool,
    pub services: Vec<Service>,
    /// Physical links, including peers without an advertised stream service.
    pub links: Vec<PhysicalLink>,
    pub streams: Vec<StreamReport>,
    pub kernel_release: Option<String>,
    pub memlock_soft: u64,
    pub memlock_hard: u64,
    pub notes: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct StreamReport {
    pub endpoint: String,
    pub device: Option<String>,
    pub readable: bool,
    pub writable: bool,
    pub busy_poll: Option<bool>,
}

/// Sysfs speeds are per lane. Never sum RX and TX as one-direction bandwidth.
#[derive(Debug, Serialize)]
pub struct PhysicalLink {
    pub name: String,
    pub rx_gbps_per_lane: Option<f64>,
    pub tx_gbps_per_lane: Option<f64>,
    pub rx_lanes: Option<u32>,
    pub tx_lanes: Option<u32>,
    pub rx_gbps: Option<f64>,
    pub tx_gbps: Option<f64>,
    /// Decimal GB/s before encoding, framing, and transport overhead.
    pub rx_raw_ceiling_gbytes_sec: Option<f64>,
    pub tx_raw_ceiling_gbytes_sec: Option<f64>,
    pub router_depth: Option<u32>,
    pub asymmetric: bool,
}

fn speed(value: &str) -> Option<f64> {
    let value = value.trim().strip_suffix(" Gb/s")?.parse::<f64>().ok()?;
    (value.is_finite() && value > 0.0).then_some(value)
}

fn read_lanes(dir: &Path, name: &str) -> Option<u32> {
    fs::read_to_string(dir.join(name))
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|n| (1..=3).contains(n))
}

fn read_directional_gbps(dir: &Path) -> (Option<f64>, Option<f64>, Option<u32>, Option<u32>) {
    let rx_per_lane = fs::read_to_string(dir.join("rx_speed"))
        .ok()
        .as_deref()
        .and_then(speed);
    let tx_per_lane = fs::read_to_string(dir.join("tx_speed"))
        .ok()
        .as_deref()
        .and_then(speed);
    let rx_lanes = read_lanes(dir, "rx_lanes");
    let tx_lanes = read_lanes(dir, "tx_lanes");
    let rx_gbps = rx_per_lane.zip(rx_lanes).map(|(s, n)| s * n as f64);
    let tx_gbps = tx_per_lane.zip(tx_lanes).map(|(s, n)| s * n as f64);
    (rx_gbps, tx_gbps, rx_lanes, tx_lanes)
}

/// Parse Linux Thunderbolt sysfs device names (`<domain>-<hex_route>[.<svc>]`) into router hop depth.
pub fn router_depth_from_device_name(name: &str) -> Option<u32> {
    let base = name.split('.').next()?;
    let (domain, route) = base.split_once('-')?;
    if domain.is_empty()
        || !domain.bytes().all(|b| b.is_ascii_digit())
        || route.is_empty()
        || !route.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    if route == "0" {
        return Some(0);
    }
    Some((route.len() as u32).div_ceil(2))
}

/// Probe directional `(tx_mbps, rx_mbps)` speeds for a ConfigFS USB4STREAM endpoint from sysfs.
pub fn endpoint_negotiated_speeds_mbps(endpoint: &Path, sysfs: &Path) -> Option<(u32, u32)> {
    let service_name = endpoint.parent()?.file_name()?;
    let canonical = sysfs.join(service_name).canonicalize().ok()?;
    let parent = canonical.parent()?;
    let (rx_gbps, tx_gbps, _, _) = read_directional_gbps(parent);
    let to_mbps =
        |gbps: f64| -> u32 { (gbps * 1000.0).round().clamp(1000.0, u32::MAX as f64) as u32 };
    match (tx_gbps, rx_gbps) {
        (Some(tx), Some(rx)) => Some((to_mbps(tx), to_mbps(rx))),
        (Some(tx), None) => {
            let v = to_mbps(tx);
            Some((v, v))
        }
        (None, Some(rx)) => {
            let v = to_mbps(rx);
            Some((v, v))
        }
        (None, None) => None,
    }
}

pub fn physical_links(sysfs: &Path) -> Result<Vec<PhysicalLink>> {
    let mut links = Vec::new();
    if !sysfs.exists() {
        return Ok(links);
    }
    for entry in fs::read_dir(sysfs)? {
        let p = entry?.path();
        if !p.join("rx_speed").exists() && !p.join("tx_speed").exists() {
            continue;
        }
        let read = |name: &str| fs::read_to_string(p.join(name)).ok();
        let rx_gbps_per_lane = read("rx_speed").as_deref().and_then(speed);
        let tx_gbps_per_lane = read("tx_speed").as_deref().and_then(speed);
        let rx_lanes = read_lanes(&p, "rx_lanes");
        let tx_lanes = read_lanes(&p, "tx_lanes");
        let rx_gbps = rx_gbps_per_lane.zip(rx_lanes).map(|(s, n)| s * n as f64);
        let tx_gbps = tx_gbps_per_lane.zip(tx_lanes).map(|(s, n)| s * n as f64);
        let name: String = p.file_name().unwrap().to_string_lossy().into();
        let router_depth = router_depth_from_device_name(&name);
        let asymmetric = rx_gbps
            .zip(tx_gbps)
            .is_some_and(|(rx, tx)| (rx - tx).abs() > 0.01);
        links.push(PhysicalLink {
            name,
            rx_gbps_per_lane,
            tx_gbps_per_lane,
            rx_lanes,
            tx_lanes,
            rx_gbps,
            tx_gbps,
            rx_raw_ceiling_gbytes_sec: rx_gbps.map(|v| v / 8.0),
            tx_raw_ceiling_gbytes_sec: tx_gbps.map(|v| v / 8.0),
            router_depth,
            asymmetric,
        });
    }
    links.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(links)
}

pub fn discover(sysfs: &Path) -> Result<Vec<Service>> {
    let mut out = Vec::new();
    if !sysfs.exists() {
        return Ok(out);
    }
    for e in fs::read_dir(sysfs)? {
        let p = e?.path();
        let read = |name: &str| {
            fs::read_to_string(p.join(name))
                .ok()
                .map(|s| s.trim().to_string())
        };
        if read("key").as_deref() == Some("stream") {
            let Ok(canonical) = p.canonicalize() else {
                continue;
            };
            let parent = canonical.parent().map(Path::to_path_buf);
            let uuid = parent
                .as_ref()
                .and_then(|x| fs::read_to_string(x.join("unique_id")).ok())
                .map(|s| s.trim().into());
            let controller = canonical
                .ancestors()
                .find(|a| {
                    a.file_name()
                        .is_some_and(|s| s.to_string_lossy().starts_with("domain"))
                })
                .and_then(Path::parent)
                .map(|p| p.display().to_string());
            let (rx_gbps, tx_gbps, rx_lanes, tx_lanes) = parent
                .as_deref()
                .map(read_directional_gbps)
                .unwrap_or((None, None, None, None));
            let router_depth = parent
                .as_deref()
                .and_then(Path::file_name)
                .and_then(|n| router_depth_from_device_name(&n.to_string_lossy()));
            out.push(Service {
                name: p.file_name().unwrap().to_string_lossy().into(),
                protocol: "stream".into(),
                protocol_id: read("prtcid").and_then(|s| s.parse().ok()),
                protocol_version: read("prtcvers").and_then(|s| s.parse().ok()),
                supported: read("prtcid").as_deref() == Some("1")
                    && read("prtcvers").as_deref() == Some("1"),
                negotiated_speed: parent
                    .as_ref()
                    .and_then(|p| fs::read_to_string(p.join("rx_speed")).ok())
                    .map(|s| s.trim().into()),
                rx_gbps,
                tx_gbps,
                rx_lanes,
                tx_lanes,
                router_depth,
                peer_uuid: uuid,
                controller,
            });
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

pub fn doctor(sysfs: &Path, configfs: &Path) -> Result<Doctor> {
    let services = discover(sysfs)?;
    let mut streams = Vec::new();
    if configfs.exists()
        && let Ok(groups) = fs::read_dir(configfs)
    {
        for group in groups.flatten() {
            let g = group.path();
            if !g.is_dir() {
                continue;
            }
            let Ok(entries) = fs::read_dir(g) else {
                continue;
            };
            for e in entries.flatten() {
                let p = e.path();
                if p.join("index").is_file() {
                    let index = fs::read_to_string(p.join("index"))
                        .ok()
                        .and_then(|s| s.trim().parse::<u32>().ok());
                    let device = index.map(|i| format!("/dev/tbstream{i}"));
                    let access = |mode| {
                        device.as_ref().is_some_and(|d| {
                            let c =
                                std::ffi::CString::new(d.as_str()).expect("numeric device path");
                            // SAFETY: numeric path is NUL-terminated; access is read-only.
                            unsafe { libc::access(c.as_ptr(), mode) == 0 }
                        })
                    };
                    let readable = access(libc::R_OK);
                    let writable = access(libc::W_OK);
                    let busy_poll = fs::read_to_string(p.join("busy_poll"))
                        .ok()
                        .map(|s| s.trim() != "0");
                    streams.push(StreamReport {
                        endpoint: p.display().to_string(),
                        device,
                        readable,
                        writable,
                        busy_poll,
                    });
                }
            }
        }
    }
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: limit points to a valid mutable rlimit structure.
    if unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut limit) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let mut notes = vec![
        "Link rates are per direction; raw ceilings exclude framing and protocol overhead".into(),
        "Physical throughput requires hardware qualification on the target link pair".into(),
        "ConfigFS mount and thunderbolt-stream module loading are explicit host prerequisites"
            .into(),
    ];
    for s in &streams {
        if s.busy_poll == Some(false) {
            notes.push(format!(
                "{}: busy_poll=0; set `echo 1 | sudo tee {}/busy_poll` and run `usb4-rdmad --backend usb4-busy-poll` for lowest AllReduce latency",
                s.endpoint, s.endpoint
            ));
        } else if s.busy_poll.is_none() {
            notes.push(format!(
                "{}: busy_poll attribute missing (kernel thunderbolt_stream omits it); run without --busy-poll using --backend uring --threaded (or --backend usb4 --threaded)",
                s.endpoint
            ));
        }
    }
    Ok(Doctor {
        linux: cfg!(target_os = "linux"),
        configfs_available: configfs.exists(),
        kernel_release: fs::read_to_string("/proc/sys/kernel/osrelease")
            .ok()
            .map(|s| s.trim().into()),
        services,
        links: physical_links(sysfs)?,
        streams,
        memlock_soft: limit.rlim_cur,
        memlock_hard: limit.rlim_max,
        notes,
    })
}
