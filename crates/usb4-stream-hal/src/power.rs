//! Host power-management, PM QoS (`/dev/cpu_dma_latency`), and kernel tuning inspection.

use crate::configfs::{PhysicalLink, Service};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};
use usb4_proto::Result;

/// Holds `/dev/cpu_dma_latency` open with a target microsecond ceiling to prevent
/// deep package C-state exits (C1E/C6) during active busy-poll workloads.
pub struct CpuDmaLatencyGuard {
    _file: File,
    latency_us: i32,
}

impl CpuDmaLatencyGuard {
    pub fn acquire(latency_us: u32) -> Result<Self> {
        let clamped = latency_us.min(i32::MAX as u32) as i32;
        let mut file = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_CLOEXEC)
            .open("/dev/cpu_dma_latency")?;
        file.write_all(&clamped.to_ne_bytes())?;
        file.flush()?;
        Ok(Self {
            _file: file,
            latency_us: clamped,
        })
    }

    pub fn latency_us(&self) -> i32 {
        self.latency_us
    }
}

pub fn is_cpu_dma_latency_writable() -> bool {
    // SAFETY: static NUL-terminated path with read-only access mode check.
    unsafe { libc::access(c"/dev/cpu_dma_latency".as_ptr(), libc::W_OK) == 0 }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct CmdlineFlags {
    pub pcie_aspm_off: bool,
    pub amd_iommu_off: bool,
    pub iommu_pt: bool,
    pub max_cstate: Option<String>,
    pub amdgpu_gttsize_mib: Option<u64>,
    pub ttm_pages_limit: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Usb4PowerEntry {
    pub device: String,
    pub power_control: Option<String>,
    pub clx: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DrmMemoryInfo {
    pub card: String,
    pub vram_bytes: Option<u64>,
    pub gtt_bytes: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HostTuningReport {
    pub pcie_aspm_policy: Option<String>,
    pub cmdline_flags: CmdlineFlags,
    pub usb4_power_states: Vec<Usb4PowerEntry>,
    pub drm_uma: Vec<DrmMemoryInfo>,
    pub cpu_dma_latency_writable: bool,
    pub coupling_available: bool,
    pub warnings: Vec<String>,
}

pub fn parse_aspm_policy(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(start) = trimmed.find('[')
        && let Some(end) = trimmed[start + 1..].find(']')
    {
        let active = trimmed[start + 1..start + 1 + end].trim();
        if !active.is_empty() {
            return Some(active.to_string());
        }
    }
    Some(trimmed.to_string())
}

pub fn parse_cmdline_flags(raw: &str) -> CmdlineFlags {
    let mut flags = CmdlineFlags::default();
    for token in raw.split_whitespace() {
        match token {
            "pcie_aspm=off" => flags.pcie_aspm_off = true,
            "amd_iommu=off" => flags.amd_iommu_off = true,
            "iommu=pt" => flags.iommu_pt = true,
            _ => {
                if let Some(val) = token
                    .strip_prefix("intel_idle.max_cstate=")
                    .or_else(|| token.strip_prefix("processor.max_cstate="))
                {
                    flags.max_cstate = Some(val.to_string());
                } else if let Some(val) = token.strip_prefix("amdgpu.gttsize=") {
                    flags.amdgpu_gttsize_mib = val.parse().ok();
                } else if let Some(val) = token.strip_prefix("ttm.pages_limit=") {
                    flags.ttm_pages_limit = val.parse().ok();
                }
            }
        }
    }
    flags
}

fn read_trimmed(path: &Path) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn scan_usb4_power(sysfs: &Path) -> Vec<Usb4PowerEntry> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(sysfs) else {
        return out;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if !p.is_dir() {
            continue;
        }
        let power_control = read_trimmed(&p.join("power/control"));
        let clx = read_trimmed(&p.join("clx"));
        if power_control.is_some() || clx.is_some() {
            out.push(Usb4PowerEntry {
                device: entry.file_name().to_string_lossy().into_owned(),
                power_control,
                clx,
            });
        }
    }
    out.sort_by(|a, b| a.device.cmp(&b.device));
    out
}

fn scan_drm_uma(drm_root: &Path) -> Vec<DrmMemoryInfo> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(drm_root) else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.starts_with("card") || name.contains('-') {
            continue;
        }
        let dev = entry.path().join("device");
        let vram_bytes =
            read_trimmed(&dev.join("mem_info_vram_total")).and_then(|s| s.parse().ok());
        let gtt_bytes = read_trimmed(&dev.join("mem_info_gtt_total")).and_then(|s| s.parse().ok());
        if vram_bytes.is_some() || gtt_bytes.is_some() {
            out.push(DrmMemoryInfo {
                card: name,
                vram_bytes,
                gtt_bytes,
            });
        }
    }
    out.sort_by(|a, b| a.card.cmp(&b.card));
    out
}

pub fn build_warnings(
    thunderbolt_net_loaded: bool,
    links: &[PhysicalLink],
    services: &[Service],
    pcie_aspm_policy: Option<&str>,
    cmdline: &CmdlineFlags,
    usb4_power_states: &[Usb4PowerEntry],
    drm_uma: &[DrmMemoryInfo],
) -> Vec<String> {
    let mut warnings = Vec::new();
    if thunderbolt_net_loaded {
        warnings.push(
            "thunderbolt_net is loaded and claims one NHI DMA ring per link; blacklist it for multi-rail clusters"
                .into(),
        );
    }
    for link in links {
        if link.rx_gbps_per_lane.is_some_and(|s| s < 20.0)
            || link.tx_gbps_per_lane.is_some_and(|s| s < 20.0)
        {
            warnings.push(format!(
                "link {} trained below 20.0 Gb/s per lane (Gen2 down-training)",
                link.name
            ));
        }
    }
    let mut by_controller: BTreeMap<&str, usize> = BTreeMap::new();
    for svc in services {
        if let Some(ctrl) = svc.controller.as_deref() {
            *by_controller.entry(ctrl).or_insert(0) += 1;
        }
    }
    for (ctrl, count) in by_controller {
        if count > 1 {
            warnings.push(format!(
                "{count} stream services share controller {ctrl}; discrete PCIe 4.0 x4 uplinks cap aggregate bandwidth at ~55.3 Gbps"
            ));
        }
    }
    if !cmdline.pcie_aspm_off && pcie_aspm_policy.is_some_and(|p| p != "performance") {
        warnings.push(format!(
            "PCIe ASPM policy is '{policy}' without pcie_aspm=off; idle wakeups may spike latency",
            policy = pcie_aspm_policy.unwrap_or("unknown")
        ));
    }
    for drm in drm_uma {
        if drm
            .vram_bytes
            .is_some_and(|vram| vram > 2 * 1024 * 1024 * 1024)
        {
            warnings.push(format!(
                "{} reports >2 GiB carved VRAM; minimize BIOS carved VRAM and expand GTT/TTM pools on UMA hosts",
                drm.card
            ));
        }
    }
    for entry in usb4_power_states {
        if entry.power_control.as_deref() == Some("auto") {
            warnings.push(format!(
                "USB4 device {} has power/control=auto; set 'on' during active jobs to avoid runtime PM wakeups",
                entry.device
            ));
        }
    }
    warnings
}

pub fn inspect_host_tuning(
    sysfs: &Path,
    configfs: &Path,
    links: &[PhysicalLink],
    services: &[Service],
) -> HostTuningReport {
    let pcie_aspm_policy = read_trimmed(Path::new("/sys/module/pcie_aspm/parameters/policy"))
        .as_deref()
        .and_then(parse_aspm_policy);
    let cmdline_flags = read_trimmed(Path::new("/proc/cmdline"))
        .as_deref()
        .map(parse_cmdline_flags)
        .unwrap_or_default();
    let usb4_power_states = scan_usb4_power(sysfs);
    let drm_uma = scan_drm_uma(Path::new("/sys/class/drm"));
    let thunderbolt_net_loaded = Path::new("/sys/module/thunderbolt_net").is_dir();
    let warnings = build_warnings(
        thunderbolt_net_loaded,
        links,
        services,
        pcie_aspm_policy.as_deref(),
        &cmdline_flags,
        &usb4_power_states,
        &drm_uma,
    );
    HostTuningReport {
        pcie_aspm_policy,
        cmdline_flags,
        usb4_power_states,
        drm_uma,
        cpu_dma_latency_writable: is_cpu_dma_latency_writable(),
        coupling_available: configfs.join("coupling").is_dir(),
        warnings,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_aspm_policy_and_cmdline() {
        assert_eq!(
            parse_aspm_policy("default [performance] powersave powersupersave"),
            Some("performance".into())
        );
        assert_eq!(parse_aspm_policy("powersave"), Some("powersave".into()));
        assert_eq!(parse_aspm_policy("   "), None);

        let flags = parse_cmdline_flags(
            "BOOT_IMAGE=/vmlinuz root=/dev/nvme0n1 pcie_aspm=off amd_iommu=off intel_idle.max_cstate=1 amdgpu.gttsize=117760 ttm.pages_limit=30408704",
        );
        assert!(flags.pcie_aspm_off);
        assert!(flags.amd_iommu_off);
        assert!(!flags.iommu_pt);
        assert_eq!(flags.max_cstate.as_deref(), Some("1"));
        assert_eq!(flags.amdgpu_gttsize_mib, Some(117760));
        assert_eq!(flags.ttm_pages_limit, Some(30408704));
    }

    #[test]
    fn generates_expected_host_tuning_warnings() {
        let links = vec![PhysicalLink {
            name: "0-1".into(),
            rx_gbps_per_lane: Some(10.0),
            tx_gbps_per_lane: Some(20.0),
            rx_lanes: Some(2),
            tx_lanes: Some(2),
            rx_gbps: Some(20.0),
            tx_gbps: Some(40.0),
            rx_raw_ceiling_gbytes_sec: Some(2.5),
            tx_raw_ceiling_gbytes_sec: Some(5.0),
            router_depth: Some(1),
            asymmetric: true,
        }];
        let services = vec![
            Service {
                name: "0-1.0".into(),
                protocol: "stream".into(),
                protocol_id: Some(1),
                protocol_version: Some(1),
                supported: true,
                negotiated_speed: None,
                rx_gbps: None,
                tx_gbps: None,
                rx_lanes: None,
                tx_lanes: None,
                router_depth: Some(1),
                peer_uuid: None,
                controller: Some("/sys/devices/pci0000:00/0000:00:08.3".into()),
            },
            Service {
                name: "0-2.0".into(),
                protocol: "stream".into(),
                protocol_id: Some(1),
                protocol_version: Some(1),
                supported: true,
                negotiated_speed: None,
                rx_gbps: None,
                tx_gbps: None,
                rx_lanes: None,
                tx_lanes: None,
                router_depth: Some(1),
                peer_uuid: None,
                controller: Some("/sys/devices/pci0000:00/0000:00:08.3".into()),
            },
        ];
        let power = vec![Usb4PowerEntry {
            device: "0-1".into(),
            power_control: Some("auto".into()),
            clx: Some("CL0s CL1".into()),
        }];
        let drm = vec![DrmMemoryInfo {
            card: "card0".into(),
            vram_bytes: Some(8 * 1024 * 1024 * 1024),
            gtt_bytes: Some(64 * 1024 * 1024 * 1024),
        }];
        let warnings = build_warnings(
            true,
            &links,
            &services,
            Some("default"),
            &CmdlineFlags::default(),
            &power,
            &drm,
        );
        assert_eq!(warnings.len(), 6);
    }
}
