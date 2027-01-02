//! NDv2 provider discovery, `/30` subnet ambiguity detection, and actionable diagnostics.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::path::PathBuf;

/// Classified subnet entry for a discovered USB4 P2P IPv4 address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Nd2SubnetInfo {
    pub ip: Ipv4Addr,
    pub is_link_local: bool,
    /// Inferred `/30` network base (aligned to 4-address boundary) when non-link-local.
    pub slash30_network: Ipv4Addr,
}

/// Result of analyzing IPv4 addresses bound to `windows-usb4-rdma` adapters.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Nd2AddressAnalysis {
    pub addresses: Vec<Nd2SubnetInfo>,
    pub has_ambiguous_link_local: bool,
    pub overlapping_slash30: Vec<Ipv4Addr>,
    pub duplicate_ips: Vec<Ipv4Addr>,
    pub warnings: Vec<String>,
}

/// Full readiness probe report for `windows-usb4-rdma` (`ndprov.dll` NDv2).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Nd2ProbeReport {
    pub available: bool,
    pub dll_loaded: bool,
    pub dll_path: Option<PathBuf>,
    pub adapter_addresses: Vec<Ipv4Addr>,
    pub analysis: Nd2AddressAnalysis,
    pub reason: Option<String>,
    pub hints: Vec<String>,
}

/// Return the `/30` network address containing `ip`.
#[inline]
pub const fn slash30_base(ip: Ipv4Addr) -> Ipv4Addr {
    let [a, b, c, d] = ip.octets();
    Ipv4Addr::new(a, b, c, d & 0xFC)
}

/// Analyze NDv2 adapter IPv4 addresses for `169.254.0.0/16` ambiguity and `/30` collisions.
///
/// With multiple USB4 cables on Windows, default APIPA `169.254.0.0/16` subnets overlap across
/// adapters and cause `NdResolveAddress` / routing to pick the wrong rail. Assign each cable its
/// own `/30` (e.g. `192.168.10.1/30 <-> .2/30`, `192.168.20.1/30 <-> .2/30`).
pub fn analyze_addresses(addrs: &[Ipv4Addr]) -> Nd2AddressAnalysis {
    let mut entries = Vec::with_capacity(addrs.len());
    let mut link_local_count = 0usize;
    let mut seen_ips: BTreeSet<Ipv4Addr> = BTreeSet::new();
    let mut dup_ips: BTreeSet<Ipv4Addr> = BTreeSet::new();
    let mut slash30_counts: BTreeMap<Ipv4Addr, usize> = BTreeMap::new();

    for &ip in addrs {
        if !seen_ips.insert(ip) {
            dup_ips.insert(ip);
        }
        let is_ll = ip.is_link_local();
        if is_ll {
            link_local_count += 1;
        }
        let net = slash30_base(ip);
        if !is_ll {
            *slash30_counts.entry(net).or_insert(0) += 1;
        }
        entries.push(Nd2SubnetInfo {
            ip,
            is_link_local: is_ll,
            slash30_network: net,
        });
    }

    let has_ambiguous_link_local = addrs.len() > 1 && link_local_count > 0;
    let overlapping_slash30: Vec<Ipv4Addr> = slash30_counts
        .into_iter()
        .filter_map(|(net, count)| (count > 1).then_some(net))
        .collect();
    let duplicate_ips: Vec<Ipv4Addr> = dup_ips.into_iter().collect();

    let mut warnings = Vec::new();
    if !duplicate_ips.is_empty() {
        warnings.push(format!(
            "Duplicate IPv4 address(es) on USB4 RDMA adapters: {duplicate_ips:?}"
        ));
    }
    if has_ambiguous_link_local {
        warnings.push(
            "Multiple USB4 adapters detected with link-local 169.254.0.0/16 address(es); \
             Windows routes overlap and break NdResolveAddress. Assign distinct /30 subnets \
             per cable (e.g. 192.168.10.1/30, 192.168.20.1/30)."
                .to_owned(),
        );
    }
    if !overlapping_slash30.is_empty() {
        warnings.push(format!(
            "Multiple USB4 RDMA adapter addresses share the same /30 subnet(s): {overlapping_slash30:?}; \
             assign one unique /30 per cable."
        ));
    }

    Nd2AddressAnalysis {
        addresses: entries,
        has_ambiguous_link_local,
        overlapping_slash30,
        duplicate_ips,
        warnings,
    }
}

fn default_setup_hints() -> Vec<String> {
    vec![
        "Install microsoft/windows-usb4-rdma v0.1.1 to C:\\Tools\\windows-usb4-rdma\\ndprov.dll (or set USB4_NDPROV_PATH)."
            .to_owned(),
        "Run `ndprov_install.exe install` from an elevated prompt to register CLSID {1F6A4848-5D04-4C77-B96C-4AB28A39449D}."
            .to_owned(),
        "Windows assigns gateway-less USB4 P2P adapters to the Public firewall profile; allow your /30 subnet (or set Private) before connecting."
            .to_owned(),
    ]
}

/// Probe `microsoft/windows-usb4-rdma` (`ndprov.dll` NDv2) readiness on the current host.
#[cfg(target_os = "windows")]
pub fn probe_nd2() -> Nd2ProbeReport {
    match super::ffi::LoadedNd2Provider::load() {
        Ok(provider) => match provider.query_ipv4_addresses() {
            Ok(addrs) => {
                let analysis = analyze_addresses(&addrs);
                let mut hints = analysis.warnings.clone();
                if addrs.is_empty() {
                    hints.push(
                        "ndprov.dll loaded, but no USB4 P2P adapter IPv4 addresses were returned. Confirm a USB4 cable is attached and the adapter is Up."
                            .to_owned(),
                    );
                }
                hints.push(
                    "Windows assigns gateway-less USB4 P2P adapters to the Public firewall profile; scope firewall rules to your /30 subnet."
                        .to_owned(),
                );
                Nd2ProbeReport {
                    available: !addrs.is_empty(),
                    dll_loaded: true,
                    dll_path: Some(provider.dll_path.clone()),
                    adapter_addresses: addrs,
                    analysis,
                    reason: None,
                    hints,
                }
            }
            Err(e) => Nd2ProbeReport {
                available: false,
                dll_loaded: true,
                dll_path: Some(provider.dll_path.clone()),
                adapter_addresses: Vec::new(),
                analysis: Nd2AddressAnalysis::default(),
                reason: Some(e.to_string()),
                hints: default_setup_hints(),
            },
        },
        Err(e) => Nd2ProbeReport {
            available: false,
            dll_loaded: false,
            dll_path: None,
            adapter_addresses: Vec::new(),
            analysis: Nd2AddressAnalysis::default(),
            reason: Some(e.to_string()),
            hints: default_setup_hints(),
        },
    }
}

/// Probe stub on non-Windows hosts.
#[cfg(not(target_os = "windows"))]
pub fn probe_nd2() -> Nd2ProbeReport {
    Nd2ProbeReport {
        available: false,
        dll_loaded: false,
        dll_path: None,
        adapter_addresses: Vec::new(),
        analysis: Nd2AddressAnalysis::default(),
        reason: Some(
            "windows-usb4-nd2 is only available on Windows 11 with ndprov.dll (v0.1.1)".to_owned(),
        ),
        hints: default_setup_hints(),
    }
}
