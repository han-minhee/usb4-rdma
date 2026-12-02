//! macOS diagnostics for Apple RDMA over Thunderbolt (Technical Note TN3205, macOS 26.2+).

use crate::tb_rdma::VerbsApi;
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct MacOsRdmaDevice {
    pub name: String,
    pub guid: Option<String>,
    pub port_state: Option<i32>,
    pub active: bool,
}

#[derive(Debug, Serialize)]
pub struct MacOsDoctor {
    pub os: &'static str,
    pub arch: &'static str,
    pub macos_version: Option<String>,
    pub librdma_loaded: bool,
    pub librdma_error: Option<String>,
    pub devices: Vec<MacOsRdmaDevice>,
    pub hardware_acceptance: bool,
    pub notes: Vec<String>,
}

pub fn doctor() -> MacOsDoctor {
    let macos_version = std::process::Command::new("sw_vers")
        .arg("-productVersion")
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string());

    let (librdma_loaded, librdma_error, devices) = match VerbsApi::load() {
        Ok(api) => {
            let devs = api
                .probe_devices()
                .into_iter()
                .map(|(name, guid, port_state)| MacOsRdmaDevice {
                    name,
                    guid: guid.map(|g| format!("{g:016x}")),
                    port_state,
                    active: port_state == Some(4),
                })
                .collect();
            (true, None, devs)
        }
        Err(err) => (false, Some(err.to_string()), Vec::new()),
    };

    MacOsDoctor {
        os: std::env::consts::OS,
        arch: std::env::consts::ARCH,
        macos_version,
        librdma_loaded,
        librdma_error,
        devices,
        hardware_acceptance: false,
        notes: vec![
            "Reference: Apple Technical Note TN3205 (Low-latency communication with RDMA over Thunderbolt, macOS 26.2+)".into(),
            "Enable in macOS Recovery Terminal via `rdma_ctl enable`, then verify `ibv_devices` and `ibv_devinfo`".into(),
            "Assign link-local IPv4 addresses on Thunderbolt interfaces so macOS publishes IPv4-mapped GIDs".into(),
            "Use --backend emulated for local Unix-socket software testing without Thunderbolt 5 hardware".into(),
        ],
    }
}
