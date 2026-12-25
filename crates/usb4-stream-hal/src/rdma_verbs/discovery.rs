//! Native RDMA Verbs (`libibverbs` / macOS `/usr/lib/librdma.dylib`) transport.
//!
//! Loads the system RDMA verbs library dynamically at runtime via `libloading`
//! so builds succeed cleanly without C header/linker dependencies on either
//! macOS (Apple Silicon Thunderbolt RDMA, macOS 26.2+) or Linux (`libibverbs.so.1`).
//!
//! Uses a fixed 2-MR ring design (`64` TX slots + `128` RX slots of `65_664` bytes)
//! to guarantee zero per-packet heap allocation while staying well below Apple's
//! early-driver memory-region ceiling.

use serde::Serialize;
use std::{
    ffi::{CStr, c_int},
    sync::Arc,
};

use super::*;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RdmaDeviceInfo {
    pub name: String,
    pub guid: String,
    pub transport_type: i32,
    pub link_layer: u8,
    pub is_thunderbolt: bool,
    pub port_active: bool,
    pub active_mtu: i32,
    pub speed_mbps: u32,
    pub gid_index: u8,
    pub gid: [u8; 16],
}

#[derive(Debug, Clone, Serialize)]
pub struct RdmaDiscoveryReport {
    pub library_loaded: bool,
    pub devices: Vec<RdmaDeviceInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

pub(super) fn is_thunderbolt_device(name: &str, transport_type: i32, link_layer: u8) -> bool {
    transport_type == IBV_TRANSPORT_THUNDERBOLT
        || link_layer == IBV_LINK_LAYER_THUNDERBOLT
        || name.starts_with("rdma_en")
        || name.starts_with("tb")
        || name.starts_with("odl")
        || name.starts_with("apple_rdma")
        || name.starts_with("usb4")
}

pub(super) fn infer_port_speed_mbps(port_attr: &IbvPortAttr, _is_tb: bool) -> u32 {
    let per_lane_mbps: u32 = match port_attr.active_speed {
        1 => 2_500,
        2 => 5_000,
        4 | 8 => 10_000,
        16 => 14_000,
        32 => 25_000,
        64 => 50_000,
        128 => 100_000,
        _ => 0,
    };
    let width: u32 = match port_attr.active_width {
        1 => 1,
        2 => 4,
        4 => 8,
        8 => 12,
        16 => 2,
        _ => 0,
    };
    if per_lane_mbps > 0 && width > 0 {
        return per_lane_mbps.saturating_mul(width);
    }
    40_000
}

fn empty_devices_note() -> Option<String> {
    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = std::process::Command::new("rdma_ctl")
            .arg("status")
            .output()
        {
            let status = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !status.is_empty() {
                return Some(format!(
                    "rdma_ctl status: {status} (native Thunderbolt RDMA requires Recovery OS 'rdma_ctl enable' on TB5 Macs; TB4 Macs are not natively supported)"
                ));
            }
        }
    }
    None
}

pub(super) fn format_guid(guid: u64) -> String {
    let b = guid.to_be_bytes();
    format!(
        "{:02x}{:02x}:{:02x}{:02x}:{:02x}{:02x}:{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]
    )
}

pub(super) fn query_best_gid(
    api: &VerbsApi,
    ctx: *mut IbvContext,
    port: u8,
    is_tb: bool,
) -> (u8, [u8; 16]) {
    let candidates: &[u8] = if is_tb { &[1, 0] } else { &[0, 1] };
    for &idx in candidates {
        let mut gid = IbvGid::default();
        // SAFETY: `ctx` is a valid opened device context and `gid` is writable.
        let rc = unsafe { (api.query_gid)(ctx, port, c_int::from(idx), &mut gid) };
        // SAFETY: `gid.raw` is a 16-byte representation of the queried GID.
        let raw = unsafe { gid.raw };
        if rc == 0 && raw.iter().any(|&b| b != 0) {
            return (idx, raw);
        }
    }
    (if is_tb { 1 } else { 0 }, [0; 16])
}

/// Discover available RDMA Verbs devices (macOS Thunderbolt RDMA or Linux InfiniBand/RoCE).
pub fn discover_rdma_devices() -> RdmaDiscoveryReport {
    let api = match VerbsApi::load() {
        Ok(a) => a,
        Err(err) => {
            return RdmaDiscoveryReport {
                library_loaded: false,
                devices: Vec::new(),
                note: Some(err.to_string()),
            };
        }
    };
    let mut count: c_int = 0;
    // SAFETY: `count` is valid stack storage.
    let list = unsafe { (api.get_device_list)(&mut count) };
    if list.is_null() {
        return RdmaDiscoveryReport {
            library_loaded: true,
            devices: Vec::new(),
            note: Some("ibv_get_device_list returned null".into()),
        };
    }
    struct ListGuard(Arc<VerbsApi>, *mut *mut IbvDevice);
    impl Drop for ListGuard {
        fn drop(&mut self) {
            // SAFETY: `self.1` was returned by `ibv_get_device_list`.
            unsafe { (self.0.free_device_list)(self.1) };
        }
    }
    let _guard = ListGuard(Arc::clone(&api), list);

    let mut devices = Vec::new();
    for i in 0..count.max(0) as usize {
        // SAFETY: `list` has `count` valid entries followed by NULL.
        let dev = unsafe { *list.add(i) };
        if dev.is_null() {
            break;
        }
        // SAFETY: `dev` is a valid device pointer from `ibv_get_device_list`.
        let name_ptr = unsafe { (api.get_device_name)(dev) };
        let name = if name_ptr.is_null() {
            format!("rdma{i}")
        } else {
            // SAFETY: `get_device_name` returns a NUL-terminated static/device string.
            unsafe { CStr::from_ptr(name_ptr) }
                .to_string_lossy()
                .into_owned()
        };
        // SAFETY: `dev` is valid.
        let guid = unsafe { (api.get_device_guid)(dev) };
        // SAFETY: `dev` is valid `IbvDevice`.
        let transport_type = unsafe { (*dev).transport_type };
        // SAFETY: `dev` is valid.
        let ctx = unsafe { (api.open_device)(dev) };
        if ctx.is_null() {
            continue;
        }
        // SAFETY: `ctx` is an opened live `IbvContext`.
        let port_attr = unsafe { api.query_port(ctx, 1) }.unwrap_or_default();
        let is_tb = is_thunderbolt_device(&name, transport_type, port_attr.link_layer);
        let (gid_index, gid) = query_best_gid(&api, ctx, 1, is_tb);
        let speed_mbps = infer_port_speed_mbps(&port_attr, is_tb);
        devices.push(RdmaDeviceInfo {
            name,
            guid: format_guid(guid),
            transport_type,
            link_layer: port_attr.link_layer,
            is_thunderbolt: is_tb,
            port_active: port_attr.state == IBV_PORT_ACTIVE,
            active_mtu: port_attr.active_mtu,
            speed_mbps,
            gid_index,
            gid,
        });
        // SAFETY: `ctx` was opened above and is no longer used.
        unsafe {
            let _ = (api.close_device)(ctx);
        }
    }
    let note = if devices.is_empty() {
        empty_devices_note()
    } else {
        None
    };
    RdmaDiscoveryReport {
        library_loaded: true,
        devices,
        note,
    }
}
