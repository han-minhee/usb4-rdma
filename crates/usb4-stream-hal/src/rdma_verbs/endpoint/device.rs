use std::{
    ffi::{CStr, c_int},
    sync::Arc,
};
use usb4_proto::{Error, Result};

use super::super::*;

fn local_iface_for_ip(target: std::net::IpAddr) -> Option<String> {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: `head` is an out-pointer populated by `getifaddrs` and freed via `freeifaddrs`.
    if unsafe { libc::getifaddrs(&mut head) } != 0 || head.is_null() {
        return None;
    }
    struct Guard(*mut libc::ifaddrs);
    impl Drop for Guard {
        fn drop(&mut self) {
            // SAFETY: `self.0` was returned by a successful `getifaddrs` call.
            unsafe { libc::freeifaddrs(self.0) };
        }
    }
    let _guard = Guard(head);
    let mut cur = head;
    while !cur.is_null() {
        // SAFETY: `cur` points to a valid node in the `ifaddrs` linked list.
        let ifa = unsafe { &*cur };
        if !ifa.ifa_name.is_null() && !ifa.ifa_addr.is_null() {
            // SAFETY: `ifa_addr` points to a valid socket address structure.
            let family = unsafe { (*ifa.ifa_addr).sa_family } as c_int;
            let matched = match (target, family) {
                (std::net::IpAddr::V4(want), libc::AF_INET) => {
                    // SAFETY: `sa_family == AF_INET` guarantees `sockaddr_in` layout.
                    let sin = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_in>()) };
                    std::net::Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr)) == want
                }
                (std::net::IpAddr::V6(want), libc::AF_INET6) => {
                    // SAFETY: `sa_family == AF_INET6` guarantees `sockaddr_in6` layout.
                    let sin6 = unsafe { &*(ifa.ifa_addr.cast::<libc::sockaddr_in6>()) };
                    std::net::Ipv6Addr::from(sin6.sin6_addr.s6_addr) == want
                }
                _ => false,
            };
            if matched {
                // SAFETY: `ifa_name` is a NUL-terminated C string owned by the `ifaddrs` list.
                return Some(
                    unsafe { CStr::from_ptr(ifa.ifa_name) }
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
        cur = ifa.ifa_next;
    }
    None
}

fn rdma_device_matches_iface(dev_name: &str, iface: &str) -> bool {
    #[cfg(target_os = "macos")]
    {
        dev_name == format!("rdma_{iface}")
    }
    #[cfg(target_os = "linux")]
    {
        let ndevs = std::path::Path::new("/sys/class/infiniband")
            .join(dev_name)
            .join("ports/1/gid_attrs/ndevs");
        if let Ok(entries) = std::fs::read_dir(ndevs) {
            for entry in entries.flatten() {
                if std::fs::read_to_string(entry.path())
                    .ok()
                    .is_some_and(|s| s.trim() == iface)
                {
                    return true;
                }
            }
        }
        false
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (dev_name, iface);
        false
    }
}

pub(super) fn select_active_device(
    api: &Arc<VerbsApi>,
    device_name: Option<&str>,
    local_ip: Option<std::net::IpAddr>,
    prefer_thunderbolt: bool,
) -> Result<(*mut IbvContext, IbvPortAttr, u64, bool)> {
    let matched_iface = if device_name.is_none() {
        local_ip.and_then(local_iface_for_ip)
    } else {
        None
    };
    let mut count: c_int = 0;
    // SAFETY: `count` is valid stack storage.
    let list = unsafe { (api.get_device_list)(&mut count) };
    if list.is_null() || count <= 0 {
        if !list.is_null() {
            // SAFETY: `list` was returned by `ibv_get_device_list`.
            unsafe { (api.free_device_list)(list) };
        }
        return Err(Error::Config("no RDMA verbs devices available".into()));
    }
    struct ListGuard(Arc<VerbsApi>, *mut *mut IbvDevice);
    impl Drop for ListGuard {
        fn drop(&mut self) {
            // SAFETY: `self.1` was returned by `ibv_get_device_list`.
            unsafe { (self.0.free_device_list)(self.1) };
        }
    }
    let _guard = ListGuard(Arc::clone(api), list);

    let mut chosen: Option<(
        *mut IbvDevice,
        *mut IbvContext,
        IbvPortAttr,
        u64,
        bool,
        bool,
    )> = None;
    for i in 0..count as usize {
        // SAFETY: `i < count` within `ibv_get_device_list` array.
        let dev = unsafe { *list.add(i) };
        if dev.is_null() {
            continue;
        }
        // SAFETY: `dev` is valid.
        let name_ptr = unsafe { (api.get_device_name)(dev) };
        let name = if name_ptr.is_null() {
            String::new()
        } else {
            // SAFETY: `get_device_name` returns a NUL-terminated string.
            unsafe { CStr::from_ptr(name_ptr) }
                .to_string_lossy()
                .into_owned()
        };
        if let Some(wanted) = device_name
            && name != wanted
        {
            continue;
        }
        // SAFETY: `dev` is valid.
        let ctx = unsafe { (api.open_device)(dev) };
        if ctx.is_null() {
            continue;
        }
        // SAFETY: `ctx` is an opened live `IbvContext`.
        let Ok(port_attr) = (unsafe { api.query_port(ctx, 1) }) else {
            // SAFETY: `ctx` was opened above.
            unsafe {
                let _ = (api.close_device)(ctx);
            }
            continue;
        };
        if port_attr.state != IBV_PORT_ACTIVE {
            // SAFETY: `ctx` was opened above.
            unsafe {
                let _ = (api.close_device)(ctx);
            }
            continue;
        }
        // SAFETY: `dev` is valid.
        let transport_type = unsafe { (*dev).transport_type };
        let is_tb = is_thunderbolt_device(&name, transport_type, port_attr.link_layer);
        let iface_match = matched_iface
            .as_deref()
            .is_some_and(|ifname| rdma_device_matches_iface(&name, ifname));
        // SAFETY: `dev` is valid.
        let guid = unsafe { (api.get_device_guid)(dev) };
        let replace = chosen
            .as_ref()
            .is_none_or(|(_, _, _, _, prev_tb, prev_match)| {
                (iface_match, prefer_thunderbolt && is_tb)
                    > (*prev_match, prefer_thunderbolt && *prev_tb)
            });
        if replace {
            if let Some((_, prev_ctx, _, _, _, _)) = chosen.take() {
                // SAFETY: closing unselected context.
                unsafe {
                    let _ = (api.close_device)(prev_ctx);
                }
            }
            chosen = Some((dev, ctx, port_attr, guid, is_tb, iface_match));
            if device_name.is_some()
                || iface_match
                || (matched_iface.is_none() && prefer_thunderbolt && is_tb)
            {
                break;
            }
        } else {
            // SAFETY: closing unselected context.
            unsafe {
                let _ = (api.close_device)(ctx);
            }
        }
    }

    let (_dev, ctx, port_attr, guid, is_tb, _iface_match) = chosen.ok_or_else(|| {
        Error::Config("no active RDMA verbs port found (check `rdma_ctl status` / cable)".into())
    })?;
    Ok((ctx, port_attr, guid, is_tb))
}
