use super::Backend;
use super::cluster::LocalEndpoint;
use sha2::{Digest, Sha256};
use std::path::Path;
use usb4_rdma_core::config::{Cluster, Link};
#[cfg(unix)]
use usb4_rdma_ctl::lifecycle;
use usb4_stream_hal::auto::{EndpointSpec, parse_endpoint};
use usb4_stream_hal::{LinkCapabilities, StreamTransport, usb4_ip};

mod configured;
mod multi_peer;
mod open;
mod zero_config;

use configured::open_base_link_group;
pub(super) use multi_peer::{MultiPeerNetOpts, open_multi_peer_network_cluster};
#[cfg(test)]
pub(super) use open::native_device;
pub(super) use zero_config::{ZeroConfigNetOpts, open_zero_config_network_cluster};

pub(super) struct LinkOpts<'a> {
    pub(super) cluster: &'a Cluster,
    pub(super) node: u32,
    pub(super) backend: Backend,
    pub(super) effective_backend: Backend,
    pub(super) dir: Option<&'a Path>,
    pub(super) local_endpoints: Option<&'a [LocalEndpoint]>,
    pub(super) rdma_device: Option<&'a str>,
    pub(super) sqpoll: bool,
    pub(super) threaded_opt: Option<bool>,
    pub(super) default_threaded: bool,
    pub(super) usb4_ip_uring: bool,
    pub(super) usb4_ip_express: bool,
    pub(super) spin_us: u64,
    pub(super) rx_cap: usize,
    pub(super) ccd_cores: &'a [usize],
}

#[derive(Clone, Copy)]
pub(super) struct LinkRuntime {
    pub(super) backend: Backend,
    #[cfg_attr(not(all(target_os = "linux", feature = "uring")), allow(dead_code))]
    pub(super) sqpoll: bool,
    pub(super) threaded: bool,
    pub(super) usb4_ip_uring: bool,
    pub(super) spin_us: u64,
    pub(super) rx_cap: usize,
}

pub(super) fn wrap_usb4_ip_stream(
    stream: std::net::TcpStream,
    ctrl_stream: Option<std::net::TcpStream>,
    caps: LinkCapabilities,
    rt: LinkRuntime,
    pin_core: Option<usize>,
) -> anyhow::Result<Box<dyn StreamTransport>> {
    if rt.threaded {
        Ok(Box::new(
            usb4_stream_hal::threaded::ThreadedLink::spawn_tcp_dual_pinned(
                stream,
                ctrl_stream,
                caps,
                rt.spin_us,
                rt.usb4_ip_uring,
                rt.sqpoll,
                pin_core,
            )?
            .with_receive_capacity(rt.rx_cap),
        ))
    } else {
        Ok(Box::new(usb4_ip::open_link(stream, caps, rt.rx_cap)?))
    }
}

pub(super) fn controller_group(controller: &str) -> u64 {
    let d = Sha256::digest(controller.as_bytes());
    u64::from_le_bytes([d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7]])
}

pub(super) fn network_remote_addr(cfg_remote_ep: &str, link_id: &str) -> anyhow::Result<String> {
    match parse_endpoint(cfg_remote_ep)? {
        EndpointSpec::Auto { addr, .. }
        | EndpointSpec::Rdma { addr, .. }
        | EndpointSpec::Usb4Ip { addr, .. }
        | EndpointSpec::Nd2 { addr, .. } => Ok(addr),
        EndpointSpec::Usb4Stream(_) => {
            anyhow::bail!("cannot mix ConfigFS and network URI on link {link_id}")
        }
    }
}

fn base_link_id(id: &str) -> &str {
    id.split_once('#').map_or(id, |(base, _)| base)
}

pub(super) struct BaseLinkGroup<'a> {
    pub(super) entries: Vec<(usize, &'a Link)>,
    pub(super) local_eps: Vec<Option<LocalEndpoint>>,
}

pub(super) fn open_links(opts: LinkOpts<'_>) -> anyhow::Result<Vec<Box<dyn StreamTransport>>> {
    let LinkOpts {
        cluster: c,
        node,
        backend,
        effective_backend,
        dir,
        local_endpoints,
        rdma_device,
        sqpoll,
        threaded_opt,
        default_threaded,
        usb4_ip_uring,
        usb4_ip_express,
        spin_us,
        rx_cap,
        ccd_cores,
    } = opts;
    c.node(node)?;
    anyhow::ensure!(
        !sqpoll || matches!(effective_backend, Backend::Uring | Backend::EmulatedUring),
        "SQPOLL requires uring backend"
    );
    let rt = LinkRuntime {
        backend,
        sqpoll,
        threaded: threaded_opt.unwrap_or(default_threaded),
        usb4_ip_uring,
        spin_us,
        rx_cap,
    };
    let sysfs = Path::new("/sys/bus/thunderbolt/devices");

    // Collect local links in exact cluster order and group expanded sub-lanes by (base_id, peer).
    let mut groups: Vec<BaseLinkGroup<'_>> = Vec::new();
    let mut group_map: std::collections::BTreeMap<(String, u32), usize> =
        std::collections::BTreeMap::new();
    let mut total_local = 0usize;
    let mut local_idx = 0usize;
    for l in &c.links {
        let peer = if l.a == node {
            l.b
        } else if l.b == node {
            l.a
        } else {
            continue;
        };
        let ep_opt = if let Some(eps) = local_endpoints {
            let ep = eps
                .get(local_idx)
                .ok_or_else(|| anyhow::anyhow!("local endpoint count mismatch"))?;
            local_idx += 1;
            Some(ep.clone())
        } else {
            None
        };
        let out_pos = total_local;
        total_local += 1;
        let key = (base_link_id(&l.id).to_string(), peer);
        let g_idx = *group_map.entry(key).or_insert_with(|| {
            let idx = groups.len();
            groups.push(BaseLinkGroup {
                entries: Vec::new(),
                local_eps: Vec::new(),
            });
            idx
        });
        groups[g_idx].entries.push((out_pos, l));
        groups[g_idx].local_eps.push(ep_opt);
    }

    // Open all base link groups concurrently and reassemble in exact `c.links` order.
    let opened_groups: Vec<Vec<(usize, Box<dyn StreamTransport>)>> = std::thread::scope(|scope| {
        let handles: Vec<_> = groups
            .into_iter()
            .enumerate()
            .map(|(g_idx, group)| {
                scope.spawn(
                    move || -> anyhow::Result<Vec<(usize, Box<dyn StreamTransport>)>> {
                        anyhow::ensure!(!lifecycle::stopping(), "interrupted while opening links");
                        open_base_link_group(
                            c,
                            node,
                            g_idx,
                            group,
                            dir,
                            rdma_device,
                            rt,
                            threaded_opt,
                            usb4_ip_express,
                            ccd_cores,
                            sysfs,
                        )
                    },
                )
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("link open thread panicked"))
            .collect::<anyhow::Result<Vec<_>>>()
    })?;

    let mut slots: Vec<Option<Box<dyn StreamTransport>>> = (0..total_local).map(|_| None).collect();
    for g in opened_groups {
        for (pos, link) in g {
            slots[pos] = Some(link);
        }
    }
    slots
        .into_iter()
        .map(|s| s.ok_or_else(|| anyhow::anyhow!("missing opened link")))
        .collect()
}
