use std::path::Path;
use usb4_stream_hal::configfs;

pub(super) struct InitOpts<'a> {
    pub(super) service: Option<String>,
    pub(super) all: bool,
    pub(super) name: String,
    pub(super) in_hopid: i32,
    pub(super) out_hopid: i32,
    pub(super) ring_size: u32,
    pub(super) throttling_ns: u32,
    pub(super) busy_poll: bool,
    pub(super) reset: bool,
    pub(super) apply: bool,
    pub(super) configfs: &'a Path,
    pub(super) sysfs: &'a Path,
    pub(super) as_json: bool,
}

pub(super) struct CoupleOpts<'a> {
    pub(super) name: String,
    pub(super) left: Option<String>,
    pub(super) right: Option<String>,
    pub(super) reset: bool,
    pub(super) teardown: bool,
    pub(super) apply: bool,
    pub(super) configfs: &'a Path,
    pub(super) as_json: bool,
}

pub(super) fn resolve_init_service(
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

pub(super) fn resolve_init_targets(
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

pub(super) fn cmd_init(opts: InitOpts<'_>) -> anyhow::Result<()> {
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

pub(super) fn cmd_teardown(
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

pub(super) fn cmd_couple(opts: CoupleOpts<'_>) -> anyhow::Result<()> {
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
