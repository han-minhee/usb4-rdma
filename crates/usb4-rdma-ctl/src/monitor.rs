use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

use super::resolve_socket;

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

pub(super) fn cmd_monitor(
    socket: Option<PathBuf>,
    links: bool,
    as_json: bool,
) -> anyhow::Result<()> {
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
