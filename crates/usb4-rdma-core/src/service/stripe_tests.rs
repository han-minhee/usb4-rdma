use crate::{
    AccessFlags, ChecksumMode, Context, Error, Fabric, Service, WcOpcode, WcStatus,
    config::{Cluster, Link, Node},
    ipc::{Server, Welcome},
};
use std::{
    os::unix::net::UnixStream,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use usb4_stream_hal::{
    LinkCapabilities, TransportKind,
    memory::{DUAL_STRIPE_CHUNK, DUAL_STRIPE_THRESHOLD, StripeSchedule},
    stream::StreamLink,
};

fn bonded_cluster() -> Cluster {
    Cluster {
        epoch: 77,
        nodes: vec![
            Node {
                id: 0,
                name: "n0".into(),
            },
            Node {
                id: 1,
                name: "n1".into(),
            },
        ],
        links: ["l0", "l1"]
            .into_iter()
            .enumerate()
            .map(|(i, id)| Link {
                id: id.into(),
                a: 0,
                b: 1,
                endpoint_a: format!("e{}", i * 2),
                endpoint_b: format!("e{}", i * 2 + 1),
                controller_a: format!("c{i}"),
                controller_b: format!("c{i}"),
                speed_mbps: 40_000,
                speed_a_to_b_mbps: None,
                speed_b_to_a_mbps: None,
                streams: None,
                express: None,
            })
            .collect(),
        queue_depth: 16,
        timeout_ms: 2000,
        routing: crate::config::RoutingPolicy::Ecmp,
    }
}

fn build_bonded_fabrics(cluster: &Cluster) -> (Fabric, Fabric) {
    let caps = |peer, group| LinkCapabilities {
        peer,
        speed_mbps: 40_000,
        rx_speed_mbps: 0,
        controller_group: group,
        transport_kind: TransportKind::Emulated,
        kernel_copies: false,
        fixed_buffers: false,
        sqpoll: false,
        zero_copy_dma: false,
    };
    let mut links0 = Vec::new();
    let mut links1 = Vec::new();
    for idx in 0..cluster.links.len() {
        let (a, b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        b.set_nonblocking(true).unwrap();
        links0.push(Box::new(StreamLink::new(Box::new(a), caps(1, idx as u64)))
            as Box<dyn usb4_stream_hal::StreamTransport>);
        links1.push(Box::new(StreamLink::new(Box::new(b), caps(0, idx as u64)))
            as Box<dyn usb4_stream_hal::StreamTransport>);
    }
    let mut f0 = Fabric::new(cluster, 0, links0)
        .unwrap()
        .with_checksum_mode(ChecksumMode::HeaderOnly);
    let mut f1 = Fabric::new(cluster, 1, links1)
        .unwrap()
        .with_checksum_mode(ChecksumMode::HeaderOnly);
    let base = Instant::now();
    for step in 0..200 {
        let t = base + Duration::from_millis(step);
        f0.poll_at(t).unwrap();
        f1.poll_at(t).unwrap();
        f0.flush_tx().unwrap();
        f1.flush_tx().unwrap();
        if f0.ready() && f1.ready() {
            break;
        }
    }
    assert!(f0.ready() && f1.ready());
    (f0, f1)
}

#[test]
fn single_one_wr_with_imm_stripes_dual_links_and_completes_once() {
    let cluster = bonded_cluster();
    let (f0, f1) = build_bonded_fabrics(&cluster);
    let tmp = std::env::temp_dir().join(format!(
        "u4rd-stripe-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp).unwrap();
    let srv0 = Server::bind(
        &tmp.join("n0.sock"),
        Welcome {
            node: 0,
            epoch: cluster.epoch,
            digest: cluster.digest(),
            client: 0,
        },
    )
    .unwrap();
    let srv1 = Server::bind(
        &tmp.join("n1.sock"),
        Welcome {
            node: 1,
            epoch: cluster.epoch,
            digest: cluster.digest(),
            client: 0,
        },
    )
    .unwrap();
    let s0 = Service::with_max_mr_bytes(f0, srv0, cluster.timeout_ms, 8 * 1024 * 1024);
    let s1 = Service::with_max_mr_bytes(f1, srv1, cluster.timeout_ms, 8 * 1024 * 1024);
    let stop0 = Arc::new(AtomicBool::new(false));
    let stop1 = Arc::new(AtomicBool::new(false));
    let t0 = {
        let stop = stop0.clone();
        std::thread::spawn(move || -> Result<(), Error> {
            let mut service = s0;
            while !stop.load(Ordering::Acquire) {
                service.tick(Instant::now(), true, u32::MAX, false)?;
                std::thread::yield_now();
            }
            Ok(())
        })
    };
    let t1 = {
        let stop = stop1.clone();
        std::thread::spawn(move || -> Result<(), Error> {
            let mut service = s1;
            while !stop.load(Ordering::Acquire) {
                service.tick(Instant::now(), true, u32::MAX, false)?;
                std::thread::yield_now();
            }
            Ok(())
        })
    };

    let ctx0 = Context::open(tmp.join("n0.sock")).unwrap();
    let ctx1 = Context::open(tmp.join("n1.sock")).unwrap();
    let pd0 = ctx0.alloc_pd();
    let pd1 = ctx1.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq1 = ctx1.create_cq().unwrap();
    let listener = pd1.listen().unwrap();
    let handle = listener.handle();
    let (qp0, qp1) = std::thread::scope(|s| {
        let accept = s.spawn(|| listener.accept(&cq1, &cq1, Duration::from_secs(5)).unwrap());
        let qp0 = pd0.connect(&handle, &cq0, &cq0).unwrap();
        (qp0, accept.join().unwrap())
    });

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let size = DUAL_STRIPE_THRESHOLD;
    let mr0 = pd0.alloc_mr(size, all).unwrap();
    let mr1 = pd1.alloc_mr(size, all).unwrap();
    let imm_mr = pd1.alloc_mr(64, all).unwrap();
    let pattern: Vec<u8> = (0..size).map(|i| ((i * 7 + 3) & 0xFF) as u8).collect();
    mr0.write_bytes(0, &pattern).unwrap();

    qp1.post_recv(900, &imm_mr, 0..16, 0).unwrap();
    qp0.post_rdma_write_imm(901, &mr0, 0..size, mr1.rkey(), 0, 0xC0DE_1234)
        .unwrap();
    let send_wc = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!(send_wc.wr_id, 901);
    assert_eq!(send_wc.status, WcStatus::Success);
    assert_eq!(send_wc.opcode, WcOpcode::RdmaWrite);
    assert_eq!(send_wc.byte_len, size as u64);
    let recv_wc = cq1.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!(recv_wc.wr_id, 900);
    assert_eq!(recv_wc.status, WcStatus::Success);
    assert_eq!(recv_wc.opcode, WcOpcode::RecvRdmaWithImm);
    assert_eq!(recv_wc.tag_or_imm, 0xC0DE_1234);
    assert_eq!(recv_wc.byte_len, size as u64);
    // Only one local sender completion and one remote immediate were emitted.
    assert!(cq0.poll_one().unwrap().is_none());
    assert!(cq1.poll_one().unwrap().is_none());
    let mut got1 = vec![0u8; size];
    mr1.read_bytes(0, &mut got1).unwrap();
    assert_eq!(got1, pattern);

    let schedule = StripeSchedule::new(size, 2);
    assert_eq!(schedule.chunk_count(), 16);
    let links0 = ctx0.link_stats().unwrap();
    assert_eq!(links0.len(), 2);
    let mut payloads: Vec<u64> = links0.iter().map(|l| l.tx_payload_bytes).collect();
    payloads.sort_unstable();
    assert_eq!(
        payloads,
        vec![(size / 2) as u64, (size / 2) as u64],
        "expected balanced 8 x 64 KiB stripes per link"
    );
    let per_link_chunks = size / (2 * DUAL_STRIPE_CHUNK);
    assert_eq!(per_link_chunks, 8);

    stop0.store(true, Ordering::Release);
    stop1.store(true, Ordering::Release);
    t0.join().unwrap().unwrap();
    t1.join().unwrap().unwrap();
    let _ = std::fs::remove_dir_all(&tmp);
}
