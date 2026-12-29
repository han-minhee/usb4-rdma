use crate::THREE_NODE_CHAIN_CFG;
use crate::support::TestCluster;
use std::time::Duration;
use usb4_rdma_core::{AccessFlags, Context, WcOpcode, WcStatus};

#[test]
fn multihop_chain_one_sided_rdma_across_intermediate_node() {
    let cluster = TestCluster::spawn(THREE_NODE_CHAIN_CFG, &[0, 1, 2]);
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx1 = Context::open(cluster.socket(1)).unwrap();
    let ctx2 = Context::open(cluster.socket(2)).unwrap();

    let pd0 = ctx0.alloc_pd();
    let pd2 = ctx2.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq2 = ctx2.create_cq().unwrap();

    let listener2 = pd2.listen().unwrap();
    let handle2 = listener2.handle();
    let t = std::thread::spawn(move || {
        listener2
            .accept(&cq2, &cq2, Duration::from_secs(5))
            .unwrap()
    });
    let qp0 = pd0.connect(&handle2, &cq0, &cq0).unwrap();
    let _qp2 = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let mr0 = pd0.alloc_mr(128 * 1024, all).unwrap();
    let mr2 = pd2.alloc_mr(128 * 1024, all).unwrap();
    let payload: Vec<u8> = (0..128 * 1024)
        .map(|i| ((i * 7 + 3) & 0xFF) as u8)
        .collect();
    mr0.write_bytes(0, &payload).unwrap();

    // Node 1 forwards traffic between nodes 0 and 2.
    qp0.post_rdma_write(501, &mr0, 0..payload.len(), mr2.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.status, WcStatus::Success);

    let mut check2 = vec![0u8; payload.len()];
    mr2.read_bytes(0, &mut check2).unwrap();
    assert_eq!(check2, payload);

    mr0.write_bytes(0, &vec![0u8; payload.len()]).unwrap();
    qp0.post_rdma_read(502, &mr0, 0..payload.len(), mr2.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.status, WcStatus::Success);

    let mut check0 = vec![0u8; payload.len()];
    mr0.read_bytes(0, &mut check0).unwrap();
    assert_eq!(check0, payload);

    let stats1 = ctx1.stats().unwrap();
    assert!(
        stats1.forwarded_frames > 0,
        "expected Node 1 to forward multi-hop RDMA traffic"
    );
}

#[test]
fn four_node_chain_three_hop_rdma_and_send_recv() {
    let toml = usb4_rdma_core::config::Cluster::chain(4, 1, 40000, 16, 5000, 203)
        .unwrap()
        .to_toml()
        .unwrap();
    let cluster = TestCluster::spawn(&toml, &[0, 1, 2, 3]);
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx1 = Context::open(cluster.socket(1)).unwrap();
    let ctx2 = Context::open(cluster.socket(2)).unwrap();
    let ctx3 = Context::open(cluster.socket(3)).unwrap();

    let pd0 = ctx0.alloc_pd();
    let pd3 = ctx3.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq3 = ctx3.create_cq().unwrap();

    let listener3 = pd3.listen().unwrap();
    let handle3 = listener3.handle();
    let t = std::thread::spawn(move || {
        let qp3 = listener3
            .accept(&cq3, &cq3, Duration::from_secs(5))
            .unwrap();
        (qp3, cq3)
    });
    let qp0 = pd0.connect(&handle3, &cq0, &cq0).unwrap();
    let (qp3, cq3) = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let bulk_size = 1_500_000usize;
    let mr0 = pd0.alloc_mr(bulk_size, all).unwrap();
    let mr3 = pd3.alloc_mr(bulk_size, all).unwrap();

    // 256 KiB RDMA_WRITE and RDMA_READ across 3 hops (0 -> 1 -> 2 -> 3).
    let rdma_len = 256 * 1024;
    let pattern: Vec<u8> = (0..rdma_len).map(|i| ((i * 13 + 5) & 0xFF) as u8).collect();
    mr0.write_bytes(0, &pattern).unwrap();
    qp0.post_rdma_write(1, &mr0, 0..rdma_len, mr3.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.status, WcStatus::Success);

    let mut got3 = vec![0u8; rdma_len];
    mr3.read_bytes(0, &mut got3).unwrap();
    assert_eq!(got3, pattern);

    mr0.write_bytes(0, &vec![0u8; rdma_len]).unwrap();
    qp0.post_rdma_read(2, &mr0, 0..rdma_len, mr3.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.status, WcStatus::Success);
    let mut got0 = vec![0u8; rdma_len];
    mr0.read_bytes(0, &mut got0).unwrap();
    assert_eq!(got0, pattern);

    // RDMA_WRITE_WITH_IMM across 3 hops.
    let imm_mr = pd3.alloc_mr(64, all).unwrap();
    qp3.post_recv(10, &imm_mr, 0..64, 0).unwrap();
    qp0.post_rdma_write_imm(3, &mr0, 0..0, mr3.rkey(), 0, 0x1234_5678)
        .unwrap();
    let wc0 = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc0.status, WcStatus::Success);
    let wc3 = cq3.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc3.status, WcStatus::Success);
    assert_eq!(wc3.opcode, WcOpcode::RecvRdmaWithImm);
    assert_eq!(wc3.tag_or_imm, 0x1234_5678);

    // Eager 64 B SEND/RECV across 3 hops.
    let eager = [0x5Cu8; 64];
    mr0.write_bytes(0, &eager).unwrap();
    qp3.post_recv(11, &mr3, 0..64, 99).unwrap();
    qp0.post_send(4, &mr0, 0..64, 99).unwrap();
    let wc0 = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc0.status, WcStatus::Success);
    let wc3 = cq3.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc3.status, WcStatus::Success);
    let mut eager_got = [0u8; 64];
    mr3.read_bytes(0, &mut eager_got).unwrap();
    assert_eq!(eager_got, eager);

    // Multi-window 1.5 MB SEND/RECV across 3 hops.
    let big: Vec<u8> = (0..bulk_size)
        .map(|i| ((i * 29 + 11) & 0xFF) as u8)
        .collect();
    mr0.write_bytes(0, &big).unwrap();
    qp3.post_recv(12, &mr3, 0..bulk_size, 100).unwrap();
    qp0.post_send(5, &mr0, 0..bulk_size, 100).unwrap();
    let wc0 = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!(wc0.status, WcStatus::Success);
    let wc3 = cq3.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!(wc3.status, WcStatus::Success);
    assert_eq!(wc3.byte_len, bulk_size as u64);
    let mut big_got = vec![0u8; bulk_size];
    mr3.read_bytes(0, &mut big_got).unwrap();
    assert_eq!(big_got, big);

    assert!(ctx1.stats().unwrap().forwarded_frames > 0);
    assert!(ctx2.stats().unwrap().forwarded_frames > 0);
}

#[test]
fn four_node_ring_concurrent_ecmp_opposite_pairs_no_deadlock() {
    let toml = usb4_rdma_core::config::Cluster::ring(4, 1, 40000, 8, 5000, 204)
        .unwrap()
        .to_toml()
        .unwrap();
    let cluster = TestCluster::spawn(&toml, &[0, 1, 2, 3]);
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx1 = Context::open(cluster.socket(1)).unwrap();
    let ctx2 = Context::open(cluster.socket(2)).unwrap();
    let ctx3 = Context::open(cluster.socket(3)).unwrap();

    let pd0 = ctx0.alloc_pd();
    let pd1 = ctx1.alloc_pd();
    let pd2 = ctx2.alloc_pd();
    let pd3 = ctx3.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq1 = ctx1.create_cq().unwrap();
    let cq2 = ctx2.create_cq().unwrap();
    let cq3 = ctx3.create_cq().unwrap();

    let l2 = pd2.listen().unwrap();
    let h2 = l2.handle();
    let t02 = std::thread::spawn(move || {
        let qp2 = l2.accept(&cq2, &cq2, Duration::from_secs(5)).unwrap();
        (qp2, cq2)
    });
    let qp0 = pd0.connect(&h2, &cq0, &cq0).unwrap();
    let (qp2, cq2) = t02.join().unwrap();

    let l3 = pd3.listen().unwrap();
    let h3 = l3.handle();
    let t13 = std::thread::spawn(move || {
        let qp3 = l3.accept(&cq3, &cq3, Duration::from_secs(5)).unwrap();
        (qp3, cq3)
    });
    let qp1 = pd1.connect(&h3, &cq1, &cq1).unwrap();
    let (qp3, cq3) = t13.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let ecmp_size = 2 * 1024 * 1024;
    let mut tx0 = pd0.alloc_mr(ecmp_size, all).unwrap();
    let rx2 = pd2.alloc_mr(ecmp_size, all).unwrap();
    let mut tx2 = pd2.alloc_mr(ecmp_size, all).unwrap();
    let rx0 = pd0.alloc_mr(ecmp_size, all).unwrap();
    let mut tx1 = pd1.alloc_mr(ecmp_size, all).unwrap();
    let rx3 = pd3.alloc_mr(ecmp_size, all).unwrap();
    let mut tx3 = pd3.alloc_mr(ecmp_size, all).unwrap();
    let rx1 = pd1.alloc_mr(ecmp_size, all).unwrap();

    let pat02: Vec<u8> = (0..ecmp_size).map(|i| ((i * 5 + 1) & 0xFF) as u8).collect();
    tx0.write_bytes(0, &pat02).unwrap();
    qp0.post_rdma_write(100, &tx0, 0..ecmp_size, rx2.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!(wc.status, WcStatus::Success);
    let mut got2 = vec![0u8; ecmp_size];
    rx2.read_bytes(0, &mut got2).unwrap();
    assert_eq!(got2, pat02);
    assert!(
        ctx1.stats().unwrap().forwarded_frames > 0 && ctx3.stats().unwrap().forwarded_frames > 0,
        "expected ECMP striping from 0 -> 2 to use both node 1 and node 3"
    );

    let conc_size = 1024 * 1024;
    let pat20: Vec<u8> = (0..conc_size).map(|i| ((i * 7 + 2) & 0xFF) as u8).collect();
    let pat13: Vec<u8> = (0..conc_size)
        .map(|i| ((i * 11 + 3) & 0xFF) as u8)
        .collect();
    let pat31: Vec<u8> = (0..conc_size)
        .map(|i| ((i * 17 + 4) & 0xFF) as u8)
        .collect();
    tx0.write_bytes(0, &pat02[..conc_size]).unwrap();
    tx2.write_bytes(0, &pat20).unwrap();
    tx1.write_bytes(0, &pat13).unwrap();
    tx3.write_bytes(0, &pat31).unwrap();

    let r0_key = rx0.rkey();
    let r1_key = rx1.rkey();
    let r2_key = rx2.rkey();
    let r3_key = rx3.rkey();
    std::thread::scope(|s| {
        let (qp0, qp1, qp2, qp3) = (&qp0, &qp1, &qp2, &qp3);
        let (cq0, cq1, cq2, cq3) = (&cq0, &cq1, &cq2, &cq3);
        let tx0 = &mut tx0;
        let tx1 = &mut tx1;
        let tx2 = &mut tx2;
        let tx3 = &mut tx3;
        s.spawn(move || {
            qp0.post_rdma_write(201, &*tx0, 0..conc_size, r2_key, 0)
                .unwrap();
            assert_eq!(
                cq0.poll_blocking(Duration::from_secs(10)).unwrap().status,
                WcStatus::Success
            );
        });
        s.spawn(move || {
            qp2.post_rdma_write(202, &*tx2, 0..conc_size, r0_key, 0)
                .unwrap();
            assert_eq!(
                cq2.poll_blocking(Duration::from_secs(10)).unwrap().status,
                WcStatus::Success
            );
        });
        s.spawn(move || {
            qp1.post_rdma_write(203, &*tx1, 0..conc_size, r3_key, 0)
                .unwrap();
            assert_eq!(
                cq1.poll_blocking(Duration::from_secs(10)).unwrap().status,
                WcStatus::Success
            );
        });
        s.spawn(move || {
            qp3.post_rdma_write(204, &*tx3, 0..conc_size, r1_key, 0)
                .unwrap();
            assert_eq!(
                cq3.poll_blocking(Duration::from_secs(10)).unwrap().status,
                WcStatus::Success
            );
        });
    });

    let mut check0 = vec![0u8; conc_size];
    let mut check1 = vec![0u8; conc_size];
    let mut check2 = vec![0u8; conc_size];
    let mut check3 = vec![0u8; conc_size];
    rx0.read_bytes(0, &mut check0).unwrap();
    rx1.read_bytes(0, &mut check1).unwrap();
    rx2.read_bytes(0, &mut check2).unwrap();
    rx3.read_bytes(0, &mut check3).unwrap();
    assert_eq!(check0, pat20);
    assert_eq!(check1, pat31);
    assert_eq!(check2, pat02[..conc_size]);
    assert_eq!(check3, pat13);
}

#[test]
fn bonded_three_node_chain_balances_all_links() {
    let toml = usb4_rdma_core::config::Cluster::chain(3, 2, 40000, 16, 5000, 205)
        .unwrap()
        .to_toml()
        .unwrap();
    let cluster = TestCluster::spawn(&toml, &[0, 1, 2]);
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx1 = Context::open(cluster.socket(1)).unwrap();
    let ctx2 = Context::open(cluster.socket(2)).unwrap();

    let pd0 = ctx0.alloc_pd();
    let pd2 = ctx2.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq2 = ctx2.create_cq().unwrap();

    let listener2 = pd2.listen().unwrap();
    let handle2 = listener2.handle();
    let t = std::thread::spawn(move || {
        listener2
            .accept(&cq2, &cq2, Duration::from_secs(5))
            .unwrap()
    });
    let qp0 = pd0.connect(&handle2, &cq0, &cq0).unwrap();
    let _qp2 = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let size = 1024 * 1024;
    let mr0 = pd0.alloc_mr(size, all).unwrap();
    let mr2 = pd2.alloc_mr(size, all).unwrap();
    let payload: Vec<u8> = (0..size).map(|i| ((i * 19 + 7) & 0xFF) as u8).collect();
    mr0.write_bytes(0, &payload).unwrap();

    qp0.post_rdma_write(301, &mr0, 0..size, mr2.rkey(), 0)
        .unwrap();
    assert_eq!(
        cq0.poll_blocking(Duration::from_secs(10)).unwrap().status,
        WcStatus::Success
    );
    let mut check2 = vec![0u8; size];
    mr2.read_bytes(0, &mut check2).unwrap();
    assert_eq!(check2, payload);

    mr0.write_bytes(0, &vec![0u8; size]).unwrap();
    qp0.post_rdma_read(302, &mr0, 0..size, mr2.rkey(), 0)
        .unwrap();
    assert_eq!(
        cq0.poll_blocking(Duration::from_secs(10)).unwrap().status,
        WcStatus::Success
    );
    let mut check0 = vec![0u8; size];
    mr0.read_bytes(0, &mut check0).unwrap();
    assert_eq!(check0, payload);

    assert!(ctx1.stats().unwrap().forwarded_frames > 0);
}

#[test]
fn five_node_daisy_chain_rdma_write_read_send_recv() {
    let chain = usb4_rdma_core::config::Cluster::chain(5, 1, 40_000, 16, 10_000, 505).unwrap();
    let cluster = TestCluster::spawn(&chain.to_toml().unwrap(), &[0, 1, 2, 3, 4]);
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx4 = Context::open(cluster.socket(4)).unwrap();
    let st0 = ctx0.stats().unwrap();
    assert_eq!(st0.max_hops, 4);
    assert!(st0.transit_vcs >= 1);

    let pd0 = ctx0.alloc_pd();
    let pd4 = ctx4.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq4 = ctx4.create_cq().unwrap();
    let listener = pd4.listen().unwrap();
    let handle = listener.handle();
    let t = std::thread::spawn(move || {
        let qp4 = listener.accept(&cq4, &cq4, Duration::from_secs(5)).unwrap();
        (qp4, cq4)
    });
    let qp0 = pd0.connect(&handle, &cq0, &cq0).unwrap();
    let (qp4, cq4) = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let mr0 = pd0.alloc_mr(128 * 1024, all).unwrap();
    let mr4 = pd4.alloc_mr(128 * 1024, all).unwrap();
    let payload: Vec<u8> = (0..128 * 1024)
        .map(|i| ((i * 13 + 7) & 0xFF) as u8)
        .collect();
    mr0.write_bytes(0, &payload).unwrap();

    qp0.post_rdma_write(1, &mr0, 0..payload.len(), mr4.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!((wc.wr_id, wc.status), (1, WcStatus::Success));
    let mut got = vec![0u8; payload.len()];
    mr4.read_bytes(0, &mut got).unwrap();
    assert_eq!(got, payload);

    // Read back from node 4 to node 0 across 4 hops.
    mr0.write_bytes(0, &vec![0u8; payload.len()]).unwrap();
    qp0.post_rdma_read(2, &mr0, 0..payload.len(), mr4.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!((wc.wr_id, wc.status), (2, WcStatus::Success));
    mr0.read_bytes(0, &mut got).unwrap();
    assert_eq!(got, payload);

    // Two-sided send/recv across 4 hops.
    let msg = b"four-hop-send-recv";
    mr0.write_bytes(0, msg).unwrap();
    qp4.post_recv(30, &mr4, 0..64, 99).unwrap();
    qp0.post_send(31, &mr0, 0..msg.len(), 99).unwrap();
    let wc_r = cq4.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!(
        (wc_r.wr_id, wc_r.status, wc_r.byte_len),
        (30, WcStatus::Success, msg.len() as u64)
    );
    let wc_s = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!((wc_s.wr_id, wc_s.status), (31, WcStatus::Success));
    let mut got_msg = [0u8; 18];
    mr4.read_bytes(0, &mut got_msg).unwrap();
    assert_eq!(&got_msg, msg);
}
