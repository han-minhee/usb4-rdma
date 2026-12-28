//! Multiprocess end-to-end RDMA integration tests over emulated USB4 links.

mod support;

use std::{
    io::{Read, Write},
    time::{Duration, Instant},
};
use support::{TWO_NODE_CFG, TestCluster};
use usb4_rdma_core::{AccessFlags, ChecksumMode, Context, Error, WcOpcode, WcStatus};

#[test]
fn coordinated_bond_stop_keeps_the_second_peer_alive_until_released() {
    let cluster_toml = format!(
        "{TWO_NODE_CFG}\n{}",
        r#"
[[links]]
id = "l1"
a = 0
b = 1
endpoint_a = "e2"
endpoint_b = "e3"
controller_a = "c1"
controller_b = "c1"
speed_mbps = 40000
"#
    );
    let mut cluster = TestCluster::spawn_inner(&cluster_toml, &[0, 1], true);
    let config = usb4_rdma_core::config::Cluster::load(&cluster.dir.join("cluster.toml")).unwrap();
    let frame = |node: u32, verb: u8| {
        let mut bytes = [0; 52];
        bytes[0..4].copy_from_slice(b"U4S1");
        bytes[4] = verb;
        bytes[8..12].copy_from_slice(&node.to_le_bytes());
        bytes[12..20].copy_from_slice(&config.epoch.to_le_bytes());
        bytes[20..].copy_from_slice(&config.digest());
        bytes
    };
    for node in 0..2 {
        cluster.controls[node]
            .write_all(&frame(node as u32, 1))
            .unwrap();
        let pid = cluster.children[node].id();
        // SAFETY: the test owns the running child with this PID and has not reaped it.
        assert_eq!(unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) }, 0);
    }
    for (node, control) in cluster.controls.iter_mut().enumerate() {
        let mut ack = [0; 52];
        control.read_exact(&mut ack).unwrap();
        assert_eq!(ack, frame(node as u32, 2));
    }
    for node in 0..2 {
        cluster.controls[node]
            .write_all(&frame(node as u32, 3))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            if let Some(status) = cluster.children[node].try_wait().unwrap() {
                assert!(status.success(), "daemon {node} failed its controlled stop");
                break;
            }
            assert!(
                Instant::now() < deadline,
                "daemon {node} remained active after RELEASE"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!cluster.socket(node).exists());
        if node == 0 {
            assert!(cluster.children[1].try_wait().unwrap().is_none());
            assert!(cluster.socket(1).exists());
        }
    }
}

const THREE_NODE_CHAIN_CFG: &str = r#"
epoch = 202
queue_depth = 16
timeout_ms = 5000

[[nodes]]
id = 0
name = "node0"

[[nodes]]
id = 1
name = "node1"

[[nodes]]
id = 2
name = "node2"

[[links]]
id = "l01"
a = 0
b = 1
endpoint_a = "e0"
endpoint_b = "e1"
controller_a = "c0"
controller_b = "c0"
speed_mbps = 40000

[[links]]
id = "l12"
a = 1
b = 2
endpoint_a = "e2"
endpoint_b = "e3"
controller_a = "c1"
controller_b = "c0"
speed_mbps = 40000
"#;

#[test]
fn one_sided_rdma_write_read_and_write_with_imm() {
    let cluster = TestCluster::spawn(TWO_NODE_CFG, &[0, 1]);
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx1 = Context::open(cluster.socket(1)).unwrap();

    let attr0 = ctx0.query_device().unwrap();
    assert_eq!(attr0.node_id, 0);
    assert_eq!(attr0.max_eager_bytes, 32 * 1024);
    assert!(attr0.supports_one_sided_rdma);
    assert!(attr0.supports_dmabuf);
    assert!(!attr0.zero_copy_dma);

    let pd0 = ctx0.alloc_pd();
    let pd1 = ctx1.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq1 = ctx1.create_cq().unwrap();

    let listener1 = pd1.listen().unwrap();
    let handle1 = listener1.handle();

    let accept_thread = std::thread::spawn(move || {
        let qp1 = listener1
            .accept(&cq1, &cq1, Duration::from_secs(5))
            .unwrap();
        (qp1, cq1)
    });
    let qp0 = pd0.connect(&handle1, &cq0, &cq0).unwrap();
    let (qp1, cq1) = accept_thread.join().unwrap();

    let rw_all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;

    let size = 2 * 1024 * 1024 + 512 * 1024 + 137; // > 2.5 MiB (multi-window + unaligned tail)
    let mr0 = pd0.alloc_mr(size, rw_all).unwrap();
    let mr1 = pd1.alloc_mr(size, rw_all).unwrap();
    assert_ne!(mr1.rkey(), 0);

    let pattern: Vec<u8> = (0..size).map(|i| ((i * 31 + 17) & 0xFF) as u8).collect();
    mr0.write_bytes(0, &pattern).unwrap();

    // Node 1 never posts a receive or polls during the write.
    qp0.post_rdma_write(1001, &mr0, 0..size, mr1.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!(wc.wr_id, 1001);
    assert_eq!(wc.status, WcStatus::Success);
    assert_eq!(wc.opcode, WcOpcode::RdmaWrite);
    assert_eq!(wc.byte_len, size as u64);

    let mut verify = vec![0u8; size];
    mr1.read_bytes(0, &mut verify).unwrap();
    assert_eq!(verify, pattern);

    // A zero-byte write still delivers immediate data.
    let dummy_recv_mr = pd1.alloc_mr(64, rw_all).unwrap();
    qp1.post_recv(2001, &dummy_recv_mr, 0..64, 0).unwrap();
    qp0.post_rdma_write_imm(1002, &mr0, 0..0, mr1.rkey(), 16, 0xCAFE_BABE)
        .unwrap();
    let wc_recv = cq1.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc_recv.wr_id, 2001);
    assert_eq!(wc_recv.status, WcStatus::Success);
    assert_eq!(wc_recv.opcode, WcOpcode::RecvRdmaWithImm);
    assert!(wc_recv.has_imm);
    assert_eq!(wc_recv.tag_or_imm, 0xCAFE_BABE);
    assert_eq!(wc_recv.byte_len, 0);

    let wc_send = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc_send.wr_id, 1002);
    assert_eq!(wc_send.status, WcStatus::Success);
    assert_eq!(wc_send.opcode, WcOpcode::RdmaWrite);

    let mut read_back = vec![0u8; size];
    // SAFETY: `read_back` stays live and untouched until `rdma_read` completes and `borrowed` drops.
    let borrowed = unsafe {
        pd0.reg_mr_local(
            read_back.as_mut_ptr(),
            read_back.len(),
            AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE,
        )
        .unwrap()
    };
    qp0.post_rdma_read(1003, &borrowed, 0..size, mr1.rkey(), 0)
        .unwrap();
    let wc_read = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!(wc_read.wr_id, 1003);
    assert_eq!(wc_read.status, WcStatus::Success);
    assert_eq!(wc_read.opcode, WcOpcode::RdmaRead);
    assert_eq!(wc_read.byte_len, size as u64);
    assert_eq!(read_back, pattern);

    // Reuse the same QP in both directions.
    let msg0 = b"hello-from-node0-to-node1";
    let msg1 = b"hello-from-node1-to-node0";
    let mut buf0 = [0u8; 64];
    let mut buf1 = [0u8; 64];
    mr0.write_bytes(0, msg0).unwrap();
    mr1.write_bytes(0, msg1).unwrap();
    // SAFETY: stack arrays remain live until completions return and MRs drop.
    let r0 = unsafe {
        pd0.reg_mr_local(buf0.as_mut_ptr(), buf0.len(), AccessFlags::LOCAL_WRITE)
            .unwrap()
    };
    // SAFETY: stack arrays remain live until completions return and MRs drop.
    let r1 = unsafe {
        pd1.reg_mr_local(buf1.as_mut_ptr(), buf1.len(), AccessFlags::LOCAL_WRITE)
            .unwrap()
    };

    qp0.post_recv(3001, &r0, 0..64, 7).unwrap();
    qp1.post_recv(3002, &r1, 0..64, 9).unwrap();
    qp0.post_send(3003, &mr0, 0..msg0.len(), 9).unwrap();
    qp1.post_send(3004, &mr1, 0..msg1.len(), 7).unwrap();

    let mut done0 = 0;
    let mut done1 = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while done0 < 2 || done1 < 2 {
        assert!(Instant::now() < deadline, "full-duplex send/recv timed out");
        if let Some(w) = cq0.poll_one().unwrap() {
            assert_eq!(w.status, WcStatus::Success);
            done0 += 1;
        }
        if let Some(w) = cq1.poll_one().unwrap() {
            assert_eq!(w.status, WcStatus::Success);
            done1 += 1;
        }
        std::thread::sleep(Duration::from_micros(100));
    }
    assert_eq!(&buf0[..msg1.len()], msg1);
    assert_eq!(&buf1[..msg0.len()], msg0);
}

#[test]
fn access_control_bounds_and_deregistered_rkey_fail_closed() {
    let cluster = TestCluster::spawn(TWO_NODE_CFG, &[0, 1]);
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx1 = Context::open(cluster.socket(1)).unwrap();
    let pd0 = ctx0.alloc_pd();
    let pd1 = ctx1.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq1 = ctx1.create_cq().unwrap();

    let mut stack = [0u8; 64];
    // SAFETY: pointer valid during this call; rejected before retaining pointer.
    let err = unsafe {
        pd0.reg_mr_local(
            stack.as_mut_ptr(),
            stack.len(),
            AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE,
        )
    };
    assert!(matches!(err, Err(Error::UnsupportedAccess)));

    let listener1 = pd1.listen().unwrap();
    let handle1 = listener1.handle();
    let t = std::thread::spawn(move || {
        listener1
            .accept(&cq1, &cq1, Duration::from_secs(5))
            .unwrap()
    });
    let qp0 = pd0.connect(&handle1, &cq0, &cq0).unwrap();
    let _qp1 = t.join().unwrap();

    let src = pd0
        .alloc_mr(4096, AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE)
        .unwrap();
    let ro_mr = pd1
        .alloc_mr(4096, AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_READ)
        .unwrap();
    let ro_rkey = ro_mr.rkey();

    qp0.post_rdma_write(1, &src, 0..64, ro_rkey, 0).unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.wr_id, 1);
    assert_eq!(wc.status, WcStatus::RemoteAccessErr);

    qp0.post_rdma_read(2, &src, 0..64, ro_rkey, 4080).unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.wr_id, 2);
    assert_eq!(wc.status, WcStatus::RemoteAccessErr);

    // Reusing a key after deregistration must fail.
    ro_mr.write_bytes(0, b"readonly-ok").unwrap();
    qp0.post_rdma_read(3, &src, 0..11, ro_rkey, 0).unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.status, WcStatus::Success);
    let mut got = [0u8; 11];
    src.read_bytes(0, &mut got).unwrap();
    assert_eq!(&got, b"readonly-ok");

    drop(ro_mr); // deregisters rkey on daemon
    qp0.post_rdma_read(4, &src, 0..11, ro_rkey, 0).unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.wr_id, 4);
    assert_eq!(wc.status, WcStatus::RemoteAccessErr);
}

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
fn zero_config_two_node_emulated_rdma() {
    let cluster = TestCluster::spawn_zero_config();
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx1 = Context::open(cluster.socket(1)).unwrap();
    let pd0 = ctx0.alloc_pd();
    let pd1 = ctx1.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq1 = ctx1.create_cq().unwrap();

    let listener1 = pd1.listen().unwrap();
    let handle1 = listener1.handle();
    let t = std::thread::spawn(move || {
        listener1
            .accept(&cq1, &cq1, Duration::from_secs(5))
            .unwrap()
    });
    let qp0 = pd0.connect(&handle1, &cq0, &cq0).unwrap();
    let _qp1 = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let mr0 = pd0.alloc_mr(4096, all).unwrap();
    let mr1 = pd1.alloc_mr(4096, all).unwrap();
    let payload = b"zero-config usb4-rdma";
    mr0.write_bytes(0, payload).unwrap();
    qp0.post_rdma_write(1, &mr0, 0..payload.len(), mr1.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!(wc.status, WcStatus::Success);
    let mut got = vec![0u8; payload.len()];
    mr1.read_bytes(0, &mut got).unwrap();
    assert_eq!(&got, payload);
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
fn checksum_modes_fast_paths_and_dmabuf_registration() {
    for checksum_mode in ["header", "full"] {
        let cluster =
            TestCluster::spawn_with_extra(TWO_NODE_CFG, &[0, 1], &["--checksum", checksum_mode]);
        let ctx0 = Context::open(cluster.socket(0)).unwrap();
        let ctx1 = Context::open(cluster.socket(1)).unwrap();
        let pd0 = ctx0.alloc_pd();
        let pd1 = ctx1.alloc_pd();
        let cq0 = ctx0.create_cq().unwrap();
        let cq1 = ctx1.create_cq().unwrap();

        let listener1 = pd1.listen().unwrap();
        let handle1 = listener1.handle();
        let t = std::thread::spawn(move || {
            let qp = listener1
                .accept(&cq1, &cq1, Duration::from_secs(5))
                .unwrap();
            (qp, cq1)
        });
        let qp0 = pd0.connect(&handle1, &cq0, &cq0).unwrap();
        let (qp1, cq1) = t.join().unwrap();

        let all = AccessFlags::LOCAL_READ
            | AccessFlags::LOCAL_WRITE
            | AccessFlags::REMOTE_READ
            | AccessFlags::REMOTE_WRITE;

        // Register a shared-memory FD via reg_mr_dmabuf (exercises ENOTTY fallback cleanly in emulation).
        let len = 128 * 1024;
        let fd = usb4_stream_hal::os::create_shared_mem_fd(c"u4rd-dmabuf-it", len).unwrap();
        let dmabuf_mr1 = pd1.reg_mr_dmabuf(fd, len, all).unwrap();
        assert!(!dmabuf_mr1.is_dmabuf_synced());

        let mr0 = pd0.alloc_mr(len, all).unwrap();
        let data: Vec<u8> = (0..len).map(|i| ((i * 13) ^ 0x5A) as u8).collect();
        mr0.write_bytes(0, &data).unwrap();

        // Pre-post standing recv to hit direct ImmNotice fast path on RDMA_WRITE_WITH_IMM.
        qp1.post_recv(900, &dmabuf_mr1, 0..0, 0).unwrap();
        std::thread::sleep(Duration::from_millis(20));

        qp0.post_rdma_write_imm(10, &mr0, 0..len, dmabuf_mr1.rkey(), 0, 0xCAFE_1234)
            .unwrap();
        let wcs = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
        assert_eq!((wcs.wr_id, wcs.status), (10, WcStatus::Success));
        let wcr = cq1.poll_blocking(Duration::from_secs(5)).unwrap();
        assert_eq!(
            (wcr.wr_id, wcr.status, wcr.has_imm, wcr.tag_or_imm),
            (900, WcStatus::Success, true, 0xCAFE_1234)
        );

        let mut got = vec![0u8; len];
        dmabuf_mr1.read_bytes(0, &mut got).unwrap();
        assert_eq!(got, data);

        // Verify RDMA_READ back and two-sided SEND/RECV + RemoteAccessErr.
        mr0.write_bytes(0, &vec![0u8; len]).unwrap();
        qp0.post_rdma_read(11, &mr0, 0..len, dmabuf_mr1.rkey(), 0)
            .unwrap();
        let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
        assert_eq!((wc.wr_id, wc.status), (11, WcStatus::Success));
        mr0.read_bytes(0, &mut got).unwrap();
        assert_eq!(got, data);

        qp1.post_recv(20, &dmabuf_mr1, 0..1024, 55).unwrap();
        qp0.post_send(21, &mr0, 0..1024, 55).unwrap();
        let ws = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
        let wr = cq1.poll_blocking(Duration::from_secs(5)).unwrap();
        assert_eq!((ws.wr_id, ws.status), (21, WcStatus::Success));
        assert_eq!(
            (wr.wr_id, wr.status, wr.byte_len),
            (20, WcStatus::Success, 1024)
        );

        // Out-of-bounds remote write must still fail with RemoteAccessErr.
        qp0.post_rdma_write(22, &mr0, 0..64, dmabuf_mr1.rkey(), len as u64)
            .unwrap();
        let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
        assert_eq!((wc.wr_id, wc.status), (22, WcStatus::RemoteAccessErr));

        let stats0 = ctx0.stats().unwrap();
        let expected_mode = if checksum_mode == "full" {
            ChecksumMode::FullPayload
        } else {
            ChecksumMode::HeaderOnly
        };
        assert_eq!(stats0.checksum_mode, expected_mode);
        assert!(!stats0.oob_enabled);
        assert_eq!((stats0.oob_tx_packets, stats0.oob_rx_packets), (0, 0));
        assert_eq!(stats0.max_hops, 1);
        assert_eq!(stats0.link_count, 1);

        let monitor_out = std::process::Command::new(env!("CARGO_BIN_EXE_usb4-rdma-ctl"))
            .args([
                "--json",
                "monitor",
                "--socket",
                &cluster.socket(0).to_string_lossy(),
                "--links",
            ])
            .output()
            .unwrap();
        assert!(monitor_out.status.success());
        let monitor_json: serde_json::Value = serde_json::from_slice(&monitor_out.stdout).unwrap();
        assert_eq!(monitor_json["checksum_mode"], checksum_mode);
        assert_eq!(monitor_json["oob_enabled"], false);
        assert_eq!(monitor_json["oob_tx_packets"], 0);
        assert_eq!(monitor_json["oob_rx_packets"], 0);
        assert_eq!(monitor_json["max_hops"], 1);
        assert_eq!(monitor_json["link_count"], 1);
    }
}

#[test]
fn auto_network_cluster_falls_back_to_usb4_ip_and_runs_rdma() {
    use std::net::TcpListener;
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);

    let dir = std::env::temp_dir().join(format!(
        "u4rd-auto-net-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg_path = dir.join("cluster.toml");
    let cfg = format!(
        r#"
epoch = 777
queue_depth = 16
timeout_ms = 5000

[[nodes]]
id = 0
name = "node0"

[[nodes]]
id = 1
name = "node1"

[[links]]
id = "auto0"
a = 0
b = 1
endpoint_a = "auto://127.0.0.1:{port}"
endpoint_b = "auto://127.0.0.1:0"
controller_a = "net0"
controller_b = "net0"
speed_mbps = 40000
"#
    );
    std::fs::write(&cfg_path, cfg).unwrap();

    let sock0 = dir.join("node0.sock");
    let sock1 = dir.join("node1.sock");
    let daemon_bin = env!("CARGO_BIN_EXE_usb4-rdmad");
    let child0 = std::process::Command::new(daemon_bin)
        .args(["--config"])
        .arg(&cfg_path)
        .args(["--node", "0", "--socket"])
        .arg(&sock0)
        .args(["--backend", "auto"])
        .spawn()
        .unwrap();
    let child1 = std::process::Command::new(daemon_bin)
        .args(["--config"])
        .arg(&cfg_path)
        .args(["--node", "1", "--socket"])
        .arg(&sock1)
        .args(["--backend", "auto"])
        .spawn()
        .unwrap();

    struct Cleanup {
        dir: std::path::PathBuf,
        c0: std::process::Child,
        c1: std::process::Child,
    }
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = self.c0.kill();
            let _ = self.c1.kill();
            let _ = self.c0.wait();
            let _ = self.c1.wait();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
    let mut guard = Cleanup {
        dir: dir.clone(),
        c0: child0,
        c1: child1,
    };

    let deadline = Instant::now() + Duration::from_secs(10);
    let open_ready = |sock: &std::path::Path,
                      c0: &mut std::process::Child,
                      c1: &mut std::process::Child|
     -> Context {
        loop {
            if let Ok(ctx) = Context::open(sock)
                && let Ok(stats) = ctx.stats()
                && stats.ready
            {
                return ctx;
            }
            assert!(c0.try_wait().unwrap().is_none(), "node0 exited early");
            assert!(c1.try_wait().unwrap().is_none(), "node1 exited early");
            assert!(
                Instant::now() < deadline,
                "daemon at {} did not become ready",
                sock.display()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    let ctx0 = open_ready(&sock0, &mut guard.c0, &mut guard.c1);
    let ctx1 = open_ready(&sock1, &mut guard.c0, &mut guard.c1);
    assert!(ctx0.stats().unwrap().ready && ctx1.stats().unwrap().ready);

    let pd0 = ctx0.alloc_pd();
    let pd1 = ctx1.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq1 = ctx1.create_cq().unwrap();
    let listener1 = pd1.listen().unwrap();
    let handle1 = listener1.handle();
    let t = std::thread::spawn(move || {
        let qp = listener1
            .accept(&cq1, &cq1, Duration::from_secs(5))
            .unwrap();
        (qp, cq1)
    });
    let qp0 = pd0.connect(&handle1, &cq0, &cq0).unwrap();
    let (_qp1, _cq1) = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let mr0 = pd0.alloc_mr(4096, all).unwrap();
    let mr1 = pd1.alloc_mr(4096, all).unwrap();
    let payload = b"auto-usb4-ip-roundtrip";
    mr0.write_bytes(0, payload).unwrap();
    qp0.post_rdma_write(1, &mr0, 0..payload.len(), mr1.rkey(), 64)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(5)).unwrap();
    assert_eq!((wc.wr_id, wc.status), (1, WcStatus::Success));
    let mut got = [0u8; 22];
    mr1.read_bytes(64, &mut got).unwrap();
    assert_eq!(&got, payload);

    // Cleanly terminate via SIGTERM.
    // SAFETY: valid child PIDs owned by `guard`.
    unsafe {
        libc::kill(guard.c0.id() as libc::pid_t, libc::SIGTERM);
        libc::kill(guard.c1.id() as libc::pid_t, libc::SIGTERM);
    }
    let _ = guard.c0.wait();
    let _ = guard.c1.wait();
}

#[test]
fn pipelined_sends_preserve_fifo_and_write_before_send_order() {
    let cluster = TestCluster::spawn(TWO_NODE_CFG, &[0, 1]);
    let ctx0 = Context::open(cluster.socket(0)).unwrap();
    let ctx1 = Context::open(cluster.socket(1)).unwrap();
    let pd0 = ctx0.alloc_pd();
    let pd1 = ctx1.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq1 = ctx1.create_cq().unwrap();
    let listener1 = pd1.listen().unwrap();
    let handle1 = listener1.handle();
    let t = std::thread::spawn(move || {
        let qp1 = listener1
            .accept(&cq1, &cq1, Duration::from_secs(5))
            .unwrap();
        (qp1, cq1)
    });
    let qp0 = pd0.connect(&handle1, &cq0, &cq0).unwrap();
    let (qp1, cq1) = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let count = 8usize;
    let msg_len = 1024usize;
    let mr0 = pd0.alloc_mr(count * msg_len + 4096, all).unwrap();
    let mr1 = pd1.alloc_mr(count * msg_len + 4096, all).unwrap();
    let marker_off = count * msg_len;
    let marker = b"write-before-send-ok";
    mr0.write_bytes(marker_off, marker).unwrap();
    for i in 0..count {
        mr0.write_bytes(i * msg_len, &vec![(i + 1) as u8; msg_len])
            .unwrap();
        qp1.post_recv(200 + i as u64, &mr1, (i * msg_len)..((i + 1) * msg_len), 77)
            .unwrap();
    }
    qp0.post_rdma_write(
        10,
        &mr0,
        marker_off..(marker_off + marker.len()),
        mr1.rkey(),
        marker_off as u64,
    )
    .unwrap();
    for i in 0..count {
        qp0.post_send(100 + i as u64, &mr0, (i * msg_len)..((i + 1) * msg_len), 77)
            .unwrap();
    }
    let mut got_recvs = 0usize;
    let mut got_sends = 0usize;
    let mut got_write = false;
    let deadline = Instant::now() + Duration::from_secs(10);
    while got_recvs < count || got_sends < count || !got_write {
        assert!(Instant::now() < deadline, "pipelined send test timed out");
        if let Some(wc) = cq0.poll_one().unwrap() {
            assert_eq!(wc.status, WcStatus::Success);
            if wc.wr_id == 10 {
                got_write = true;
            } else {
                got_sends += 1;
            }
        }
        if let Some(wc) = cq1.poll_one().unwrap() {
            assert_eq!(wc.status, WcStatus::Success);
            let idx = (wc.wr_id - 200) as usize;
            // Upon receiving even the first send, the preceding RDMA_WRITE must already be visible.
            let mut got_marker = vec![0u8; marker.len()];
            mr1.read_bytes(marker_off, &mut got_marker).unwrap();
            assert_eq!(got_marker.as_slice(), marker);
            let mut got_msg = vec![0u8; msg_len];
            mr1.read_bytes(idx * msg_len, &mut got_msg).unwrap();
            assert!(got_msg.iter().all(|&b| b == (idx + 1) as u8));
            got_recvs += 1;
        }
    }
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

fn free_tcp_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct ChildSet {
    dir: std::path::PathBuf,
    children: Vec<std::process::Child>,
}

impl Drop for ChildSet {
    fn drop(&mut self) {
        for c in &mut self.children {
            let _ = c.kill();
            let _ = c.wait();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn wait_ready(socks: &[std::path::PathBuf]) {
    let deadline = Instant::now() + Duration::from_secs(15);
    for sock in socks {
        loop {
            if let Ok(ctx) = Context::open(sock)
                && let Ok(stats) = ctx.stats()
                && stats.ready
            {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "daemon at {} did not become ready",
                sock.display()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

#[test]
fn three_node_loopback_tcp_ring_with_streams_and_express() {
    use std::process::{Command, Stdio};
    let dir = std::env::temp_dir().join(format!("u4rd-tcp-ring-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let p01 = free_tcp_port();
    let p12 = free_tcp_port();
    let p20 = free_tcp_port();
    let toml = format!(
        r#"
epoch = 606
queue_depth = 16
timeout_ms = 8000
routing = "ecmp"

[[nodes]]
id = 0
name = "n0"
[[nodes]]
id = 1
name = "n1"
[[nodes]]
id = 2
name = "n2"

[[links]]
id = "l01"
a = 0
b = 1
endpoint_a = "usb4-ip://127.0.0.1:{p01}"
endpoint_b = "usb4-ip://127.0.0.1:{p01}"
controller_a = "c0"
controller_b = "c0"
speed_mbps = 40000
streams = 2
express = true

[[links]]
id = "l12"
a = 1
b = 2
endpoint_a = "usb4-ip://127.0.0.1:{p12}"
endpoint_b = "usb4-ip://127.0.0.1:{p12}"
controller_a = "c1"
controller_b = "c0"
speed_mbps = 40000
streams = 2
express = true

[[links]]
id = "l20"
a = 2
b = 0
endpoint_a = "usb4-ip://127.0.0.1:{p20}"
endpoint_b = "usb4-ip://127.0.0.1:{p20}"
controller_a = "c1"
controller_b = "c1"
speed_mbps = 40000
streams = 2
express = true
"#
    );
    let cfg_path = dir.join("cluster.toml");
    std::fs::write(&cfg_path, &toml).unwrap();
    let bin = env!("CARGO_BIN_EXE_usb4-rdmad");
    let mut set = ChildSet {
        dir: dir.clone(),
        children: Vec::new(),
    };
    let mut socks = Vec::new();
    for node in 0..3u32 {
        let sock = dir.join(format!("n{node}.sock"));
        let child = Command::new(bin)
            .args([
                "--config",
                cfg_path.to_str().unwrap(),
                "--node",
                &node.to_string(),
                "--socket",
                sock.to_str().unwrap(),
                "--backend",
                "usb4-ip",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        set.children.push(child);
        socks.push(sock);
    }
    wait_ready(&socks);

    let ctx0 = Context::open(&socks[0]).unwrap();
    let ctx2 = Context::open(&socks[2]).unwrap();
    let ls0 = ctx0.link_stats().unwrap();
    assert_eq!(ls0.len(), 4, "expected 2 peers x 2 expanded streams");
    assert!(ls0.iter().all(|l| l.ready));

    let pd0 = ctx0.alloc_pd();
    let pd2 = ctx2.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq2 = ctx2.create_cq().unwrap();
    let listener = pd2.listen().unwrap();
    let handle = listener.handle();
    let t =
        std::thread::spawn(move || listener.accept(&cq2, &cq2, Duration::from_secs(5)).unwrap());
    let qp0 = pd0.connect(&handle, &cq0, &cq0).unwrap();
    let _qp2 = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let mr0 = pd0.alloc_mr(16 * 1024, all).unwrap();
    let mr2 = pd2.alloc_mr(16 * 1024, all).unwrap();
    let payload = vec![0x5E; 16 * 1024];
    mr0.write_bytes(0, &payload).unwrap();
    qp0.post_rdma_write(1, &mr0, 0..payload.len(), mr2.rkey(), 0)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!((wc.wr_id, wc.status), (1, WcStatus::Success));
    let mut got = vec![0u8; payload.len()];
    mr2.read_bytes(0, &mut got).unwrap();
    assert_eq!(got, payload);
}

#[test]
fn three_node_multi_peer_zero_config_discovery() {
    use std::process::{Command, Stdio};
    let dir = std::env::temp_dir().join(format!("u4rd-u4ls-{}", std::process::id()));
    let emu_dir = dir.join("emu");
    std::fs::create_dir_all(&emu_dir).unwrap();
    let p01 = free_tcp_port();
    let bin = env!("CARGO_BIN_EXE_usb4-rdmad");
    let mut set = ChildSet {
        dir: dir.clone(),
        children: Vec::new(),
    };
    let socks: Vec<_> = (0..3).map(|i| dir.join(format!("n{i}.sock"))).collect();
    let specs: Vec<Vec<String>> = vec![
        vec![format!("1=usb4-ip://127.0.0.1:{p01}")],
        vec![
            format!("0=usb4-ip://127.0.0.1:{p01}"),
            "2=emu://hop12".to_string(),
        ],
        vec!["1=emu://hop12".to_string()],
    ];
    for (node, peer_args) in specs.into_iter().enumerate() {
        let mut cmd = Command::new(bin);
        cmd.args([
            "-n",
            &node.to_string(),
            "--socket",
            socks[node].to_str().unwrap(),
            "--emulated-dir",
            emu_dir.to_str().unwrap(),
            "--epoch",
            "707",
            "--expect-nodes",
            "3",
            "--routing",
            "wcmp",
        ]);
        for p in &peer_args {
            cmd.args(["--peer", p]);
        }
        set.children.push(
            cmd.stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
    }
    wait_ready(&socks);

    let ctx0 = Context::open(&socks[0]).unwrap();
    let ctx2 = Context::open(&socks[2]).unwrap();
    let pd0 = ctx0.alloc_pd();
    let pd2 = ctx2.alloc_pd();
    let cq0 = ctx0.create_cq().unwrap();
    let cq2 = ctx2.create_cq().unwrap();
    let listener = pd2.listen().unwrap();
    let handle = listener.handle();
    let t =
        std::thread::spawn(move || listener.accept(&cq2, &cq2, Duration::from_secs(5)).unwrap());
    let qp0 = pd0.connect(&handle, &cq0, &cq0).unwrap();
    let _qp2 = t.join().unwrap();

    let all = AccessFlags::LOCAL_READ
        | AccessFlags::LOCAL_WRITE
        | AccessFlags::REMOTE_READ
        | AccessFlags::REMOTE_WRITE;
    let mr0 = pd0.alloc_mr(4096, all).unwrap();
    let mr2 = pd2.alloc_mr(4096, all).unwrap();
    let payload = b"u4ls-mixed-transport-hop";
    mr0.write_bytes(0, payload).unwrap();
    qp0.post_rdma_write(1, &mr0, 0..payload.len(), mr2.rkey(), 128)
        .unwrap();
    let wc = cq0.poll_blocking(Duration::from_secs(10)).unwrap();
    assert_eq!((wc.wr_id, wc.status), (1, WcStatus::Success));
    let mut got = [0u8; 24];
    mr2.read_bytes(128, &mut got).unwrap();
    assert_eq!(&got, payload);
}

#[test]
fn context_link_stats_op_timeout_and_monitor_links_v2_json() {
    use std::process::Command;
    let cluster = TestCluster::spawn(THREE_NODE_CHAIN_CFG, &[0, 1, 2]);
    let ctx1 = Context::open(cluster.socket(1)).unwrap();
    ctx1.set_op_timeout(Duration::from_secs(3)).unwrap();
    let ls = ctx1.link_stats().unwrap();
    assert_eq!(ls.len(), 2);
    assert!(
        ls.iter()
            .all(|l| l.ready && l.tx_speed_mbps == 40_000 && l.rx_speed_mbps == 40_000)
    );
    assert_eq!(ls[0].peer, 0);
    assert_eq!(ls[1].peer, 2);

    let out = Command::new(env!("CARGO_BIN_EXE_usb4-rdma-ctl"))
        .args([
            "monitor",
            "--socket",
            cluster.socket(1).to_str().unwrap(),
            "--links",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "monitor failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let links = v["links"].as_array().unwrap();
    assert_eq!(links.len(), 2);
    assert_eq!(links[0]["peer"], 0);
    assert_eq!(links[0]["transport"], "emulated");
    assert_eq!(links[0]["tx_speed_mbps"], 40_000);
    assert_eq!(links[0]["rx_speed_mbps"], 40_000);
    assert_eq!(links[0]["ready"], true);
    assert_eq!(links[1]["peer"], 2);
}
