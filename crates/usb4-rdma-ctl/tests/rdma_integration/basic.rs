use crate::support::{TWO_NODE_CFG, TestCluster};
use std::{
    io::{Read, Write},
    time::{Duration, Instant},
};
use usb4_rdma_core::{AccessFlags, Context, Error, WcOpcode, WcStatus};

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
