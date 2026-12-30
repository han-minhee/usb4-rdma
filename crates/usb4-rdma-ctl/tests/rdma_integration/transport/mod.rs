use crate::support::{TWO_NODE_CFG, TestCluster};
use std::time::{Duration, Instant};
use usb4_rdma_core::{AccessFlags, ChecksumMode, Context, WcStatus};

mod loopback;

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
