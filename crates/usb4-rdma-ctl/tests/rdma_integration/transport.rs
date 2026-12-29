use crate::THREE_NODE_CHAIN_CFG;
use crate::support::{TWO_NODE_CFG, TestCluster};
use std::time::{Duration, Instant};
use usb4_rdma_core::{AccessFlags, ChecksumMode, Context, WcStatus};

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
