use crate::THREE_NODE_CHAIN_CFG;
use crate::support::TestCluster;
use std::time::{Duration, Instant};
use usb4_rdma_core::{AccessFlags, Context, WcStatus};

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
