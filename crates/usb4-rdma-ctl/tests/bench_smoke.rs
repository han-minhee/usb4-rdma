//! Smoke test verifying `usb4-rdma-ctl bench` end-to-end against two emulated daemons + loopback TCP.

mod support;

use std::{
    fs,
    net::TcpListener,
    process::{Command, Stdio},
    time::Duration,
};
use support::{TWO_NODE_CFG, TestCluster};

#[test]
fn bench_client_server_smoke_emulated_and_tcp() {
    let cluster = TestCluster::spawn(TWO_NODE_CFG, &[0, 1]);
    let bench = env!("CARGO_BIN_EXE_usb4-rdma-ctl");
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let addr = format!("127.0.0.1:{port}");

    let mut srv = Command::new(bench)
        .args([
            "bench",
            "server",
            "--bind",
            &addr,
            "--rdma-socket",
            cluster.socket(1).to_str().unwrap(),
            "--mr-bytes",
            "4194304",
            "--once",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn bench server");

    std::thread::sleep(Duration::from_millis(200));

    let json_path = cluster.dir.join("out.json");
    let status = Command::new(bench)
        .args([
            "bench",
            "client",
            "--peer",
            &addr,
            "--rdma-socket",
            cluster.socket(0).to_str().unwrap(),
            "--suite",
            "all",
            "--only",
            "both",
            "--lat-sizes",
            "64,4096",
            "--bw-sizes",
            "65536",
            "--allreduce-elems",
            "4096",
            "--lat-iters",
            "8",
            "--warmup",
            "2",
            "--bw-total-bytes",
            "524288",
            "--mr-bytes",
            "4194304",
            "--json",
            json_path.to_str().unwrap(),
        ])
        .status()
        .expect("run bench client");

    let srv_status = srv.wait().unwrap();
    assert!(status.success(), "bench client failed");
    assert!(srv_status.success(), "bench server failed");
    let report: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&json_path).unwrap()).unwrap();
    assert_eq!(report["latency"].as_array().unwrap().len(), 8);
    assert_eq!(report["bandwidth"].as_array().unwrap().len(), 5);
    let duplex = report["bandwidth"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["op"] == "rdma_duplex")
        .unwrap();
    assert_eq!(duplex["total_bytes"], 1_048_576);
    assert_eq!(duplex["duplex_timing"], "transfer_completion");
    assert_eq!(duplex["rdma_tx_bytes_delta"], 524_288);
    assert_eq!(duplex["rdma_rx_bytes_delta"], 524_288);
    assert_eq!(report["allreduce"].as_array().unwrap().len(), 2);
}

#[test]
fn bench_extended_scenarios_smoke_emulated() {
    let cluster = TestCluster::spawn(TWO_NODE_CFG, &[0, 1]);
    let bench = env!("CARGO_BIN_EXE_usb4-rdma-ctl");
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    let addr = format!("127.0.0.1:{port}");

    let mut srv = Command::new(bench)
        .args([
            "bench",
            "server",
            "--bind",
            &addr,
            "--socket",
            cluster.socket(1).to_str().unwrap(),
            "--mr-bytes",
            "8388608",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn bench server");

    std::thread::sleep(Duration::from_millis(200));

    let run_suite = |name: &str, extra: &[&str]| -> serde_json::Value {
        let json_path = cluster.dir.join(format!("{name}.json"));
        let mut args = vec![
            "bench",
            "client",
            "--peer",
            &addr,
            "--socket",
            cluster.socket(0).to_str().unwrap(),
            "--only",
            "rdma",
            "--mr-bytes",
            "8388608",
            "--json",
            json_path.to_str().unwrap(),
        ];
        args.extend_from_slice(extra);
        let status = Command::new(bench)
            .args(&args)
            .status()
            .unwrap_or_else(|e| panic!("run {name}: {e}"));
        assert!(status.success(), "extended suite {name} failed");
        serde_json::from_str(&fs::read_to_string(&json_path).unwrap()).unwrap()
    };

    let bw_pipelined = run_suite(
        "bw-pipelined",
        &[
            "--suite",
            "bandwidth",
            "--bw-sizes",
            "65536",
            "--bw-total-bytes",
            "262144",
            "--inflight",
            "4",
        ],
    );
    let bw_rows = bw_pipelined["bandwidth"].as_array().unwrap();
    assert_eq!(bw_rows.len(), 3);
    assert!(bw_rows.iter().all(|row| row["inflight"] == 4));

    let send_bw = run_suite(
        "send-bw",
        &[
            "--suite",
            "send-bw",
            "--bw-sizes",
            "65536",
            "--bw-total-bytes",
            "262144",
            "--inflight",
            "4",
        ],
    );
    let send_rows = send_bw["bandwidth"].as_array().unwrap();
    assert_eq!(send_rows.len(), 1);
    assert_eq!(send_rows[0]["op"], "rdma_send_uni");
    assert_eq!(send_rows[0]["total_bytes"], 262_144);

    let mixed = run_suite(
        "mixed",
        &[
            "--suite",
            "mixed",
            "--mixed-bulk-size",
            "65536",
            "--mixed-lat-sizes",
            "64",
            "--lat-iters",
            "4",
            "--warmup",
            "1",
            "--inflight",
            "2",
        ],
    );
    let mixed_rows = mixed["mixed"].as_array().unwrap();
    assert_eq!(mixed_rows.len(), 1);
    assert!(mixed_rows[0]["bulk_iters"].as_u64().unwrap() >= 8);
    assert_eq!(mixed_rows[0]["lat_iters"], 4);

    let idle_wake = run_suite(
        "idle-wake",
        &[
            "--suite",
            "idle-wake",
            "--lat-sizes",
            "64",
            "--lat-iters",
            "3",
            "--warmup",
            "1",
            "--idle-ms",
            "5",
        ],
    );
    let wake_rows = idle_wake["idle_wake"].as_array().unwrap();
    assert_eq!(wake_rows.len(), 1);
    assert_eq!(wake_rows[0]["idle_ms"], 5);

    let verify = run_suite("verify", &["--suite", "verify"]);
    let verify_rows = verify["verify"].as_array().unwrap();
    assert!(verify_rows.len() >= 10);
    assert!(verify_rows.iter().all(|row| row["passed"] == true));
    assert!(
        verify_rows
            .iter()
            .any(|row| row["check"] == "send_recv_2097165")
    );
    assert!(
        verify_rows
            .iter()
            .any(|row| row["check"] == "write_read_unaligned")
    );
    assert!(
        verify_rows
            .iter()
            .any(|row| row["check"] == "write_imm_order")
    );

    let _ = srv.kill();
    let _ = srv.wait();
}

#[test]
fn client_rejects_invalid_sizes_before_connecting() {
    for (flag, value) in [
        ("--bw-sizes", "0"),
        ("--lat-sizes", ""),
        ("--lat-iters", "0"),
        ("--inflight", "0"),
        ("--inflight", "33"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_usb4-rdma-ctl"))
            .args(["bench", "client", "--peer", "127.0.0.1:1", flag, value])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("positive") || stderr.contains("inflight"));
    }
}
