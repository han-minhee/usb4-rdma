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

    let mut srv = Command::new(&bench)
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
    let status = Command::new(&bench)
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
fn client_rejects_invalid_sizes_before_connecting() {
    for (flag, value) in [
        ("--bw-sizes", "0"),
        ("--lat-sizes", ""),
        ("--lat-iters", "0"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_usb4-rdma-ctl"))
            .args(["bench", "client", "--peer", "127.0.0.1:1", flag, value])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("positive"));
    }
}
