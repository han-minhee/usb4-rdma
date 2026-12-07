#!/usr/bin/env python3
"""Unified benchmark and verification matrix runner for usb4-rdma.

Supports both:
  1. Local software-emulated execution (`--emulated`) for CI/dev verification.
  2. Two-host physical USB4 execution (`--node0-ssh`, `--node1-ssh`, ...).
"""

from __future__ import annotations

import argparse
import json
import os
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
ALL_SCENARIOS = [
    "roofline",
    "host-rdma",
    "send-bw",
    "mixed",
    "idle-wake",
    "verify",
    "rpc-stream",
    "net-v12",
]


def free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def parse_scenarios(raw: str | None, emulated: bool) -> list[str]:
    if not raw:
        return [s for s in ALL_SCENARIOS if not (emulated and s == "roofline")]
    selected = [part.strip() for part in raw.split(",") if part.strip()]
    unknown = [s for s in selected if s not in ALL_SCENARIOS]
    if unknown:
        raise ValueError(f"unknown scenario(s): {', '.join(unknown)}")
    return selected


def run_cmd(cmd: list[str], env: dict[str, str] | None = None, check: bool = True) -> subprocess.CompletedProcess:
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    return subprocess.run(cmd, env=merged_env, text=True, capture_output=True, check=check)


def ssh_cmd(target: str, remote_cmd: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", target, remote_cmd],
        text=True,
        capture_output=True,
        check=check,
    )


def monitor_snapshot(
    ctl: Path,
    sock: str,
    ssh_target: str | None = None,
) -> dict:
    if ssh_target:
        cp = ssh_cmd(ssh_target, f"{shlex.quote(str(ctl))} monitor --socket {shlex.quote(sock)} --links")
        return json.loads(cp.stdout)
    cp = run_cmd([str(ctl), "monitor", "--socket", sock, "--links"])
    return json.loads(cp.stdout)


def monitor_delta(before: dict, after: dict) -> dict:
    sub_delta = int(after["submitted_payload_bytes"]) - int(before["submitted_payload_bytes"])
    rx_delta = int(after["received_payload_bytes"]) - int(before["received_payload_bytes"])
    links_before = before.get("links", [])
    links_after = after.get("links", [])
    link_deltas = []
    for lb, la in zip(links_before, links_after):
        link_deltas.append(
            {
                "tx_delta": int(la["submitted_payload_bytes"]) - int(lb["submitted_payload_bytes"]),
                "rx_delta": int(la["received_payload_bytes"]) - int(lb["received_payload_bytes"]),
            }
        )
    max_skew_ratio = None
    if len(link_deltas) >= 2:
        totals = [d["tx_delta"] + d["rx_delta"] for d in link_deltas if d["tx_delta"] + d["rx_delta"] > 0]
        if len(totals) >= 2:
            max_skew_ratio = max(totals) / min(totals)
    return {
        "tx_delta_bytes": sub_delta,
        "rx_delta_bytes": rx_delta,
        "link_deltas": link_deltas,
        "max_rail_skew_ratio": max_skew_ratio,
    }


def write_emulated_cluster(cfg_path: Path, links: int) -> None:
    lines = [
        "epoch = 505",
        "queue_depth = 32",
        "timeout_ms = 5000",
        "[[nodes]]",
        "id = 0",
        'name = "node0"',
        "[[nodes]]",
        "id = 1",
        'name = "node1"',
    ]
    for i in range(links):
        lines.extend(
            [
                "[[links]]",
                f'id = "l{i}"',
                "a = 0",
                "b = 1",
                f'endpoint_a = "e{i}a"',
                f'endpoint_b = "e{i}b"',
                "controller_a = \"c0\"",
                "controller_b = \"c0\"",
                "speed_mbps = 40000",
            ]
        )
    cfg_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def wait_emulated_ready(ctl: Path, sock: Path, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if sock.exists():
            cp = run_cmd([str(ctl), "monitor", "--socket", str(sock), "--links"], check=False)
            if cp.returncode == 0:
                data = json.loads(cp.stdout)
                if data.get("fabric_ready"):
                    return
        time.sleep(0.05)
    raise TimeoutError(f"daemon {sock} did not reach fabric_ready within {timeout_s}s")


def maybe_start_perf(profile: str, pid: int, out_file: Path) -> subprocess.Popen | None:
    if profile == "none" or shutil.which("perf") is None:
        return None
    if profile == "stat":
        return subprocess.Popen(
            ["perf", "stat", "-p", str(pid), "-o", str(out_file)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    return subprocess.Popen(
        ["perf", "record", "-F", "999", "-g", "-p", str(pid), "-o", str(out_file)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def stop_perf(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    proc.send_signal(signal.SIGINT)
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.terminate()
        proc.wait(timeout=3)


def run_emulated_matrix(args, scenarios: list[str]) -> dict:
    artifacts_dir = Path(args.artifacts_dir).resolve()
    daemon = artifacts_dir / "usb4-rdmad"
    ctl = artifacts_dir / "usb4-rdma-ctl"
    rpc_lib = artifacts_dir / "libusb4_rpc.so"
    net_lib = artifacts_dir / "libusb4_net.so"
    if not daemon.exists():
        raise FileNotFoundError(f"missing {daemon}; build `usb4-rdma-ctl` first")
    if not ctl.exists():
        raise FileNotFoundError(f"missing {ctl}; build `usb4-rdma-ctl` first")

    work = Path(tempfile.mkdtemp(prefix="u4rd-matrix-"))
    daemons: list[subprocess.Popen] = []
    bench_srv: subprocess.Popen | None = None
    results: dict[str, dict] = {}
    try:
        emu_dir = work / "emu"
        emu_dir.mkdir()
        cfg = work / "cluster.toml"
        write_emulated_cluster(cfg, args.emulated_links)

        socks: list[Path] = []
        for node in (0, 1):
            sock = work / f"n{node}.sock"
            proc = subprocess.Popen(
                [
                    str(daemon),
                    "--config",
                    str(cfg),
                    "--node",
                    str(node),
                    "--socket",
                    str(sock),
                    "--backend",
                    args.emulated_backend,
                    "--emulated-dir",
                    str(emu_dir),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            daemons.append(proc)
            socks.append(sock)

        for sock in socks:
            wait_emulated_ready(ctl, sock)

        port = free_tcp_port()
        peer = f"127.0.0.1:{port}"
        bench_srv = subprocess.Popen(
            [
                str(ctl),
                "bench",
                "server",
                "--bind",
                peer,
                "--rdma-socket",
                str(socks[1]),
                "--mr-bytes",
                str(args.mr_bytes),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(0.25)

        def run_ctl_suite(name: str, extra_args: list[str]) -> dict:
            out_json = work / f"{name}.json"
            before = monitor_snapshot(ctl, str(socks[0]))
            perf_proc = maybe_start_perf(args.profile, daemons[0].pid, work / f"{name}.perf")
            try:
                cmd = [
                    str(ctl),
                    "bench",
                    "client",
                    "--peer",
                    peer,
                    "--rdma-socket",
                    str(socks[0]),
                    "--mr-bytes",
                    str(args.mr_bytes),
                    "--json",
                    str(out_json),
                    *extra_args,
                ]
                run_cmd(cmd)
            finally:
                stop_perf(perf_proc)
            after = monitor_snapshot(ctl, str(socks[0]))
            delta = monitor_delta(before, after)
            payload = json.loads(out_json.read_text(encoding="utf-8"))
            if delta["tx_delta_bytes"] + delta["rx_delta_bytes"] <= 0:
                raise RuntimeError(f"scenario {name} recorded zero RDMA link byte deltas: {delta}")
            if args.max_rail_skew and delta["max_rail_skew_ratio"] is not None:
                if delta["max_rail_skew_ratio"] > args.max_rail_skew:
                    raise RuntimeError(
                        f"scenario {name} rail skew {delta['max_rail_skew_ratio']:.2f} > {args.max_rail_skew}"
                    )
            return {"report": payload, "link_delta": delta, "status": "pass"}

        for sc in scenarios:
            if sc == "roofline":
                results[sc] = {"status": "skipped", "reason": "roofline requires physical /dev/tbstream*"}
            elif sc == "host-rdma":
                base = run_ctl_suite(
                    "host-rdma-baseline",
                    [
                        "--suite",
                        "all",
                        "--only",
                        "both",
                        "--lat-sizes",
                        args.lat_sizes,
                        "--bw-sizes",
                        args.bw_sizes,
                        "--allreduce-elems",
                        args.allreduce_elems,
                        "--lat-iters",
                        str(args.lat_iters),
                        "--warmup",
                        str(args.warmup),
                        "--bw-total-bytes",
                        str(args.bw_total_bytes),
                        "--inflight",
                        "1",
                    ],
                )
                pipe = run_ctl_suite(
                    "host-rdma-pipelined",
                    [
                        "--suite",
                        "bandwidth",
                        "--only",
                        "rdma",
                        "--bw-sizes",
                        args.bw_sizes,
                        "--bw-total-bytes",
                        str(args.bw_total_bytes),
                        "--inflight",
                        str(args.inflight),
                    ],
                )
                results[sc] = {"baseline": base, "pipelined": pipe, "status": "pass"}
            elif sc == "send-bw":
                results[sc] = run_ctl_suite(
                    "send-bw",
                    [
                        "--suite",
                        "send-bw",
                        "--only",
                        "rdma",
                        "--bw-sizes",
                        args.bw_sizes,
                        "--bw-total-bytes",
                        str(args.bw_total_bytes),
                        "--inflight",
                        str(args.inflight),
                    ],
                )
            elif sc == "mixed":
                results[sc] = run_ctl_suite(
                    "mixed",
                    [
                        "--suite",
                        "mixed",
                        "--only",
                        "rdma",
                        "--mixed-bulk-size",
                        str(args.mixed_bulk_size),
                        "--mixed-lat-sizes",
                        args.mixed_lat_sizes,
                        "--lat-iters",
                        str(args.lat_iters),
                        "--warmup",
                        str(args.warmup),
                        "--inflight",
                        str(args.inflight),
                    ],
                )
            elif sc == "idle-wake":
                results[sc] = run_ctl_suite(
                    "idle-wake",
                    [
                        "--suite",
                        "idle-wake",
                        "--only",
                        "rdma",
                        "--lat-sizes",
                        args.lat_sizes,
                        "--lat-iters",
                        str(min(args.lat_iters, 20)),
                        "--warmup",
                        str(args.warmup),
                        "--idle-ms",
                        str(args.idle_ms),
                    ],
                )
            elif sc == "verify":
                out = run_ctl_suite("verify", ["--suite", "verify", "--only", "rdma"])
                if not all(row["passed"] for row in out["report"]["verify"]):
                    raise RuntimeError(f"verify check failed: {out['report']['verify']}")
                results[sc] = out
            elif sc == "rpc-stream":
                if not rpc_lib.exists():
                    raise FileNotFoundError(f"missing {rpc_lib}; build `usb4-llama-rpc` first")
                handle = work / "rpc.handle"
                before = monitor_snapshot(ctl, str(socks[0]))
                rpc_srv = subprocess.Popen(
                    [
                        sys.executable,
                        str(REPO_ROOT / "benchmarks" / "rpc-stream.py"),
                        "--library",
                        str(rpc_lib),
                        "--socket",
                        str(socks[1]),
                        "--handle",
                        str(handle),
                        "--rounds",
                        str(args.rpc_rounds),
                        "--cell",
                        args.rpc_cell,
                        "server",
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    deadline = time.monotonic() + 10.0
                    while not (handle.exists() and handle.stat().st_size == 20):
                        if rpc_srv.poll() is not None:
                            raise RuntimeError(f"rpc-stream server exited early: {rpc_srv.stderr.read()}")
                        if time.monotonic() > deadline:
                            raise TimeoutError(f"timed out waiting for {handle}")
                        time.sleep(0.01)
                    cp = run_cmd(
                        [
                            sys.executable,
                            str(REPO_ROOT / "benchmarks" / "rpc-stream.py"),
                            "--library",
                            str(rpc_lib),
                            "--socket",
                            str(socks[0]),
                            "--handle",
                            str(handle),
                            "--rounds",
                            str(args.rpc_rounds),
                            "--cell",
                            args.rpc_cell,
                            "client",
                        ]
                    )
                    rpc_srv.wait(timeout=15)
                    if rpc_srv.returncode != 0:
                        raise RuntimeError(f"rpc-stream server failed: {rpc_srv.stderr.read()}")
                finally:
                    if rpc_srv.poll() is None:
                        rpc_srv.terminate()
                        rpc_srv.wait(timeout=5)
                after = monitor_snapshot(ctl, str(socks[0]))
                results[sc] = {
                    "report": json.loads(cp.stdout),
                    "link_delta": monitor_delta(before, after),
                    "status": "pass",
                }
            elif sc == "net-v12":
                if not net_lib.exists():
                    raise FileNotFoundError(f"missing {net_lib}; build `usb4-nccl-net` first")
                handle = work / "net-v12.handle"
                net_json = work / "net-v12.json"
                before = monitor_snapshot(ctl, str(socks[0]))
                net_srv = subprocess.Popen(
                    [
                        sys.executable,
                        str(REPO_ROOT / "benchmarks" / "net-v12.py"),
                        "--library",
                        str(net_lib),
                        "--socket",
                        str(socks[1]),
                        "--handle",
                        str(handle),
                        "server",
                    ],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                try:
                    cp = run_cmd(
                        [
                            sys.executable,
                            str(REPO_ROOT / "benchmarks" / "net-v12.py"),
                            "--library",
                            str(net_lib),
                            "--socket",
                            str(socks[0]),
                            "--handle",
                            str(handle),
                            "--lat-sizes",
                            args.lat_sizes,
                            "--bw-sizes",
                            args.bw_sizes,
                            "--lat-iters",
                            str(args.lat_iters),
                            "--warmup",
                            str(args.warmup),
                            "--total-bytes",
                            str(args.bw_total_bytes),
                            "--json",
                            str(net_json),
                            "client",
                        ]
                    )
                    net_srv.wait(timeout=15)
                    if net_srv.returncode != 0:
                        raise RuntimeError(f"net-v12 server failed: {net_srv.stderr.read()}")
                finally:
                    if net_srv.poll() is None:
                        net_srv.terminate()
                        net_srv.wait(timeout=5)
                after = monitor_snapshot(ctl, str(socks[0]))
                results[sc] = {
                    "report": json.loads(net_json.read_text(encoding="utf-8")),
                    "link_delta": monitor_delta(before, after),
                    "status": "pass",
                }

        return {
            "environment": "emulated-software-only",
            "hardware_acceptance": False,
            "backend": args.emulated_backend,
            "emulated_links": args.emulated_links,
            "inflight": args.inflight,
            "scenarios": results,
        }
    finally:
        if bench_srv is not None and bench_srv.poll() is None:
            bench_srv.terminate()
            bench_srv.wait(timeout=5)
        for p in daemons:
            if p.poll() is None:
                p.terminate()
                p.wait(timeout=5)
        shutil.rmtree(work, ignore_errors=True)


def run_physical_matrix(args, scenarios: list[str]) -> dict:
    for req_arg in ("node0_ssh", "node1_ssh", "node1_data_ip"):
        if not getattr(args, req_arg):
            raise ValueError(f"--{req_arg.replace('_', '-')} is required outside --emulated")

    ctl0 = Path(args.node0_ctl)
    ctl1 = Path(args.node1_ctl)
    sock0 = args.node0_socket
    sock1 = args.node1_socket
    peer = f"{args.node1_data_ip}:{args.ctrl_port}"
    results: dict[str, dict] = {}

    if "roofline" in scenarios:
        if not args.node0_tbstream or not args.node1_tbstream:
            raise ValueError("--node0-tbstream and --node1-tbstream are required for `roofline`")
        roof = {}
        repo0 = args.node0_repo
        repo1 = args.node1_repo
        ssh_cmd(
            args.node0_ssh,
            f"cc -O3 -std=c11 -pthread -Wall -Wextra -Werror {shlex.quote(repo0)}/benchmarks/stream-roofline.c -o /tmp/u4rd-stream-roofline",
        )
        ssh_cmd(
            args.node1_ssh,
            f"cc -O3 -std=c11 -pthread -Wall -Wextra -Werror {shlex.quote(repo1)}/benchmarks/stream-roofline.c -o /tmp/u4rd-stream-roofline",
        )
        bp_flag = " --busy-poll" if args.roofline_busy_poll else ""
        for mode, a5, a6, pmode in [
            ("send", str(args.roofline_mib), str(args.roofline_block), "recv"),
            ("ping", "200", "64", "pong"),
            ("duplex", str(args.roofline_mib), str(args.roofline_block), "duplex"),
        ]:
            p0 = subprocess.Popen(
                [
                    "ssh",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "StrictHostKeyChecking=yes",
                    args.node0_ssh,
                    f"rm -f /tmp/u4r.{mode}.ready /tmp/u4r.{mode}.go && /tmp/u4rd-stream-roofline {shlex.quote(args.node0_tbstream)} {mode} /tmp/u4r.{mode}.ready /tmp/u4r.{mode}.go {a5} {a6}{bp_flag}",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            p1 = subprocess.Popen(
                [
                    "ssh",
                    "-o",
                    "BatchMode=yes",
                    "-o",
                    "StrictHostKeyChecking=yes",
                    args.node1_ssh,
                    f"rm -f /tmp/u4r.{mode}.ready /tmp/u4r.{mode}.go && /tmp/u4rd-stream-roofline {shlex.quote(args.node1_tbstream)} {pmode} /tmp/u4r.{mode}.ready /tmp/u4r.{mode}.go {a5} {a6}{bp_flag}",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                r0 = ssh_cmd(args.node0_ssh, f"test -f /tmp/u4r.{mode}.ready", check=False).returncode == 0
                r1 = ssh_cmd(args.node1_ssh, f"test -f /tmp/u4r.{mode}.ready", check=False).returncode == 0
                if r0 and r1:
                    break
                time.sleep(0.02)
            ssh_cmd(args.node0_ssh, f"touch /tmp/u4r.{mode}.go")
            ssh_cmd(args.node1_ssh, f"touch /tmp/u4r.{mode}.go")
            out0, err0 = p0.communicate(timeout=30)
            out1, err1 = p1.communicate(timeout=30)
            if p0.returncode != 0 or p1.returncode != 0:
                raise RuntimeError(f"roofline {mode} failed: {err0} / {err1}")
            roof[mode] = {"node0": json.loads(out0), "node1": json.loads(out1)}
        results["roofline"] = {"report": roof, "status": "pass"}

    srv = subprocess.Popen(
        [
            "ssh",
            "-o",
            "BatchMode=yes",
            "-o",
            "StrictHostKeyChecking=yes",
            args.node1_ssh,
            f"{shlex.quote(str(ctl1))} bench server --bind {shlex.quote(peer)} --rdma-socket {shlex.quote(sock1)} --mr-bytes {args.mr_bytes}",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    time.sleep(0.5)
    try:
        def run_remote_ctl(name: str, extra: list[str]) -> dict:
            before = monitor_snapshot(ctl0, sock0, args.node0_ssh)
            remote_json = f"/tmp/u4rd-matrix-{name}.json"
            cmd = (
                f"{shlex.quote(str(ctl0))} bench client --peer {shlex.quote(peer)} "
                f"--rdma-socket {shlex.quote(sock0)} --mr-bytes {args.mr_bytes} "
                f"--json {shlex.quote(remote_json)} {' '.join(shlex.quote(x) for x in extra)}"
            )
            ssh_cmd(args.node0_ssh, cmd)
            payload = json.loads(ssh_cmd(args.node0_ssh, f"cat {shlex.quote(remote_json)}").stdout)
            ssh_cmd(args.node0_ssh, f"rm -f {shlex.quote(remote_json)}", check=False)
            after = monitor_snapshot(ctl0, sock0, args.node0_ssh)
            delta = monitor_delta(before, after)
            return {"report": payload, "link_delta": delta, "status": "pass"}

        for sc in scenarios:
            if sc == "roofline":
                continue
            elif sc == "host-rdma":
                results[sc] = {
                    "baseline": run_remote_ctl(
                        "host-rdma-baseline",
                        [
                            "--suite", "all", "--only", "both",
                            "--lat-sizes", args.lat_sizes,
                            "--bw-sizes", args.bw_sizes,
                            "--allreduce-elems", args.allreduce_elems,
                            "--lat-iters", str(args.lat_iters),
                            "--warmup", str(args.warmup),
                            "--bw-total-bytes", str(args.bw_total_bytes),
                            "--inflight", "1",
                        ],
                    ),
                    "pipelined": run_remote_ctl(
                        "host-rdma-pipelined",
                        [
                            "--suite", "bandwidth", "--only", "rdma",
                            "--bw-sizes", args.bw_sizes,
                            "--bw-total-bytes", str(args.bw_total_bytes),
                            "--inflight", str(args.inflight),
                        ],
                    ),
                    "status": "pass",
                }
            elif sc == "send-bw":
                results[sc] = run_remote_ctl(
                    "send-bw",
                    [
                        "--suite", "send-bw", "--only", "rdma",
                        "--bw-sizes", args.bw_sizes,
                        "--bw-total-bytes", str(args.bw_total_bytes),
                        "--inflight", str(args.inflight),
                    ],
                )
            elif sc == "mixed":
                results[sc] = run_remote_ctl(
                    "mixed",
                    [
                        "--suite", "mixed", "--only", "rdma",
                        "--mixed-bulk-size", str(args.mixed_bulk_size),
                        "--mixed-lat-sizes", args.mixed_lat_sizes,
                        "--lat-iters", str(args.lat_iters),
                        "--warmup", str(args.warmup),
                        "--inflight", str(args.inflight),
                    ],
                )
            elif sc == "idle-wake":
                results[sc] = run_remote_ctl(
                    "idle-wake",
                    [
                        "--suite", "idle-wake", "--only", "rdma",
                        "--lat-sizes", args.lat_sizes,
                        "--lat-iters", str(min(args.lat_iters, 20)),
                        "--warmup", str(args.warmup),
                        "--idle-ms", str(args.idle_ms),
                    ],
                )
            elif sc == "verify":
                out = run_remote_ctl("verify", ["--suite", "verify", "--only", "rdma"])
                if not all(row["passed"] for row in out["report"]["verify"]):
                    raise RuntimeError(f"remote verify check failed: {out['report']['verify']}")
                results[sc] = out
            elif sc in ("rpc-stream", "net-v12"):
                results[sc] = {
                    "status": "skipped",
                    "reason": f"run benchmarks/{sc}.py with shared handle between hosts",
                }
    finally:
        if srv.poll() is None:
            srv.terminate()
            srv.wait(timeout=5)
        ssh_cmd(args.node1_ssh, "pkill -f 'usb4-rdma-ctl bench server' || true", check=False)

    return {
        "environment": "physical-usb4",
        "hardware_acceptance": True,
        "inflight": args.inflight,
        "scenarios": results,
    }


def print_summary(summary: dict) -> None:
    print(f"\n=== usb4-rdma Matrix ({summary['environment']}) ===")
    for name, entry in summary["scenarios"].items():
        status = entry.get("status", "unknown")
        if name == "host-rdma" and "pipelined" in entry:
            pipe_bw = entry["pipelined"]["report"]["bandwidth"]
            peak = max((row["gbytes_per_sec"] for row in pipe_bw), default=0.0)
            delta = entry["pipelined"]["link_delta"]
            print(
                f"  {name:<12} {status:<8} peak_pipelined={peak:.3f} GB/s "
                f"(tx={delta['tx_delta_bytes']}, rx={delta['rx_delta_bytes']})"
            )
        elif "link_delta" in entry:
            delta = entry["link_delta"]
            print(
                f"  {name:<12} {status:<8} "
                f"tx={delta['tx_delta_bytes']} rx={delta['rx_delta_bytes']} "
                f"skew={delta.get('max_rail_skew_ratio')}"
            )
        else:
            print(f"  {name:<12} {status:<8} {entry.get('reason', '')}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--emulated", action="store_true", help="Run local emulated two-daemon matrix")
    parser.add_argument("--artifacts-dir", default=str(REPO_ROOT / "target" / "debug"))
    parser.add_argument("--emulated-backend", default="emulated", choices=("emulated", "emulated-uring"))
    parser.add_argument("--emulated-links", type=int, default=1)
    parser.add_argument("--max-rail-skew", type=float, default=0.0, help="Optional max rail byte skew ratio when >=2 links")
    parser.add_argument("--scenarios", help=f"Comma-separated subset of: {','.join(ALL_SCENARIOS)}")
    parser.add_argument("--lat-sizes", default="64,4096")
    parser.add_argument("--bw-sizes", default="65536,1048576,4194304")
    parser.add_argument("--allreduce-elems", default="16384,262144")
    parser.add_argument("--lat-iters", type=int, default=50)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--bw-total-bytes", type=int, default=33_554_432)
    parser.add_argument("--mr-bytes", type=int, default=16_777_216)
    parser.add_argument("--inflight", type=int, default=8)
    parser.add_argument("--mixed-bulk-size", type=int, default=1_048_576)
    parser.add_argument("--mixed-lat-sizes", default="64,4096")
    parser.add_argument("--idle-ms", type=int, default=10)
    parser.add_argument("--rpc-rounds", type=int, default=16)
    parser.add_argument("--rpc-cell", default="1048576,0")
    parser.add_argument("--profile", default="none", choices=("none", "stat", "record"))
    parser.add_argument("--output", help="Write full JSON matrix summary to this path")

    # Physical two-host arguments (required when not --emulated).
    parser.add_argument("--node0-ssh")
    parser.add_argument("--node1-ssh")
    parser.add_argument("--node1-data-ip")
    parser.add_argument("--ctrl-port", type=int, default=19400)
    parser.add_argument("--node0-ctl", default="usb4-rdma-ctl")
    parser.add_argument("--node1-ctl", default="usb4-rdma-ctl")
    parser.add_argument("--node0-socket", default="/run/usb4-rdma.sock")
    parser.add_argument("--node1-socket", default="/run/usb4-rdma.sock")
    parser.add_argument("--node0-repo", default=".")
    parser.add_argument("--node1-repo", default=".")
    parser.add_argument("--node0-tbstream")
    parser.add_argument("--node1-tbstream")
    parser.add_argument("--roofline-mib", type=int, default=512)
    parser.add_argument("--roofline-block", type=int, default=1_048_576)
    parser.add_argument("--roofline-busy-poll", action="store_true")
    args = parser.parse_args()

    scenarios = parse_scenarios(args.scenarios, args.emulated)
    summary = (
        run_emulated_matrix(args, scenarios)
        if args.emulated
        else run_physical_matrix(args, scenarios)
    )
    print_summary(summary)
    if args.output:
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print(f"wrote matrix summary to {out}")


if __name__ == "__main__":
    main()
