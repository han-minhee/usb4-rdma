from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from .common import (
    REPO_ROOT,
    free_tcp_port,
    maybe_start_perf,
    monitor_delta,
    monitor_snapshot,
    run_cmd,
    stop_perf,
    wait_emulated_ready,
    write_emulated_cluster,
)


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
                "--socket",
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
                    peer,
                    "--socket",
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

