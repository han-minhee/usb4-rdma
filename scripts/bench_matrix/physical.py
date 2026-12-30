from __future__ import annotations

import json
import shlex
import subprocess
import time
from pathlib import Path

from .common import monitor_delta, monitor_snapshot, ssh_cmd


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
            f"{shlex.quote(str(ctl1))} bench server --bind {shlex.quote(peer)} --socket {shlex.quote(sock1)} --mr-bytes {args.mr_bytes}",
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
                f"{shlex.quote(str(ctl0))} bench client {shlex.quote(peer)} "
                f"--socket {shlex.quote(sock0)} --mr-bytes {args.mr_bytes} "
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

