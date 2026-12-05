#!/usr/bin/env python3
"""Preflight and multi-node launcher for vLLM over usb4-rdma (ROCm RCCL / CUDA NCCL)."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import shutil
import stat
import subprocess
import sys
from pathlib import Path

PLUGIN_NAME = {
    "rocm": "librccl-net-usb4.so",
    "cuda": "libnccl-net-usb4.so",
}


def find_library(name: str, search_dirs: list[str]) -> Path | None:
    for d in search_dirs:
        if not d:
            continue
        candidate = Path(d) / name
        if candidate.exists():
            return candidate
    return None


def read_links(ctl: str | None, socket_path: str) -> dict | None:
    if not ctl or not socket_path or not os.path.exists(socket_path):
        return None
    try:
        out = subprocess.check_output(
            [ctl, "monitor", "--socket", socket_path, "--links"],
            text=True,
            stderr=subprocess.DEVNULL,
        )
        return json.loads(out)
    except (OSError, subprocess.CalledProcessError, json.JSONDecodeError):
        return None


def print_link_delta(before: dict | None, after: dict | None) -> None:
    if not before or not after:
        return
    tx_delta = after.get("submitted_payload_bytes", 0) - before.get(
        "submitted_payload_bytes", 0
    )
    rx_delta = after.get("received_payload_bytes", 0) - before.get(
        "received_payload_bytes", 0
    )
    print(f"[usb4-rdma] payload delta: tx={tx_delta} B, rx={rx_delta} B", file=sys.stderr)
    b_links = before.get("links", [])
    a_links = after.get("links", [])
    if len(b_links) == len(a_links) and a_links:
        parts = []
        for idx, (bl, al) in enumerate(zip(b_links, a_links)):
            ltx = al.get("tx_payload_bytes", al.get("tx", 0)) - bl.get(
                "tx_payload_bytes", bl.get("tx", 0)
            )
            lrx = al.get("rx_payload_bytes", al.get("rx", 0)) - bl.get(
                "rx_payload_bytes", bl.get("rx", 0)
            )
            parts.append(f"link{idx}(tx={ltx},rx={lrx})")
        print(f"[usb4-rdma] per-link deltas: {' '.join(parts)}", file=sys.stderr)


def build_env(args: argparse.Namespace) -> dict[str, str]:
    env = os.environ.copy()
    if args.lib_dir:
        prev = env.get("LD_LIBRARY_PATH", "")
        env["LD_LIBRARY_PATH"] = f"{args.lib_dir}:{prev}" if prev else args.lib_dir
    if args.socket:
        env["USB4_RDMA_SOCKET"] = args.socket
    env["NCCL_NET"] = "Usb4Rdma"
    env["NCCL_NET_PLUGIN"] = "usb4"
    env["NCCL_NET_GDR_LEVEL"] = "LOC"
    env["NCCL_BUFFSIZE"] = str(args.buffsize)
    env["NCCL_MIN_NCHANNELS"] = str(args.channels)
    env["USB4_RDMA_SPEED_MBPS"] = str(args.speed_mbps)
    if args.host_ip:
        env["VLLM_HOST_IP"] = args.host_ip
    if args.ifname:
        env["GLOO_SOCKET_IFNAME"] = args.ifname
        env.setdefault("NCCL_SOCKET_IFNAME", args.ifname)
    return env


def verify_env(args: argparse.Namespace, env: dict[str, str]) -> list[str]:
    errors: list[str] = []
    sock = env.get("USB4_RDMA_SOCKET", "")
    if not sock:
        errors.append("USB4_RDMA_SOCKET is not set (pass --socket or export it)")
    else:
        try:
            st = os.stat(sock)
            if not stat.S_ISSOCK(st.st_mode):
                errors.append(f"USB4_RDMA_SOCKET '{sock}' exists but is not a Unix socket")
        except OSError as exc:
            errors.append(f"USB4_RDMA_SOCKET '{sock}' not accessible: {exc}")

    plugin_name = PLUGIN_NAME[args.backend]
    dirs = env.get("LD_LIBRARY_PATH", "").split(":")
    if args.lib_dir and args.lib_dir not in dirs:
        dirs.insert(0, args.lib_dir)
    if find_library(plugin_name, dirs) is None:
        errors.append(
            f"{plugin_name} not found in LD_LIBRARY_PATH (copy target/release/libusb4_net.so to {plugin_name})"
        )
    return errors


def build_command(args: argparse.Namespace) -> list[str]:
    cmd = ["vllm", "serve"]
    if args.model:
        cmd.append(args.model)
    cmd += [
        "--tensor-parallel-size",
        str(args.tp),
        "--pipeline-parallel-size",
        str(args.pp),
        "--disable-custom-all-reduce",
    ]
    if args.nnodes > 1:
        cmd += [
            "--distributed-executor-backend",
            "mp",
            "--nnodes",
            str(args.nnodes),
            "--node-rank",
            str(args.node_rank),
            "--master-addr",
            args.master_addr,
            "--master-port",
            str(args.master_port),
        ]
    cmd.extend(args.extra)
    return cmd


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("rocm", "cuda"), default="rocm")
    parser.add_argument("--model", default="")
    parser.add_argument("--tp", type=int, default=2)
    parser.add_argument("--pp", type=int, default=1)
    parser.add_argument("--nnodes", type=int, default=2)
    parser.add_argument("--node-rank", type=int, default=0)
    parser.add_argument("--master-addr", default="127.0.0.1")
    parser.add_argument("--master-port", type=int, default=29500)
    parser.add_argument("--host-ip", default="")
    parser.add_argument("--ifname", default="")
    parser.add_argument("--socket", default="")
    parser.add_argument("--monitor-socket", default="")
    parser.add_argument("--lib-dir", default="")
    parser.add_argument("--ctl-bin", default=shutil.which("usb4-rdma-ctl") or "")
    parser.add_argument("--speed-mbps", type=int, default=80000)
    parser.add_argument("--buffsize", type=int, default=16 * 1024 * 1024)
    parser.add_argument("--channels", type=int, default=4)
    parser.add_argument("--check-env", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("extra", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.extra and args.extra[0] == "--":
        args.extra = args.extra[1:]

    env = build_env(args)
    if args.check_env:
        errors = verify_env(args, env)
        if errors:
            for err in errors:
                print(f"[check-env] FAIL: {err}", file=sys.stderr)
            return 1
        print("[check-env] OK: socket and net v12 plugin resolved")

    cmd = build_command(args)
    if args.dry_run:
        print("ENV:", {k: env[k] for k in ("NCCL_NET", "NCCL_NET_PLUGIN", "NCCL_NET_GDR_LEVEL", "NCCL_BUFFSIZE", "NCCL_MIN_NCHANNELS", "USB4_RDMA_SPEED_MBPS", "USB4_RDMA_SOCKET") if k in env})
        print("CMD:", shlex.join(cmd))
        return 0

    if not args.model:
        print("error: --model is required when launching vllm serve", file=sys.stderr)
        return 2

    mon_sock = args.monitor_socket or env.get("USB4_RDMA_SOCKET", "")
    before = read_links(args.ctl_bin, mon_sock)
    rc = subprocess.call(cmd, env=env)
    after = read_links(args.ctl_bin, mon_sock)
    print_link_delta(before, after)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
