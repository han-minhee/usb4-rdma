#!/usr/bin/env python3
"""Preflight and launcher for llama.cpp ggml-rpc (rpc-server / llama-server) over usb4-rdma."""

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


def build_env(args: argparse.Namespace) -> dict[str, str]:
    env = os.environ.copy()
    if args.lib_dir:
        prev = env.get("LD_LIBRARY_PATH", "")
        env["LD_LIBRARY_PATH"] = f"{args.lib_dir}:{prev}" if prev else args.lib_dir
    if args.socket:
        env["USB4_RDMA_SOCKET"] = args.socket
    env["GGML_RPC_USB4"] = "1"
    env.setdefault("USB4_RPC_PIPELINE_SEND", "1")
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

    dirs = env.get("LD_LIBRARY_PATH", "").split(":")
    if args.lib_dir and args.lib_dir not in dirs:
        dirs.insert(0, args.lib_dir)
    if find_library("libusb4_rpc.so", dirs) is None:
        errors.append("libusb4_rpc.so not found in LD_LIBRARY_PATH (pass --lib-dir)")
    return errors


def build_command(args: argparse.Namespace) -> list[str]:
    if args.role == "server":
        bin_path = args.bin or "rpc-server"
        cmd = [bin_path, "-H", args.bind_host, "-p", str(args.port)]
    else:
        bin_path = args.bin or "llama-server"
        cmd = [bin_path]
        if args.model:
            cmd += ["--model", args.model]
        if args.rpc_endpoints:
            cmd += ["--rpc", args.rpc_endpoints]
    cmd.extend(args.extra)
    return cmd


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--role", choices=("server", "client"), required=True)
    parser.add_argument("--bin", default="")
    parser.add_argument("--bind-host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=50052)
    parser.add_argument("--model", default="")
    parser.add_argument("--rpc-endpoints", default="")
    parser.add_argument("--socket", default="")
    parser.add_argument("--monitor-socket", default="")
    parser.add_argument("--lib-dir", default="")
    parser.add_argument("--ctl-bin", default=shutil.which("usb4-rdma-ctl") or "")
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
        print("[check-env] OK: socket and libusb4_rpc.so resolved")

    cmd = build_command(args)
    if args.dry_run:
        print("ENV:", {k: env[k] for k in ("GGML_RPC_USB4", "USB4_RPC_PIPELINE_SEND", "USB4_RDMA_SOCKET") if k in env})
        print("CMD:", shlex.join(cmd))
        return 0

    mon_sock = args.monitor_socket or env.get("USB4_RDMA_SOCKET", "")
    before = read_links(args.ctl_bin, mon_sock)
    rc = subprocess.call(cmd, env=env)
    after = read_links(args.ctl_bin, mon_sock)
    print_link_delta(before, after)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
