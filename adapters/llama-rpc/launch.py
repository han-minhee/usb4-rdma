#!/usr/bin/env python3
"""Preflight and launcher for llama.cpp ggml-rpc (rpc-server / llama-server) over usb4-rdma."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from launch_common import add_socket_args, base_env, check_env, launch, parse_launch_args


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
    add_socket_args(parser)
    args = parse_launch_args(parser)
    env = base_env(args)
    env["GGML_RPC_USB4"] = "1"
    env.setdefault("USB4_RPC_PIPELINE_SEND", "1")
    if args.check_env:
        if not check_env(args, env, "libusb4_rpc.so", "pass --lib-dir"):
            return 1
        print("[check-env] OK: socket and libusb4_rpc.so resolved")
    return launch(
        args, env, build_command(args),
        ("GGML_RPC_USB4", "USB4_RPC_PIPELINE_SEND", "USB4_RDMA_SOCKET"),
    )


if __name__ == "__main__":
    raise SystemExit(main())
