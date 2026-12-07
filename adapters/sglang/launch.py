#!/usr/bin/env python3
"""Preflight and multi-node launcher for SGLang over usb4-rdma (ROCm RCCL / CUDA NCCL)."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from launch_common import net_main


def build_command(args: argparse.Namespace) -> list[str]:
    cmd = ["python3", "-m", "sglang.launch_server"]
    if args.model:
        cmd += ["--model-path", args.model]
    cmd += [
        "--tp-size",
        str(args.tp),
        "--disable-custom-all-reduce",
    ]
    if args.ep > 1:
        cmd += ["--ep-size", str(args.ep)]
    if args.nnodes > 1:
        cmd += [
            "--nnodes",
            str(args.nnodes),
            "--node-rank",
            str(args.node_rank),
            "--dist-init-addr",
            f"{args.master_addr}:{args.master_port}",
        ]
    cmd.extend(args.extra)
    return cmd


def main() -> int:
    return net_main(__doc__, build_command)


if __name__ == "__main__":
    raise SystemExit(main())
