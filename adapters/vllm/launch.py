#!/usr/bin/env python3
"""Preflight and multi-node launcher for vLLM over usb4-rdma (ROCm RCCL / CUDA NCCL)."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from launch_common import net_main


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
    return net_main(__doc__, build_command, vllm=True)


if __name__ == "__main__":
    raise SystemExit(main())
