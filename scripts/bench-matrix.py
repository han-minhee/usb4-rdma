#!/usr/bin/env python3
"""Unified benchmark and verification matrix runner for usb4-rdma.

Supports both:
  1. Local software-emulated execution (`--emulated`) for CI/dev verification.
  2. Two-host physical USB4 execution (`--node0-ssh`, `--node1-ssh`, ...).
"""

from __future__ import annotations


import argparse
import json
from pathlib import Path

from bench_matrix.common import ALL_SCENARIOS, REPO_ROOT, parse_scenarios
from bench_matrix.emulated import run_emulated_matrix
from bench_matrix.physical import run_physical_matrix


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
