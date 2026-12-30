from __future__ import annotations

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
        cp = ssh_cmd(ssh_target, f"{shlex.quote(str(ctl))} --json monitor --socket {shlex.quote(sock)} --links")
        return json.loads(cp.stdout)
    cp = run_cmd([str(ctl), "--json", "monitor", "--socket", sock, "--links"])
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
            cp = run_cmd([str(ctl), "--json", "monitor", "--socket", str(sock), "--links"], check=False)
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

