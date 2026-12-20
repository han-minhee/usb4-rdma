"""Shared preflight and process handling for framework launchers."""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
from pathlib import Path

_IFNAME_RE = re.compile(r"^[A-Za-z0-9_.-]{1,15}$")
_SUBNET_RE = re.compile(r"^\d{1,3}\.\d{1,3}\.\d{1,3}$")


def _lib_path_var():
    return "DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"


def default_socket():
    if env_sock := os.environ.get("USB4_RDMA_SOCKET"):
        return env_sock
    if xdg := os.environ.get("XDG_RUNTIME_DIR"):
        return str(Path(xdg) / "usb4-rdma/node.sock")
    return f"/tmp/usb4-rdma-{os.geteuid()}/node.sock"


def read_links(ctl, socket_path):
    if ctl and socket_path and os.path.exists(socket_path):
        try:
            return json.loads(subprocess.check_output(
                [ctl, "monitor", "--socket", socket_path, "--links"],
                text=True, stderr=subprocess.DEVNULL, timeout=10,
            ))
        except (OSError, subprocess.SubprocessError, json.JSONDecodeError):
            pass
    return None


def print_link_delta(before, after, per_link):
    if not before or not after:
        return
    tx = after.get("submitted_payload_bytes", 0) - before.get("submitted_payload_bytes", 0)
    rx = after.get("received_payload_bytes", 0) - before.get("received_payload_bytes", 0)
    print(f"[usb4-rdma] payload delta: tx={tx} B, rx={rx} B", file=sys.stderr)
    old, new = before.get("links", []), after.get("links", [])
    if per_link and new and len(old) == len(new):
        parts = []
        for idx, (previous, current) in enumerate(zip(old, new)):
            tx = current.get("submitted_payload_bytes", current.get("tx_payload_bytes", current.get("tx", 0))) - previous.get(
                "submitted_payload_bytes", previous.get("tx_payload_bytes", previous.get("tx", 0))
            )
            rx = current.get("received_payload_bytes", current.get("rx_payload_bytes", current.get("rx", 0))) - previous.get(
                "received_payload_bytes", previous.get("rx_payload_bytes", previous.get("rx", 0))
            )
            parts.append(f"link{idx}(tx={tx},rx={rx})")
        print(f"[usb4-rdma] per-link deltas: {' '.join(parts)}", file=sys.stderr)


def add_socket_args(parser):
    parser.add_argument("--socket", default="")
    parser.add_argument("--monitor-socket", default="")
    parser.add_argument("--lib-dir", default="")
    parser.add_argument("--ctl-bin", default=shutil.which("usb4-rdma-ctl") or "")


def parse_launch_args(parser):
    parser.add_argument("--check-env", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("extra", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.extra and args.extra[0] == "--":
        args.extra = args.extra[1:]
    return args


def base_env(args):
    env = os.environ.copy()
    if args.lib_dir:
        var = _lib_path_var()
        prev = env.get(var, "")
        env[var] = f"{args.lib_dir}:{prev}" if prev else args.lib_dir
    if args.socket:
        env["USB4_RDMA_SOCKET"] = args.socket
    return env


def check_env(args, env, plugin, hint):
    errors = []
    sock = env.get("USB4_RDMA_SOCKET") or default_socket()
    try:
        if not stat.S_ISSOCK(os.stat(sock).st_mode):
            errors.append(f"daemon socket '{sock}' exists but is not a Unix socket")
    except OSError as exc:
        errors.append(f"daemon socket '{sock}' not accessible: {exc}")
    var = _lib_path_var()
    dirs = env.get(var, "").split(":")
    if args.lib_dir and args.lib_dir not in dirs:
        dirs.insert(0, args.lib_dir)
    if not any(Path(d, plugin).exists() for d in dirs if d):
        errors.append(f"{plugin} not found in {var} ({hint})")
    oob_iface = getattr(args, "oob_iface", "")
    if oob_iface:
        if not _IFNAME_RE.match(oob_iface):
            errors.append(f"OOB interface name '{oob_iface}' is invalid")
        elif not Path(f"/sys/class/net/{oob_iface}").exists():
            errors.append(
                f"OOB interface '{oob_iface}' not found (start usb4-rdmad with --oob-iface {oob_iface})"
            )
    for error in errors:
        print(f"[check-env] FAIL: {error}", file=sys.stderr)
    return not errors


def launch(args, env, cmd, display_keys, *, model_error="", per_link=False):
    if args.dry_run:
        print("ENV:", {key: env[key] for key in display_keys if key in env})
        print("CMD:", shlex.join(cmd))
        return 0
    if model_error and not args.model:
        print(model_error, file=sys.stderr)
        return 2

    sock = args.monitor_socket or env.get("USB4_RDMA_SOCKET") or default_socket()
    before = read_links(args.ctl_bin, sock)
    try:
        rc = subprocess.call(cmd, env=env)
    except FileNotFoundError as exc:
        print(f"error: failed to launch '{cmd[0]}': {exc}", file=sys.stderr)
        return 127
    print_link_delta(before, read_links(args.ctl_bin, sock), per_link)
    return rc


def _validate_net_args(args):
    if not _SUBNET_RE.match(args.oob_subnet) or any(
        int(o) > 255 for o in args.oob_subnet.split(".")
    ):
        raise SystemExit(f"error: invalid --oob-subnet '{args.oob_subnet}'")
    if args.nnodes < 1:
        raise SystemExit("error: --nnodes must be >= 1")
    if not (0 <= args.node_rank < args.nnodes):
        raise SystemExit("error: --node-rank must satisfy 0 <= rank < nnodes")
    if not (1 <= args.master_port <= 65535):
        raise SystemExit("error: --master-port must be between 1 and 65535")
    if args.buffsize <= 0:
        raise SystemExit("error: --buffsize must be positive")
    if args.channels <= 0:
        raise SystemExit("error: --channels must be positive")
    if args.ifname and not _IFNAME_RE.match(args.ifname):
        raise SystemExit(f"error: invalid --ifname '{args.ifname}'")
    if args.oob_iface and not _IFNAME_RE.match(args.oob_iface):
        raise SystemExit(f"error: invalid --oob-iface '{args.oob_iface}'")


def net_main(description, build_command, *, vllm=False):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--backend", choices=("rocm", "cuda"), default="rocm")
    parser.add_argument("--model", default="")
    parser.add_argument("--tp", type=int, default=2)
    parser.add_argument("--pp" if vllm else "--ep", type=int, default=1)
    parser.add_argument("--nnodes", type=int, default=2)
    parser.add_argument("--node-rank", type=int, default=0)
    parser.add_argument("--master-addr", default="127.0.0.1")
    parser.add_argument("--master-port", type=int, default=29500)
    if vllm:
        parser.add_argument("--host-ip", default="")
    parser.add_argument("--ifname", default="")
    parser.add_argument("--oob-iface", default="")
    parser.add_argument("--oob-subnet", default="10.254.0")
    add_socket_args(parser)
    parser.add_argument("--speed-mbps", type=int, default=80000)
    parser.add_argument("--buffsize", type=int, default=16 * 1024 * 1024)
    parser.add_argument("--channels", type=int, default=4)
    args = parse_launch_args(parser)
    _validate_net_args(args)

    options = {
        "NCCL_NET": "Usb4Rdma",
        "NCCL_NET_PLUGIN": "usb4",
        "NCCL_NET_GDR_LEVEL": "LOC",
        "NCCL_BUFFSIZE": str(args.buffsize),
        "NCCL_MIN_NCHANNELS": str(args.channels),
        "USB4_RDMA_SPEED_MBPS": str(args.speed_mbps),
    }
    env = base_env(args)
    env.update(options)
    if args.oob_iface:
        if args.nnodes > 1 and args.master_addr == "127.0.0.1":
            args.master_addr = f"{args.oob_subnet}.1"
        if vllm and not args.host_ip:
            args.host_ip = f"{args.oob_subnet}.{args.node_rank + 1}"
    if vllm and args.host_ip:
        env["VLLM_HOST_IP"] = args.host_ip
    effective_ifname = args.ifname or args.oob_iface
    if effective_ifname:
        env["GLOO_SOCKET_IFNAME"] = effective_ifname
        env["NCCL_SOCKET_IFNAME"] = effective_ifname
    if args.check_env:
        plugin = "librccl-net-usb4.so" if args.backend == "rocm" else "libnccl-net-usb4.so"
        if not check_env(args, env, plugin, f"copy target/release/libusb4_net.so to {plugin}"):
            return 1
        print("[check-env] OK: socket and net v12 plugin resolved")

    framework = "vllm serve" if vllm else "sglang.launch_server"
    return launch(
        args,
        env,
        build_command(args),
        (*options, "USB4_RDMA_SOCKET", "GLOO_SOCKET_IFNAME", "NCCL_SOCKET_IFNAME", "VLLM_HOST_IP"),
        model_error=f"error: --model is required when launching {framework}",
        per_link=True,
    )
