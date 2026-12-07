#!/usr/bin/env python3
"""Benchmark and verify the `ncclNetPlugin_v12` host FFI (`libusb4_net.so`)."""

from __future__ import annotations

import argparse
import ctypes
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import zlib
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
HANDLE_BYTES = 128
CTRL_BYTES = 4096
TAG_SETUP_HANDLE = 9001
TAG_CTRL_REQ = 9002
TAG_LAT = 100
TAG_UNI = 200
TAG_DUPLEX_C2S = 300
TAG_DUPLEX_S2C = 301

VOID = ctypes.c_void_p
OUT = ctypes.POINTER(VOID)
INT = ctypes.c_int
PINT = ctypes.POINTER(INT)
PSIZE = ctypes.POINTER(ctypes.c_size_t)


def load_net_module():
    path = REPO_ROOT / "adapters" / "net" / "test-host.py"
    spec = importlib.util.spec_from_file_location("usb4_net_host", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class NetV12Client:
    """Typed wrapper around cached CFUNCTYPE entries from `ncclNetPlugin_v12`."""

    def __init__(self, mod, lib_path: Path):
        if not lib_path.exists():
            raise FileNotFoundError(
                f"Net plugin library not found at {lib_path}; build `usb4-nccl-net` first"
            )
        self._dll = ctypes.CDLL(str(lib_path), mode=ctypes.RTLD_LOCAL)
        self._vtable = mod.Net.in_dll(self._dll, "ncclNetPlugin_v12")
        sigs = {
            "init": (OUT, ctypes.c_uint64, VOID, VOID, VOID),
            "devices": (PINT,),
            "listen": (VOID, INT, VOID, OUT),
            "connect": (VOID, INT, VOID, OUT, OUT),
            "accept": (VOID, OUT, OUT),
            "regMr": (VOID, VOID, ctypes.c_size_t, INT, OUT),
            "deregMr": (VOID, VOID),
            "isend": (VOID, VOID, ctypes.c_size_t, INT, VOID, VOID, OUT),
            "irecv": (VOID, INT, OUT, PSIZE, PINT, OUT, OUT, OUT),
            "test": (VOID, PINT, PINT),
            "closeSend": (VOID,),
            "closeRecv": (VOID,),
            "closeListen": (VOID,),
            "finalize": (VOID,),
        }
        self._fns = {
            name: ctypes.CFUNCTYPE(INT, *types)(getattr(self._vtable, name))
            for name, types in sigs.items()
        }
        self.ctx = VOID()
        self._call("init", ctypes.byref(self.ctx), 1, None, None, None)
        ndev = INT(0)
        self._call("devices", ctypes.byref(ndev))
        if ndev.value < 1:
            raise RuntimeError(f"devices returned ndev={ndev.value}")

    def _call(self, name: str, *args) -> None:
        rc = self._fns[name](*args)
        if rc != 0:
            raise RuntimeError(f"ncclNetPlugin_v12.{name} failed rc={rc}")

    def listen(self, dev: int = 0):
        handle = ctypes.create_string_buffer(HANDLE_BYTES)
        lcomm = VOID()
        self._call("listen", self.ctx, dev, handle, ctypes.byref(lcomm))
        return handle, lcomm

    def accept_wait(self, lcomm, timeout_s: float = 15.0) -> VOID:
        deadline = time.monotonic() + timeout_s
        rcomm = VOID()
        offload = VOID()
        while time.monotonic() < deadline:
            self._call("accept", lcomm, ctypes.byref(rcomm), ctypes.byref(offload))
            if rcomm.value:
                return rcomm
            time.sleep(0.0005)
        raise TimeoutError("timed out waiting for Net v12 accept")

    def connect_wait(self, handle_bytes: bytes, dev: int = 0, timeout_s: float = 15.0) -> VOID:
        deadline = time.monotonic() + timeout_s
        hbuf = ctypes.create_string_buffer(handle_bytes, HANDLE_BYTES)
        scomm = VOID()
        offload = VOID()
        while time.monotonic() < deadline:
            self._call("connect", self.ctx, dev, hbuf, ctypes.byref(scomm), ctypes.byref(offload))
            if scomm.value:
                return scomm
            time.sleep(0.0005)
        raise TimeoutError("timed out waiting for Net v12 connect")

    def reg_mr(self, comm, size: int):
        buf = (ctypes.c_ubyte * size)()
        ptr = ctypes.addressof(buf)
        mr = VOID()
        self._call("regMr", comm, ptr, size, 1, ctypes.byref(mr))
        return buf, ptr, mr

    def dereg_mr(self, comm, mr) -> None:
        self._call("deregMr", comm, mr)

    def post_send_async(self, comm, ptr: int, size: int, tag: int, mr, timeout_s: float = 15.0) -> VOID:
        deadline = time.monotonic() + timeout_s
        req = VOID()
        while True:
            self._call("isend", comm, ptr, size, tag, mr, None, ctypes.byref(req))
            if req.value:
                return req
            if time.monotonic() > deadline:
                raise TimeoutError("timed out posting isend")
            time.sleep(0.0001)

    def post_recv_async(self, comm, ptr: int, max_size: int, tag: int, mr, timeout_s: float = 15.0):
        deadline = time.monotonic() + timeout_s
        data_arr = (VOID * 1)(ptr)
        size_arr = (ctypes.c_size_t * 1)(max_size)
        tag_arr = (INT * 1)(tag)
        mr_arr = (VOID * 1)(mr.value)
        req = VOID()
        while True:
            self._call("irecv", comm, 1, data_arr, size_arr, tag_arr, mr_arr, None, ctypes.byref(req))
            if req.value:
                return req, (data_arr, size_arr, tag_arr, mr_arr)
            if time.monotonic() > deadline:
                raise TimeoutError("timed out posting irecv")
            time.sleep(0.0001)

    def wait_send(self, req, timeout_s: float = 15.0) -> None:
        deadline = time.monotonic() + timeout_s
        done = INT(0)
        while True:
            self._call("test", req, ctypes.byref(done), None)
            if done.value:
                return
            if time.monotonic() > deadline:
                raise TimeoutError("timed out completing isend")

    def wait_recv(self, posted, timeout_s: float = 15.0) -> int:
        req, _keepalive = posted
        deadline = time.monotonic() + timeout_s
        done = INT(0)
        rx_size = INT(0)
        while True:
            self._call("test", req, ctypes.byref(done), ctypes.byref(rx_size))
            if done.value:
                return rx_size.value
            if time.monotonic() > deadline:
                raise TimeoutError("timed out completing irecv")

    def wait_pair(self, send_req, posted_recv, timeout_s: float = 15.0) -> int:
        recv_req, _keepalive = posted_recv
        deadline = time.monotonic() + timeout_s
        s_done = INT(0)
        r_done = INT(0)
        rx_size = INT(0)
        while not (s_done.value and r_done.value):
            if not s_done.value:
                self._call("test", send_req, ctypes.byref(s_done), None)
            if not r_done.value:
                self._call("test", recv_req, ctypes.byref(r_done), ctypes.byref(rx_size))
            if not (s_done.value and r_done.value) and time.monotonic() > deadline:
                raise TimeoutError("timed out completing duplex send+recv pair")
        return rx_size.value

    def post_send_wait(self, comm, ptr: int, size: int, tag: int, mr) -> None:
        self.wait_send(self.post_send_async(comm, ptr, size, tag, mr))

    def post_recv_wait(self, comm, ptr: int, max_size: int, tag: int, mr) -> int:
        return self.wait_recv(self.post_recv_async(comm, ptr, max_size, tag, mr))

    def close_send(self, comm) -> None:
        self._call("closeSend", comm)

    def close_recv(self, comm) -> None:
        self._call("closeRecv", comm)

    def close_listen(self, lcomm) -> None:
        self._call("closeListen", lcomm)

    def finalize(self) -> None:
        self._call("finalize", self.ctx)


def parse_size(text: str) -> int:
    s = text.strip().upper()
    mult = 1
    if s.endswith("G"):
        mult = 1024**3
        s = s[:-1]
    elif s.endswith("M"):
        mult = 1024**2
        s = s[:-1]
    elif s.endswith("K"):
        mult = 1024
        s = s[:-1]
    val = int(s)
    if val <= 0:
        raise ValueError(f"size must be positive: {text}")
    return val * mult


def parse_size_list(text: str) -> list[int]:
    return [parse_size(part) for part in text.split(",") if part.strip()]


def default_library() -> Path:
    profile = os.environ.get("U4RD_PROFILE", "debug")
    return REPO_ROOT / "target" / profile / "libusb4_net.so"


def make_pattern(size: int, seed: int) -> bytes:
    pattern = bytes(((i * 131 + (i >> 8) * 17 + seed) & 0xFF) for i in range(min(size, 4096)))
    if size <= len(pattern):
        return pattern[:size]
    reps = (size + len(pattern) - 1) // len(pattern)
    return (pattern * reps)[:size]


def write_handle_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
    os.replace(tmp, path)


def wait_handle(path: Path, timeout_s: float = 15.0) -> bytes:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.exists():
            data = path.read_bytes()
            if len(data) == HANDLE_BYTES:
                return data
        time.sleep(0.01)
    raise TimeoutError(f"timed out waiting for Net v12 handle at {path}")


def send_ctrl_json(net: NetV12Client, comm, ptr: int, mr, obj: dict) -> None:
    payload = json.dumps(obj).encode("utf-8")
    if len(payload) >= CTRL_BYTES:
        raise ValueError("control JSON exceeds CTRL_BYTES")
    padded = payload + b"\n" + b"\x00" * (CTRL_BYTES - len(payload) - 1)
    ctypes.memmove(ptr, padded, CTRL_BYTES)
    net.post_send_wait(comm, ptr, CTRL_BYTES, TAG_CTRL_REQ, mr)


def recv_ctrl_json(net: NetV12Client, comm, buf, ptr: int, mr) -> dict:
    n = net.post_recv_wait(comm, ptr, CTRL_BYTES, TAG_CTRL_REQ, mr)
    raw = bytes(buf[:n]).split(b"\n", 1)[0]
    return json.loads(raw.decode("utf-8"))


def summarize_us(samples: list[float]) -> dict:
    s = sorted(samples)
    n = len(s)
    return {
        "min_us": s[0],
        "p50_us": s[n // 2],
        "p95_us": s[min(n - 1, (n * 95) // 100)],
        "p99_us": s[min(n - 1, (n * 99) // 100)],
        "mean_us": sum(s) / n,
    }


def configure_env(args) -> None:
    os.environ.setdefault("USB4_RDMA_GPU_RUNTIME", "host")
    if args.socket:
        os.environ["USB4_RDMA_SOCKET"] = args.socket


def run_server(args) -> None:
    configure_env(args)
    net = NetV12Client(load_net_module(), Path(args.library))

    srv_handle, srv_lcomm = net.listen()
    write_handle_atomic(Path(args.handle), srv_handle.raw)

    srv_recv_comm = net.accept_wait(srv_lcomm)
    h_buf, h_ptr, h_mr = net.reg_mr(srv_recv_comm, CTRL_BYTES)
    n = net.post_recv_wait(srv_recv_comm, h_ptr, HANDLE_BYTES, TAG_SETUP_HANDLE, h_mr)
    if n != HANDLE_BYTES:
        raise RuntimeError(f"expected {HANDLE_BYTES}-byte client handle, got {n}")
    cli_handle = bytes(h_buf[:HANDLE_BYTES])
    srv_send_comm = net.connect_wait(cli_handle)

    cfg = recv_ctrl_json(net, srv_recv_comm, h_buf, h_ptr, h_mr)
    net.dereg_mr(srv_recv_comm, h_mr)
    net.close_listen(srv_lcomm)

    max_sz = max(cfg["lat_sizes"] + cfg["bw_sizes"] + [CTRL_BYTES])
    tx_buf, tx_ptr, tx_mr = net.reg_mr(srv_send_comm, max_sz)
    rx_buf, rx_ptr, rx_mr = net.reg_mr(srv_recv_comm, max_sz)
    send_ctrl_json(net, srv_send_comm, tx_ptr, tx_mr, {"ready": True})

    # 1. Latency responder
    lat_iters = int(cfg["lat_iters"])
    warmup = int(cfg["warmup"])
    for sz in cfg["lat_sizes"]:
        for _ in range(warmup + lat_iters):
            n = net.post_recv_wait(srv_recv_comm, rx_ptr, sz, TAG_LAT, rx_mr)
            if n != sz:
                raise RuntimeError(f"latency rx size mismatch: got {n} expected {sz}")
            ctypes.memmove(tx_ptr, rx_ptr, sz)
            net.post_send_wait(srv_send_comm, tx_ptr, sz, TAG_LAT, tx_mr)

    # 2. Unidirectional & Duplex BW responder
    total_bytes = int(cfg["total_bytes"])
    for sz in cfg["bw_sizes"]:
        iters = max(4, min(1024, total_bytes // sz))
        for _ in range(iters):
            n = net.post_recv_wait(srv_recv_comm, rx_ptr, sz, TAG_UNI, rx_mr)
            if n != sz:
                raise RuntimeError(f"uni rx size mismatch: got {n} expected {sz}")
        rx_crc = zlib.crc32(bytes(rx_buf[:sz]))
        send_ctrl_json(net, srv_send_comm, tx_ptr, tx_mr, {"crc32": rx_crc, "bytes": sz * iters})

        dup_pat = make_pattern(sz, 0x5E)
        ctypes.memmove(tx_ptr, dup_pat, sz)
        for _ in range(iters):
            posted_rx = net.post_recv_async(srv_recv_comm, rx_ptr, sz, TAG_DUPLEX_C2S, rx_mr)
            s_req = net.post_send_async(srv_send_comm, tx_ptr, sz, TAG_DUPLEX_S2C, tx_mr)
            n = net.wait_pair(s_req, posted_rx)
            if n != sz:
                raise RuntimeError(f"duplex rx size mismatch: got {n} expected {sz}")
        dup_crc = zlib.crc32(bytes(rx_buf[:sz]))
        send_ctrl_json(net, srv_send_comm, tx_ptr, tx_mr, {"crc32": dup_crc, "bytes": sz * iters})

    net.dereg_mr(srv_send_comm, tx_mr)
    net.dereg_mr(srv_recv_comm, rx_mr)
    net.close_send(srv_send_comm)
    net.close_recv(srv_recv_comm)
    net.finalize()


def run_client(args) -> dict:
    configure_env(args)
    net = NetV12Client(load_net_module(), Path(args.library))

    srv_handle = wait_handle(Path(args.handle))
    cli_send_comm = net.connect_wait(srv_handle)
    cli_handle, cli_lcomm = net.listen()

    h_buf, h_ptr, h_mr = net.reg_mr(cli_send_comm, CTRL_BYTES)
    ctypes.memmove(h_ptr, cli_handle.raw, HANDLE_BYTES)
    net.post_send_wait(cli_send_comm, h_ptr, HANDLE_BYTES, TAG_SETUP_HANDLE, h_mr)
    cli_recv_comm = net.accept_wait(cli_lcomm)
    net.dereg_mr(cli_send_comm, h_mr)
    net.close_listen(cli_lcomm)

    lat_sizes = parse_size_list(args.lat_sizes)
    bw_sizes = parse_size_list(args.bw_sizes)
    max_sz = max(lat_sizes + bw_sizes + [CTRL_BYTES])
    tx_buf, tx_ptr, tx_mr = net.reg_mr(cli_send_comm, max_sz)
    rx_buf, rx_ptr, rx_mr = net.reg_mr(cli_recv_comm, max_sz)

    cfg = {
        "lat_sizes": lat_sizes,
        "bw_sizes": bw_sizes,
        "lat_iters": args.lat_iters,
        "warmup": args.warmup,
        "total_bytes": args.total_bytes,
    }
    send_ctrl_json(net, cli_send_comm, tx_ptr, tx_mr, cfg)
    ack = recv_ctrl_json(net, cli_recv_comm, rx_buf, rx_ptr, rx_mr)
    if not ack.get("ready"):
        raise RuntimeError(f"unexpected Net v12 setup ack: {ack}")

    report = {
        "library": str(args.library),
        "socket": args.socket,
        "latency": [],
        "bandwidth": [],
        "verified": True,
    }

    # 1. Latency ping-pong
    for sz in lat_sizes:
        pat = make_pattern(sz, 0x1A)
        expected_crc = zlib.crc32(pat)
        ctypes.memmove(tx_ptr, pat, sz)
        samples = []
        for i in range(args.warmup + args.lat_iters):
            t0 = time.perf_counter()
            net.post_send_wait(cli_send_comm, tx_ptr, sz, TAG_LAT, tx_mr)
            n = net.post_recv_wait(cli_recv_comm, rx_ptr, sz, TAG_LAT, rx_mr)
            half_us = (time.perf_counter() - t0) * 1e6 / 2.0
            if n != sz:
                raise RuntimeError(f"latency echo size mismatch: got {n} expected {sz}")
            if i >= args.warmup:
                samples.append(half_us)
        got_crc = zlib.crc32(bytes(rx_buf[:sz]))
        if got_crc != expected_crc:
            raise RuntimeError(f"latency CRC mismatch at size={sz}")
        report["latency"].append(
            {
                "op": "net_v12_pingpong",
                "size_bytes": sz,
                "iters": args.lat_iters,
                **summarize_us(samples),
                "verified_crc32": got_crc,
            }
        )

    # 2. Unidirectional & Duplex Bandwidth
    for sz in bw_sizes:
        iters = max(4, min(1024, args.total_bytes // sz))
        uni_bytes = sz * iters
        uni_pat = make_pattern(sz, 0x7C)
        expected_uni_crc = zlib.crc32(uni_pat)
        ctypes.memmove(tx_ptr, uni_pat, sz)
        t0 = time.perf_counter()
        for _ in range(iters):
            net.post_send_wait(cli_send_comm, tx_ptr, sz, TAG_UNI, tx_mr)
        elapsed = time.perf_counter() - t0
        srv_done = recv_ctrl_json(net, cli_recv_comm, rx_buf, rx_ptr, rx_mr)
        if srv_done["crc32"] != expected_uni_crc or srv_done["bytes"] != uni_bytes:
            raise RuntimeError(f"uni verification mismatch: {srv_done}")
        report["bandwidth"].append(
            {
                "op": "net_v12_uni",
                "size_bytes": sz,
                "iters": iters,
                "total_bytes": uni_bytes,
                "elapsed_secs": elapsed,
                "gbytes_per_sec": uni_bytes / elapsed / 1e9,
                "gbits_per_sec": uni_bytes * 8.0 / elapsed / 1e9,
                "verified_crc32": srv_done["crc32"],
            }
        )

        cli_pat = make_pattern(sz, 0xA4)
        expected_cli_crc = zlib.crc32(cli_pat)
        expected_srv_crc = zlib.crc32(make_pattern(sz, 0x5E))
        ctypes.memmove(tx_ptr, cli_pat, sz)
        t0 = time.perf_counter()
        for _ in range(iters):
            posted_rx = net.post_recv_async(cli_recv_comm, rx_ptr, sz, TAG_DUPLEX_S2C, rx_mr)
            s_req = net.post_send_async(cli_send_comm, tx_ptr, sz, TAG_DUPLEX_C2S, tx_mr)
            n = net.wait_pair(s_req, posted_rx)
            if n != sz:
                raise RuntimeError(f"duplex rx size mismatch: got {n} expected {sz}")
        elapsed = time.perf_counter() - t0
        got_srv_crc = zlib.crc32(bytes(rx_buf[:sz]))
        srv_done = recv_ctrl_json(net, cli_recv_comm, rx_buf, rx_ptr, rx_mr)
        if got_srv_crc != expected_srv_crc or srv_done["crc32"] != expected_cli_crc:
            raise RuntimeError(
                f"duplex CRC mismatch: srv_got={srv_done['crc32']:#x} expected={expected_cli_crc:#x}, "
                f"cli_got={got_srv_crc:#x} expected={expected_srv_crc:#x}"
            )
        duplex_bytes = uni_bytes * 2
        report["bandwidth"].append(
            {
                "op": "net_v12_duplex",
                "size_bytes": sz,
                "iters": iters,
                "total_bytes": duplex_bytes,
                "elapsed_secs": elapsed,
                "gbytes_per_sec": duplex_bytes / elapsed / 1e9,
                "gbits_per_sec": duplex_bytes * 8.0 / elapsed / 1e9,
                "verified_crc32": srv_done["crc32"],
            }
        )

    net.dereg_mr(cli_send_comm, tx_mr)
    net.dereg_mr(cli_recv_comm, rx_mr)
    net.close_send(cli_send_comm)
    net.close_recv(cli_recv_comm)
    net.finalize()

    if args.json:
        out = Path(args.json)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    return report


def run_self_test(args) -> None:
    profile = os.environ.get("U4RD_PROFILE", "debug")
    daemon = REPO_ROOT / "target" / profile / "usb4-rdmad"
    ctl = REPO_ROOT / "target" / profile / "usb4-rdma-ctl"
    lib = Path(args.library)
    if not daemon.exists() or not ctl.exists() or not lib.exists():
        raise FileNotFoundError(
            f"need built {daemon}, {ctl}, and {lib}; run `cargo build -p usb4-rdma-ctl -p usb4-nccl-net`"
        )
    tmp = Path(tempfile.mkdtemp(prefix="u4rd-net-v12-selftest-"))
    daemons = []
    try:
        emu_dir = tmp / "emu"
        emu_dir.mkdir()
        cfg = tmp / "cluster.toml"
        cfg.write_text(
            'epoch = 404\nqueue_depth = 16\ntimeout_ms = 5000\n'
            '[[nodes]]\nid = 0\nname = "node0"\n'
            '[[nodes]]\nid = 1\nname = "node1"\n'
            '[[links]]\nid = "l0"\na = 0\nb = 1\n'
            'endpoint_a = "e0"\nendpoint_b = "e1"\n'
            'controller_a = "c0"\ncontroller_b = "c0"\nspeed_mbps = 40000\n',
            encoding="utf-8",
        )
        socks = []
        for node in (0, 1):
            sock = tmp / f"n{node}.sock"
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
                    "emulated",
                    "--emulated-dir",
                    str(emu_dir),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            daemons.append(proc)
            socks.append(sock)

        deadline = time.monotonic() + 10.0
        for sock in socks:
            while True:
                if sock.exists() and subprocess.run(
                    [str(ctl), "monitor", "--socket", str(sock)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                ).returncode == 0:
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError(f"daemon socket {sock} did not become ready")
                time.sleep(0.02)

        handle_file = tmp / "net-v12.handle"
        json_file = tmp / "net-v12.json"
        srv = subprocess.Popen(
            [
                sys.executable,
                __file__,
                "--library",
                str(lib),
                "--socket",
                str(socks[1]),
                "--handle",
                str(handle_file),
                "server",
            ]
        )
        try:
            cli = subprocess.run(
                [
                    sys.executable,
                    __file__,
                    "--library",
                    str(lib),
                    "--socket",
                    str(socks[0]),
                    "--handle",
                    str(handle_file),
                    "client",
                    "--lat-sizes",
                    args.lat_sizes,
                    "--bw-sizes",
                    args.bw_sizes,
                    "--lat-iters",
                    str(args.lat_iters),
                    "--warmup",
                    str(args.warmup),
                    "--total-bytes",
                    str(args.total_bytes),
                    "--json",
                    str(json_file),
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            srv.wait(timeout=15)
            if srv.returncode != 0:
                raise RuntimeError(f"net-v12 server exited {srv.returncode}")
            data = json.loads(json_file.read_text(encoding="utf-8"))
            assert data["verified"] is True
            assert len(data["latency"]) == len(parse_size_list(args.lat_sizes))
            assert len(data["bandwidth"]) == 2 * len(parse_size_list(args.bw_sizes))
            print(cli.stdout.strip())
        finally:
            if srv.poll() is None:
                srv.terminate()
                srv.wait(timeout=5)
    finally:
        for p in daemons:
            p.terminate()
            p.wait(timeout=5)
        shutil.rmtree(tmp, ignore_errors=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--library", default=str(default_library()))
    parser.add_argument("--socket", help="Override USB4_RDMA_SOCKET for this endpoint")
    parser.add_argument("--handle", help="Path to shared 128-byte Net v12 listen handle file")
    parser.add_argument("--self-test", action="store_true", help="Run emulated local self-test")
    parser.add_argument("--lat-sizes", default="64,4K")
    parser.add_argument("--bw-sizes", default="64K,1M")
    parser.add_argument("--lat-iters", type=int, default=20)
    parser.add_argument("--warmup", type=int, default=4)
    parser.add_argument("--total-bytes", type=parse_size, default=4 * 1024 * 1024)
    parser.add_argument("--json", help="Optional path to write JSON benchmark results")
    parser.add_argument("role", nargs="?", choices=("server", "client"))
    args = parser.parse_args()

    if args.self_test:
        run_self_test(args)
        return
    if not args.role or not args.handle:
        parser.error("either --self-test or ROLE {server,client} --handle is required")
    if args.role == "server":
        run_server(args)
    else:
        run_client(args)


if __name__ == "__main__":
    main()
