"""Typed ctypes client and helper functions for `benchmarks/net-v12.py`."""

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


