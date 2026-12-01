#!/usr/bin/env python3
"""Measure integrity-checked USB4 RPC round trips and bulk writes."""

import argparse
import ctypes as c
import json
from pathlib import Path
import statistics
import time
import zlib


def check(value, operation):
    if not value:
        raise RuntimeError(operation)
    return value


class Rpc:
    def __init__(self, library, socket):
        self.lib = c.CDLL(str(library.resolve()))
        self.socket = bytes(socket)
        ptr = c.c_void_p
        signatures = {
            "listen": (ptr, c.c_char_p), "listener_handle": (c.c_bool, ptr, ptr),
            "accept": (ptr, ptr), "connect": (ptr, c.c_char_p, ptr),
            "begin": (ptr, ptr), "stage_send": (c.c_bool, ptr, ptr, c.c_size_t),
            "flush": (c.c_bool, ptr), "recv_exact": (c.c_bool, ptr, ptr, c.c_size_t),
            "recv_after_idle": (c.c_bool, ptr, ptr), "end": (c.c_bool, ptr, c.c_bool),
            "close": (None, ptr), "close_listener": (None, ptr),
        }
        for name, (result, *arguments) in signatures.items():
            fn = getattr(self.lib, "usb4_rpc_" + name)
            fn.restype = result
            fn.argtypes = arguments
            setattr(self, name, fn)

    def transaction(self, connection, exchange):
        transaction = check(self.begin(connection), "begin")
        try:
            result = exchange(transaction)
        except BaseException:
            self.end(transaction, False)
            raise
        check(self.end(transaction, True), "end")
        return result


def serve(rpc, handle_path, cells, rounds):
    listener = check(rpc.listen(rpc.socket), "listen")
    handle = c.create_string_buffer(20)
    check(rpc.listener_handle(listener, handle), "listener handle")
    try:
        with handle_path.open("xb") as stream:
            stream.write(handle.raw)
        connection = check(rpc.accept(listener), "accept")
        try:
            for size, _ in cells:
                data = c.create_string_buffer(size)
                ack = c.c_uint32()

                def exchange(transaction):
                    check(rpc.recv_after_idle(transaction, data), "read first byte")
                    if size > 1:
                        check(rpc.recv_exact(transaction, c.byref(data, 1), size - 1), "read payload")
                    ack.value = zlib.crc32(memoryview(data))
                    check(rpc.stage_send(transaction, c.byref(ack), 4), "stage checksum")
                    check(rpc.flush(transaction), "flush checksum")

                for _ in range(rounds + 1):
                    rpc.transaction(connection, exchange)
        finally:
            rpc.close(connection)
    finally:
        rpc.close_listener(listener)


def client(rpc, handle_path, cells, rounds):
    handle = handle_path.read_bytes()
    check(len(handle) == 20, "invalid handle size")
    connection = check(rpc.connect(rpc.socket, handle), "connect")
    output = []
    try:
        for size, idle_ms in cells:
            data = c.create_string_buffer(size)
            c.memset(data, 0x63, size)
            ack = c.c_uint32()
            values = []

            def exchange(transaction):
                check(rpc.stage_send(transaction, data, size), "stage payload")
                check(rpc.recv_exact(transaction, c.byref(ack), 4), "receive checksum")

            for index in range(rounds + 1):
                data[index % size] = bytes([index % 256])
                expected = zlib.crc32(memoryview(data))
                if idle_ms:
                    time.sleep(idle_ms / 1000)
                start = time.perf_counter_ns()
                rpc.transaction(connection, exchange)
                elapsed = time.perf_counter_ns() - start
                check(ack.value == expected, "payload checksum differs")
                if index:
                    values.append(elapsed)
            samples = sorted(values)
            median = statistics.median(samples)
            output.append({"bytes": size, "idle_ms": idle_ms, "rounds": rounds,
                           "rtt_us_p50": median / 1000,
                           "rtt_us_p99": samples[(99 * len(samples) + 99) // 100 - 1] / 1000,
                           "verified_gbps": 8 * size / median})
    finally:
        rpc.close(connection)
    print(json.dumps(output, indent=2))


def cell(value):
    size, idle = map(int, value.split(","))
    if not 1 <= size <= 128 * 1024**2 or not 0 <= idle <= 1000:
        raise argparse.ArgumentTypeError("expected bytes (1–128 MiB) and idle ms (0–1000)")
    return size, idle


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("server", "client"))
    parser.add_argument("--library", type=Path, required=True)
    parser.add_argument("--socket", type=Path, required=True)
    parser.add_argument("--handle", type=Path, required=True)
    parser.add_argument("--cell", type=cell, action="append", required=True, metavar="BYTES,IDLE_MS")
    parser.add_argument("--rounds", type=int, default=100)
    args = parser.parse_args()
    if not 1 <= args.rounds <= 10000:
        parser.error("--rounds must be between 1 and 10000")
    operation = serve if args.role == "server" else client
    operation(Rpc(args.library, args.socket), args.handle, args.cell, args.rounds)
