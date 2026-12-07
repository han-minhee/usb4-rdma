#!/usr/bin/env python3
"""Measure stock llama-server with fixed-size, uncached streaming requests."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import random
import sys
from threading import Barrier
import time
from urllib.request import Request, urlopen


OUTPUT_TOKENS = 64
SEED = 20261205
REPEATS = 5
CELLS = ((128, 1), (1024, 1), (128, 4), (1024, 4))


def measure_request(url, prompt, gate):
    payload = {
        "prompt": prompt,
        "stream": True,
        "cache_prompt": False,
        "n_predict": OUTPUT_TOKENS,
        "ignore_eos": True,
        "temperature": 0,
        "return_tokens": True,
        "timings_per_token": False,
    }
    request = Request(url, json.dumps(payload).encode(), {"Content-Type": "application/json"})
    gate.wait(timeout=15)
    start = time.perf_counter()
    first = None
    generated = []
    final = None
    with urlopen(request, timeout=300) as response:
        for line in response:
            if not line.startswith(b"data: "):
                continue
            value = line[6:].strip()
            if value == b"[DONE]":
                break
            chunk = json.loads(value)
            tokens = chunk.get("tokens", [])
            if tokens and first is None:
                first = time.perf_counter()
            generated.extend(tokens)
            if chunk.get("stop"):
                final = chunk
    end = time.perf_counter()
    if final is None or first is None:
        raise RuntimeError(f"Incomplete stream, received {len(generated)} token IDs")
    timings = final["timings"]
    # The stream can contain fewer token IDs than the server generated.
    if timings["prompt_n"] != len(prompt) or timings["predicted_n"] != OUTPUT_TOKENS:
        raise RuntimeError(f"Unexpected token counts in server timings: {timings}")
    return {
        "ttft_s": first - start,
        "elapsed_s": end - start,
        "prefill_tok_s": timings["prompt_per_second"],
        "decode_tok_s": timings["predicted_per_second"],
        "streamed_tokens": len(generated),
        "output_sha256": hashlib.sha256(json.dumps(generated).encode()).hexdigest(),
    }


def measure_burst(pool, rng, url, prompt_tokens, concurrency):
    prompts = [
        [rng.randrange(100, 10000) for _ in range(prompt_tokens)]
        for _ in range(concurrency)
    ]
    gate = Barrier(concurrency + 1)
    requests = [pool.submit(measure_request, url, prompt, gate) for prompt in prompts]
    start = time.perf_counter()
    gate.wait(timeout=15)
    results = [request.result() for request in requests]
    elapsed = time.perf_counter() - start
    return {"aggregate_tok_s": (concurrency * OUTPUT_TOKENS) / elapsed, "requests": results}


def positive_int(text):
    value = int(text)
    if value <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return value


def cell_spec(text):
    parts = text.split(",")
    if len(parts) != 2:
        raise argparse.ArgumentTypeError("expected PROMPT,CONCURRENCY")
    return positive_int(parts[0]), positive_int(parts[1])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="HTTP base URL of the running server")
    parser.add_argument("--prompt-tokens", nargs="+", type=positive_int, help="Prompt lengths to measure")
    parser.add_argument("--concurrency", type=positive_int, help="Requests per measured burst")
    parser.add_argument("--cells", nargs="+", type=cell_spec, help="Explicit PROMPT,CONCURRENCY pairs")
    parser.add_argument("--repeats", type=positive_int, default=REPEATS, help="Measured bursts per cell")
    args = parser.parse_args()
    completion_url = args.url.rstrip("/") + "/completion"
    rng = random.Random(SEED)
    cells = []
    workloads = CELLS
    if args.cells:
        workloads = args.cells
    elif args.prompt_tokens or args.concurrency:
        lengths = args.prompt_tokens or (128, 1024)
        concurrency_values = (args.concurrency,) if args.concurrency else (1, 4)
        workloads = [(length, count) for count in concurrency_values for length in lengths]
    with ThreadPoolExecutor(max_workers=max(concurrency for _, concurrency in workloads)) as pool:
        for prompt_tokens, concurrency in workloads:
            measure_burst(pool, rng, completion_url, prompt_tokens, concurrency)
            bursts = [
                measure_burst(pool, rng, completion_url, prompt_tokens, concurrency)
                for _ in range(args.repeats)
            ]
            cells.append({"prompt_tokens": prompt_tokens, "concurrency": concurrency, "bursts": bursts})
            print(f"Completed {prompt_tokens} prompt tokens at concurrency {concurrency}", file=sys.stderr)
    print(json.dumps({"prompt_seed": SEED, "output_tokens": OUTPUT_TOKENS, "cells": cells}, indent=2))


if __name__ == "__main__":
    main()
