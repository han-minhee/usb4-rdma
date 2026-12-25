---
hide:
  - toc
---

<div class="usb4-hero" markdown="block">

<p class="usb4-hero__eyebrow">Userspace RDMA · v0.1.3 · MIT</p>

# RDMA over USB4.

Multi-cable userspace RDMA daemon and Rust SDK — **76.46 Gbit/s** full-duplex, **6 µs** latency, zero kernel TCP overhead.

<div class="usb4-hero__actions" markdown="span">
[Local quickstart](docs/QUICKSTART.md#local-emulation){ .md-button .md-button--primary }
[Architecture](docs/ARCHITECTURE.md){ .md-button }
</div>

</div>

<div class="usb4-bench-bars" aria-label="Measured advantage vs 10 GbE TCP">
  <div class="usb4-bench-card">
    <div class="usb4-bench-head">
      <span class="usb4-bench-title">16 MiB Full-Duplex</span>
      <span class="usb4-bench-badge">4.7× vs 10 GbE</span>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><strong>Dual USB4</strong><span>76.46 Gbit/s</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--accent" style="--pct: 100%; --d: 60ms"></div></div>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><span>Single USB4</span><span>42.00 Gbit/s</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--mid" style="--pct: 54.9%; --d: 140ms"></div></div>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><span>10 GbE TCP</span><span>16.31 Gbit/s</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--muted" style="--pct: 21.3%; --d: 220ms"></div></div>
    </div>
  </div>

  <div class="usb4-bench-card">
    <div class="usb4-bench-head">
      <span class="usb4-bench-title">64 B Half-RTT (p50)</span>
      <span class="usb4-bench-badge">5.8× lower</span>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><strong>Single USB4</strong><span>6.0–6.7 µs</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--accent" style="--pct: 18.2%; --d: 100ms"></div></div>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><span>Dual USB4</span><span>6.69 µs</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--mid" style="--pct: 19.2%; --d: 180ms"></div></div>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><span>10 GbE TCP</span><span>34.90 µs</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--muted" style="--pct: 100%; --d: 260ms"></div></div>
    </div>
  </div>

  <div class="usb4-bench-card">
    <div class="usb4-bench-head">
      <span class="usb4-bench-title">1 MiB AllReduce (p50)</span>
      <span class="usb4-bench-badge">4.2× faster</span>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><strong>Dual USB4</strong><span>299.1 µs</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--accent" style="--pct: 23.5%; --d: 140ms"></div></div>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><span>Single USB4</span><span>460.3 µs</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--mid" style="--pct: 36.2%; --d: 220ms"></div></div>
    </div>
    <div class="usb4-bar-row">
      <div class="usb4-bar-meta"><span>10 GbE TCP</span><span>1,270.5 µs</span></div>
      <div class="usb4-bar-track"><div class="usb4-bar-fill usb4-bar-fill--muted" style="--pct: 100%; --d: 300ms"></div></div>
    </div>
  </div>
</div>

<div class="usb4-pillars">
  <div class="usb4-pillar">
    <span class="usb4-pillar__tag">Zero-Copy</span>
    <strong>io_uring WriteFixed &amp; MR TX</strong>
    <span>Express control rings and pipelined sends.</span>
  </div>
  <div class="usb4-pillar">
    <span class="usb4-pillar__tag">Multi-Cable</span>
    <strong>40G / 80G Bond Striping</strong>
    <span>ECMP routing across chains, rings &amp; meshes.</span>
  </div>
  <div class="usb4-pillar">
    <span class="usb4-pillar__tag">Drop-In</span>
    <strong>SDK &amp; Framework Adapters</strong>
    <span>Rust, libfabric/MPI, NCCL/RCCL, llama.cpp RPC.</span>
  </div>
</div>

## Install v0.1.3

<div class="usb4-install-grid" markdown="block">

<div class="usb4-install-card" markdown="block">
<div class="usb4-install-card__title">Rust SDK</div>

```sh
cargo add usb4-rdma
```
</div>

<div class="usb4-install-card" markdown="block">
<div class="usb4-install-card__title">CLI &amp; Daemon</div>

```sh
cargo install usb4-rdma-ctl --version 0.1.3 --locked
```
</div>

</div>

[crates.io SDK](https://crates.io/crates/usb4-rdma/0.1.3)
[docs.rs API](https://docs.rs/usb4-rdma/0.1.3/usb4_rdma/)
[crates.io CLI](https://crates.io/crates/usb4-rdma-ctl/0.1.3)
[Linux bundle](docs/RELEASE.md#install-the-linux-bundle)
{ .link-row }

<figure class="usb4-figure" markdown="block">

![Applications use local IPC to reach each daemon. The daemons communicate over one or more USB4 cables.](docs/usb4-rdma-topology.svg){ .architecture }

<figcaption>Local IPC to <code>usb4-rdmad</code>; direct multi-cable striping over USB4STREAM.</figcaption>
</figure>

## Choose an interface

<div class="usb4-interface-grid" markdown="block">

<div class="usb4-interface-card" markdown="block">
<div class="usb4-interface-card__title">Rust SDK</div>
<div class="usb4-interface-card__desc">Tagged messaging &amp; one-sided RMA.</div>
<div class="usb4-interface-card__links" markdown="span">[Round-trip](sdk/round-trip.md) · [Crates](crates/README.md)</div>
</div>

<div class="usb4-interface-card" markdown="block">
<div class="usb4-interface-card__title">MPI &amp; libfabric</div>
<div class="usb4-interface-card__desc">Drop-in <code>usb4</code> libfabric provider.</div>
<div class="usb4-interface-card__links" markdown="span">[Load provider](docs/MPI.md)</div>
</div>

<div class="usb4-interface-card" markdown="block">
<div class="usb4-interface-card__title">GPU inference</div>
<div class="usb4-interface-card__desc">NCCL/RCCL &amp; RPC launchers.</div>
<div class="usb4-interface-card__links" markdown="span">[vLLM](adapters/vllm/README.md) · [SGLang](adapters/sglang/README.md) · [llama.cpp](adapters/llama-rpc/README.md)</div>
</div>

</div>

## Measured performance

<!-- measured performance -->
