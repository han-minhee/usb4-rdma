---
hide:
  - toc
---

<div class="u4-hero" markdown="block">

<div class="u4-hero__meta">
  <a class="u4-ecosystem-pill" href="https://han-minhee.github.io/dubu-stack/">Part of dubu-stack</a>
  <span class="u4-hero__version">v0.1.3 · MIT</span>
</div>

# RDMA over USB4.

<p class="u4-hero__lead">Userspace multi-cable RDMA daemon and Rust SDK — 76.46 Gbit/s duplex, 6 µs half-RTT.</p>

<div class="u4-hero__actions" markdown="span">
[Quickstart](docs/QUICKSTART.md#local-emulation){ .md-button .md-button--primary }
[Architecture](docs/ARCHITECTURE.md){ .md-button }
<a class="u4-hero__ext" href="https://han-minhee.github.io/dubu-stack/">dubu-stack ↗</a>
</div>

</div>

<div class="u4-bench-panel" data-u4-bench aria-label="Measured USB4 RDMA performance vs 10 GbE TCP">
  <div class="u4-bench-panel__top">
    <div class="u4-seg" role="tablist" aria-label="Benchmark workload">
      <button type="button" class="u4-seg__btn" role="tab" data-u4-metric="duplex" aria-selected="true">16 MiB Full-Duplex</button>
      <button type="button" class="u4-seg__btn" role="tab" data-u4-metric="oneway" aria-selected="false">16 MiB One-Way</button>
      <button type="button" class="u4-seg__btn" role="tab" data-u4-metric="latency" aria-selected="false">64 B Half-RTT</button>
      <button type="button" class="u4-seg__btn" role="tab" data-u4-metric="allreduce" aria-selected="false">1 MiB AllReduce</button>
    </div>
    <span class="u4-bench-badge" data-u4-badge>4.7× vs 10 GbE</span>
  </div>

  <div data-u4-rows>
    <div class="u4-bar-row">
      <div class="u4-bar-meta"><span data-u4-label><strong>Dual USB4</strong></span><span data-u4-value>76.46 Gbit/s</span></div>
      <div class="u4-bar-track"><div class="u4-bar-fill u4-bar-fill--accent" style="--pct: 100%"></div></div>
    </div>
    <div class="u4-bar-row">
      <div class="u4-bar-meta"><span data-u4-label>Single USB4</span><span data-u4-value>42.00 Gbit/s</span></div>
      <div class="u4-bar-track"><div class="u4-bar-fill u4-bar-fill--titanium" style="--pct: 54.9%"></div></div>
    </div>
    <div class="u4-bar-row">
      <div class="u4-bar-meta"><span data-u4-label>10 GbE TCP</span><span data-u4-value>16.31 Gbit/s</span></div>
      <div class="u4-bar-track"><div class="u4-bar-fill u4-bar-fill--muted" style="--pct: 21.3%"></div></div>
    </div>
  </div>

  <p class="u4-bench-note" data-u4-note>16 MiB combined full-duplex goodput (v0.1.0, three-trial medians; higher is better).</p>
</div>

## Install v0.1.3

<div class="u4-install-panel" data-u4-install>
  <div class="u4-install-panel__bar">
    <div class="u4-seg" role="tablist" aria-label="Install method">
      <button type="button" class="u4-seg__btn" role="tab" data-u4-tab="sdk" aria-selected="true">Rust SDK</button>
      <button type="button" class="u4-seg__btn" role="tab" data-u4-tab="cli" aria-selected="false">CLI &amp; Daemon</button>
      <button type="button" class="u4-seg__btn" role="tab" data-u4-tab="emulation" aria-selected="false">Emulation</button>
      <button type="button" class="u4-seg__btn" role="tab" data-u4-tab="dubu" aria-selected="false">dubu-stack</button>
    </div>
    <button type="button" class="u4-copy-btn" data-u4-copy>Copy</button>
  </div>
  <pre class="u4-install-panel__code"><code data-u4-code>cargo add usb4-rdma</code></pre>
</div>

[crates.io SDK](https://crates.io/crates/usb4-rdma/0.1.3)
[docs.rs API](https://docs.rs/usb4-rdma/0.1.3/usb4_rdma/)
[crates.io CLI](https://crates.io/crates/usb4-rdma-ctl/0.1.3)
[Linux bundle](docs/RELEASE.md#install-the-linux-bundle)
[dubu-stack USB4 guide](https://han-minhee.github.io/dubu-stack/docs/usb4/)
{ .link-row }

<figure class="u4-figure" markdown="block">

![Applications use local IPC to reach each daemon. The daemons communicate over one or more USB4 cables.](docs/usb4-rdma-topology.svg){ .architecture }

<figcaption>Local IPC to <code>usb4-rdmad</code>; multi-cable striping over USB4STREAM.</figcaption>
</figure>

## Choose an interface

<div class="u4-interface-grid" markdown="block">

<div class="u4-interface-card" markdown="block">
<div class="u4-interface-card__title">Rust SDK</div>
<div class="u4-interface-card__desc">Tagged messaging &amp; one-sided RMA.</div>
<div class="u4-interface-card__links" markdown="span">[Round-trip](sdk/round-trip.md) · [Crates](crates/README.md)</div>
</div>

<div class="u4-interface-card" markdown="block">
<div class="u4-interface-card__title">MPI &amp; libfabric</div>
<div class="u4-interface-card__desc">Drop-in <code>usb4</code> libfabric provider.</div>
<div class="u4-interface-card__links" markdown="span">[Load provider](docs/MPI.md)</div>
</div>

<div class="u4-interface-card" markdown="block">
<div class="u4-interface-card__title">GPU inference</div>
<div class="u4-interface-card__desc">NCCL/RCCL &amp; RPC launchers.</div>
<div class="u4-interface-card__links" markdown="span">[vLLM](adapters/vllm/README.md) · [SGLang](adapters/sglang/README.md) · [llama.cpp](adapters/llama-rpc/README.md)</div>
</div>

</div>

## Measured performance

<!-- measured performance -->
