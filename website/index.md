---
hide:
  - toc
---

<div class="usb4-hero" markdown="block">

<p class="usb4-hero__eyebrow">Userspace RDMA · v0.1.3 · MIT</p>

# RDMA over USB4

Connect two or more hosts directly over USB4 or Thunderbolt cables. One daemon per host owns the endpoints and stripes traffic across links with tagged messages, registered memory, and one-sided reads and writes.

<div class="usb4-hero__actions" markdown="span">
[Try the local quickstart](docs/QUICKSTART.md#local-emulation){ .md-button .md-button--primary }
[Read the architecture](docs/ARCHITECTURE.md){ .md-button }
</div>

</div>

<div class="usb4-stats">
  <div class="usb4-stat">
    <div class="usb4-stat__value">76.46 Gbit/s</div>
    <div class="usb4-stat__label">16 MiB combined full-duplex goodput</div>
    <div class="usb4-stat__meta">Dual USB4 · 3-trial median</div>
  </div>
  <div class="usb4-stat">
    <div class="usb4-stat__value">6.0 µs</div>
    <div class="usb4-stat__label">64 B ping-pong half-RTT (p50)</div>
    <div class="usb4-stat__meta">Single USB4 · v0.1.0</div>
  </div>
  <div class="usb4-stat">
    <div class="usb4-stat__value">299.1 µs</div>
    <div class="usb4-stat__label">1 MiB host f32 SUM AllReduce (p50)</div>
    <div class="usb4-stat__meta">Dual USB4 · 4.2× vs 10 GbE</div>
  </div>
</div>

## Install v0.1.3

<div class="usb4-install-grid" markdown="block">

<div class="usb4-install-card" markdown="block">
<div class="usb4-install-card__title">Rust SDK</div>
<div class="usb4-install-card__desc">Embed tagged messaging and one-sided RMA in your crate.</div>

```sh
cargo add usb4-rdma
```
</div>

<div class="usb4-install-card" markdown="block">
<div class="usb4-install-card__title">CLI &amp; Daemon</div>
<div class="usb4-install-card__desc">Requires Rust 1.100 or later and a C toolchain.</div>

```sh
cargo install usb4-rdma-ctl --version 0.1.3 --locked
```
</div>

</div>

[SDK on crates.io](https://crates.io/crates/usb4-rdma/0.1.3)
[SDK API on docs.rs](https://docs.rs/usb4-rdma/0.1.3/usb4_rdma/)
[CLI on crates.io](https://crates.io/crates/usb4-rdma-ctl/0.1.3)
[Linux bundle](docs/RELEASE.md#install-the-linux-bundle)
{ .link-row }

<figure class="usb4-figure" markdown="block">

![Applications use local IPC to reach each daemon. The daemons communicate over one or more USB4 cables.](docs/usb4-rdma-topology.svg){ .architecture }

<figcaption>Applications talk to their local <code>usb4-rdmad</code> daemon over IPC; daemons stripe traffic across one or more USB4 cables.</figcaption>
</figure>

## Choose an interface

<div class="usb4-interface-grid" markdown="block">

<div class="usb4-interface-card" markdown="block">
<div class="usb4-interface-card__title">Rust client</div>
<div class="usb4-interface-card__desc">Tagged messages, registered memory regions, and one-sided reads/writes.</div>
<div class="usb4-interface-card__links" markdown="span">[Run the round-trip example](sdk/round-trip.md) · [Crates](crates/README.md)</div>
</div>

<div class="usb4-interface-card" markdown="block">
<div class="usb4-interface-card__title">MPI &amp; libfabric</div>
<div class="usb4-interface-card__desc">Host messaging and RMA through the <code>usb4</code> libfabric provider.</div>
<div class="usb4-interface-card__links" markdown="span">[Load the provider](docs/MPI.md)</div>
</div>

<div class="usb4-interface-card" markdown="block">
<div class="usb4-interface-card__title">GPU inference</div>
<div class="usb4-interface-card__desc">NCCL/RCCL collectives and RPC launchers for distributed serving.</div>
<div class="usb4-interface-card__links" markdown="span">[vLLM](adapters/vllm/README.md) · [SGLang](adapters/sglang/README.md) · [llama.cpp](adapters/llama-rpc/README.md)</div>
</div>

</div>

## Measured performance

<!-- measured performance -->
