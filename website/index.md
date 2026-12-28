---
hide:
  - navigation
  - toc
---

<div class="hero" markdown="block">

<div class="intro" markdown="block">

# RDMA over<br>USB4<span>.</span> { #rdma-over-usb4 }

Connect machines directly with USB4 cables.

<div class="actions" markdown="span">
[Quickstart <span aria-hidden="true">→</span>](docs/QUICKSTART.md)
[Documentation <span aria-hidden="true">→</span>](crates/README.md)
</div>

</div>

<div class="machine-art">
<button type="button" class="sculpture" aria-pressed="false" aria-label="Activate dual USB4 links">
<svg viewBox="0 0 480 260" aria-hidden="true">
  <g class="float">
    <path class="links" d="M180 114H300 M180 154H300"/>
    <path class="signal" d="M180 114H300"/>
    <path class="signal" d="M300 154H180"/>
    <text class="lane-tag" x="240" y="96" text-anchor="middle">2 × 40G USB4</text>
    <text class="lane-sub" x="240" y="180" text-anchor="middle">RDMA</text>

    <g>
      <rect class="host-box" x="20" y="34" width="152" height="192" rx="14"/>
      <text class="host-title" x="96" y="62" text-anchor="middle">HOST A</text>
      <rect class="host-slot" x="38" y="78" width="116" height="44" rx="8"/>
      <text class="host-label" x="96" y="105" text-anchor="middle">App · SDK</text>
      <path class="host-ipc" d="M96 122V148"/>
      <rect class="host-daemon" x="38" y="148" width="116" height="52" rx="8"/>
      <text class="host-mono" x="96" y="179" text-anchor="middle">usb4-rdmad</text>
      <rect class="host-port" x="172" y="107" width="8" height="14" rx="2"/>
      <rect class="host-port" x="172" y="147" width="8" height="14" rx="2"/>
    </g>

    <g>
      <rect class="host-box" x="308" y="34" width="152" height="192" rx="14"/>
      <text class="host-title" x="384" y="62" text-anchor="middle">HOST B</text>
      <rect class="host-slot" x="326" y="78" width="116" height="44" rx="8"/>
      <text class="host-label" x="384" y="105" text-anchor="middle">App · SDK</text>
      <path class="host-ipc" d="M384 122V148"/>
      <rect class="host-daemon" x="326" y="148" width="116" height="52" rx="8"/>
      <text class="host-mono" x="384" y="179" text-anchor="middle">usb4-rdmad</text>
      <rect class="host-port" x="300" y="107" width="8" height="14" rx="2"/>
      <rect class="host-port" x="300" y="147" width="8" height="14" rx="2"/>
    </g>
  </g>
</svg>
</button>
</div>

</div>

<section id="install" aria-label="Install usb4-rdma">
  <div class="install-bar-head">
    <div class="install-os-toggle" role="group" aria-label="Install method">
      <button type="button" class="install-os-btn" aria-pressed="true" data-command="cargo add usb4-rdma">Rust SDK</button>
      <button type="button" class="install-os-btn" aria-pressed="false" data-command="cargo install usb4-rdma-ctl --version 0.1.3 --locked">CLI &amp; daemon</button>
    </div>
    <button type="button" class="install-copy-btn" aria-live="polite">
      <svg width="14" height="14" viewBox="0 0 24 24" stroke="currentColor" fill="none" stroke-width="2" aria-hidden="true">
        <rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/>
      </svg>
      <span>Copy</span>
    </button>
  </div>
  <div class="install-code-row">
    <span class="install-prompt" aria-hidden="true">$</span>
    <code class="install-code">cargo add usb4-rdma</code>
  </div>
</section>

[**4.7×** full-duplex vs 10 GbE · **76.5 Gbit/s** · **6.7 µs** ↗](benchmarks/README.md#host-rdma-and-10-gbe-tcp)
{ .measurement }
