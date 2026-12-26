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
<svg viewBox="0 0 480 420" aria-hidden="true">
  <g class="float">
    <path class="links" d="M156 202H324 M156 218H324"/>
    <path class="signal" d="M156 202H324"/>
    <path class="signal" d="M324 218H156"/>
    <g transform="translate(106 210)">
      <path fill="#3f3f46" d="M-72 8 0 44V68L-72 32Z"/>
      <path fill="#18181b" d="M0 44 72 8V32L0 68Z"/>
      <path fill="#bf6087" d="M-72 -8 0 28V44L-72 8Z"/>
      <path fill="#9b3e64" d="M0 28 72 -8V8L0 44Z"/>
      <path fill="#d4d4d8" d="M-72 -32 0 4V28L-72 -8Z"/>
      <path fill="#71717a" d="M0 4 72 -32V-8L0 28Z"/>
      <path fill="#f4f4f5" d="M-72 -32 0 -68 72 -32 0 4Z"/>
      <path class="edge" d="M-72 -32 0 -68 72 -32V32L0 68 -72 32Z"/>
    </g>
    <g transform="translate(374 210)">
      <path fill="#3f3f46" d="M-72 8 0 44V68L-72 32Z"/>
      <path fill="#18181b" d="M0 44 72 8V32L0 68Z"/>
      <path fill="#bf6087" d="M-72 -8 0 28V44L-72 8Z"/>
      <path fill="#9b3e64" d="M0 28 72 -8V8L0 44Z"/>
      <path fill="#d4d4d8" d="M-72 -32 0 4V28L-72 -8Z"/>
      <path fill="#71717a" d="M0 4 72 -32V-8L0 28Z"/>
      <path fill="#f4f4f5" d="M-72 -32 0 -68 72 -32 0 4Z"/>
      <path class="edge" d="M-72 -32 0 -68 72 -32V32L0 68 -72 32Z"/>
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

[**4.7×** the full-duplex throughput of 10 GbE TCP with dual USB4 · v0.1.0 ↗](benchmarks/README.md#host-rdma-and-10-gbe-tcp)
{ .measurement }
