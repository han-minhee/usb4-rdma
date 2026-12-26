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
<svg viewBox="-14 7 156 146" aria-hidden="true">
  <g class="float">
    <g class="nodes">
      <path fill="#f4f4f5" d="M10 74 32 63 54 74 32 85Z"/>
      <path fill="#d4d4d8" d="M10 74 32 85V125L10 114Z"/>
      <path fill="#71717a" d="M32 85 54 74V114L32 125Z"/>
      <path class="edge" d="M10 74 32 63 54 74V114L32 125 10 114Z"/>
    </g>
    <g class="lanes">
      <path fill="#dfa3bc" d="M42 84 84 63 88 65 46 86Z"/>
      <path fill="#9b3e64" d="M46 86 88 65V70L46 91Z"/>
      <path fill="#bf6087" d="M42 84 46 86V91L42 89Z"/>
      <path class="signal" d="M44 85 84 65"/>
      <path fill="#dfa3bc" d="M42 95 84 74 88 76 46 97Z"/>
      <path fill="#9b3e64" d="M46 97 88 76V81L46 102Z"/>
      <path fill="#bf6087" d="M42 95 46 97V102L42 100Z"/>
      <path class="signal" d="M84 76 44 96"/>
    </g>
    <g class="nodes">
      <path fill="#f4f4f5" d="M74 49 96 38 118 49 96 60Z"/>
      <path fill="#3f3f46" d="M74 49 96 60V100L74 89Z"/>
      <path fill="#18181b" d="M96 60 118 49V89L96 100Z"/>
      <path class="edge" d="M74 49 96 38 118 49V89L96 100 74 89Z"/>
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
