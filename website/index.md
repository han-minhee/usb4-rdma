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
<svg xmlns:xlink="http://www.w3.org/1999/xlink" viewBox="0 0 540 500" aria-hidden="true">
  <defs>
    <linearGradient id="lid" x2=".65" y2="1">
      <stop stop-color="#fff"/><stop offset=".5" stop-color="#e1e2e6"/>
      <stop offset=".82" stop-color="#c6c7ce"/><stop offset="1" stop-color="#eeeef2"/>
    </linearGradient>
    <linearGradient id="alloy">
      <stop stop-color="#898991"/><stop offset=".08" stop-color="#e2e4e9"/>
      <stop offset=".34" stop-color="#acaeb6"/><stop offset=".48" stop-color="#fafafa"/>
      <stop offset=".55" stop-color="#878791"/><stop offset=".69" stop-color="#656570"/>
      <stop offset=".96" stop-color="#aaaab2"/><stop offset="1" stop-color="#72737e"/>
    </linearGradient>
    <linearGradient id="cable" x2=".32" y2="1">
      <stop stop-color="#8a284c"/><stop offset=".45" stop-color="#df6d9c"/>
      <stop offset="1" stop-color="#9c2352"/>
    </linearGradient>
    <radialGradient id="shadow">
      <stop stop-color="#161221" stop-opacity=".48"/><stop offset="1" stop-color="#161221" stop-opacity="0"/>
    </radialGradient>
    <g id="machine">
      <path fill="#36363e" d="M-92 58 0 107 92 58V69L8 111Q0 115 -8 111L-92 69Z"/>
      <path fill="url(#alloy)" d="M-116 0V44Q-116 51 -104 57L-18 100Q0 109 18 100L104 57Q116 51 116 44V0Z"/>
      <path fill="url(#lid)" stroke="#fff" stroke-width="1.5" d="M-104 -10 -18 -53Q0 -62 18 -53L104 -10Q128 2 104 14L18 57Q0 66 -18 57L-104 14Q-128 2 -104 -10Z"/>
      <path fill="#888995" d="M-13 -19 21 -19 4 -4 24 -4 -16 21 -4 4 -25 4Z"/>
      <g transform="translate(-91 44) skewY(26.565)">
        <rect width="21" height="4" rx="2" fill="#752341"/>
        <rect class="led" x="1" y=".5" width="19" height="3" rx="1.5" fill="#ff93bb"/>
        <path d="M38 1H71" stroke="#4b4b53" stroke-width="13" stroke-dasharray="2 3"/>
      </g>
      <g transform="translate(36 63) skewY(-26.565)" fill="#27242c" stroke="#bbbcc3">
        <rect width="24" height="12" rx="6"/><rect x="38" width="24" height="12" rx="6"/>
      </g>
    </g>
    <path id="lane1" pathLength="100" d="M217 182 C285 149 347 136 386 158 S446 234 395 295"/>
    <path id="lane2" pathLength="100" d="M179 201 C240 171 312 160 350 183 S404 254 358 315"/>
    <g id="leads">
      <use xlink:href="#lane1"/><use xlink:href="#lane2"/>
    </g>
  </defs>
  <ellipse cx="131" cy="215" rx="135" ry="52" fill="url(#shadow)"/>
  <ellipse cx="403" cy="411" rx="135" ry="52" fill="url(#shadow)"/>
  <g class="float">
    <use xlink:href="#machine" x="131" y="138"/>
    <g fill="none" stroke-linecap="round">
      <use xlink:href="#leads" stroke="#651d3a" stroke-width="12"/>
      <use xlink:href="#leads" y="-1.5" stroke="url(#cable)" stroke-width="10"/>
      <use xlink:href="#leads" y="-4" stroke="#ffa7c5" stroke-opacity=".7" stroke-width="2"/>
      <g class="signals" stroke="#ffe2f0" stroke-width="4">
        <use xlink:href="#lane1"/><use xlink:href="#lane2"/>
      </g>
      <path d="M217 182l14 -7M179 201l14 -7" stroke="#40404a" stroke-width="14"/>
    </g>
    <use xlink:href="#machine" x="403" y="334"/>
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
