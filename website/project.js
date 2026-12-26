(() => {
  const BENCH_DATA = {
    duplex: {
      badge: "4.7× vs 10 GbE",
      note: "16 MiB combined full-duplex goodput (v0.1.0, three-trial medians; higher is better).",
      rows: [
        { label: "Dual USB4", value: "76.46 Gbit/s", pct: "100%", tone: "accent", strong: true },
        { label: "Single USB4", value: "42.00 Gbit/s", pct: "54.9%", tone: "titanium", strong: false },
        { label: "10 GbE TCP", value: "16.31 Gbit/s", pct: "21.3%", tone: "muted", strong: false },
      ],
    },
    oneway: {
      badge: "4.3× read",
      note: "16 MiB one-way goodput, write / read (v0.1.0; higher is better).",
      rows: [
        { label: "Dual USB4", value: "38.44 / 40.65 Gbit/s", pct: "100%", tone: "accent", strong: true },
        { label: "Single USB4", value: "20.94 / 21.96 Gbit/s", pct: "54.0%", tone: "titanium", strong: false },
        { label: "10 GbE TCP", value: "9.37 Gbit/s", pct: "23.1%", tone: "muted", strong: false },
      ],
    },
    latency: {
      badge: "5.8× lower",
      note: "64 B ping-pong half-RTT p50 (v0.1.0; lower is better).",
      rows: [
        { label: "Single USB4", value: "6.0–6.7 µs", pct: "18.2%", tone: "accent", strong: true },
        { label: "Dual USB4", value: "6.69 µs", pct: "19.2%", tone: "titanium", strong: false },
        { label: "10 GbE TCP", value: "34.90 µs", pct: "100%", tone: "muted", strong: false },
      ],
    },
    allreduce: {
      badge: "4.2× faster",
      note: "1 MiB host f32 SUM AllReduce p50 (v0.1.0; lower is better).",
      rows: [
        { label: "Dual USB4", value: "299.1 µs", pct: "23.5%", tone: "accent", strong: true },
        { label: "Single USB4", value: "460.3 µs", pct: "36.2%", tone: "titanium", strong: false },
        { label: "10 GbE TCP", value: "1,270.5 µs", pct: "100%", tone: "muted", strong: false },
      ],
    },
  };

  const INSTALL_DATA = {
    sdk: "cargo add usb4-rdma",
    cli: "cargo install usb4-rdma-ctl --version 0.1.3 --locked",
    emulation: [
      'mkdir -m 700 -p demo-run',
      'usb4-rdmad --emulated-dir "$PWD/demo-run/links" -s "$PWD/demo-run/n0.sock" &',
      'usb4-rdmad -n 1 --emulated-dir "$PWD/demo-run/links" -s "$PWD/demo-run/n1.sock" &',
      'USB4_RDMA_SOCKET="$PWD/demo-run/n0.sock" usb4-rdma-ctl monitor --links',
    ].join("\n"),
    dubu: "dubu -s cluster.transport=usb4-rdma serve model.gguf",
  };

  function bindBench(panel) {
    if (panel.dataset.u4Bound === "true") return;
    panel.dataset.u4Bound = "true";

    const buttons = panel.querySelectorAll("[data-u4-metric]");
    const badge = panel.querySelector("[data-u4-badge]");
    const note = panel.querySelector("[data-u4-note]");
    const rowsContainer = panel.querySelector("[data-u4-rows]");
    if (!badge || !rowsContainer) return;

    function select(key) {
      const entry = BENCH_DATA[key];
      if (!entry) return;
      buttons.forEach((btn) => {
        btn.setAttribute("aria-selected", btn.dataset.u4Metric === key ? "true" : "false");
      });
      badge.textContent = entry.badge;
      if (note) note.textContent = entry.note;

      const rowEls = rowsContainer.querySelectorAll(".u4-bar-row");
      entry.rows.forEach((item, idx) => {
        const el = rowEls[idx];
        if (!el) return;
        const nameEl = el.querySelector("[data-u4-label]");
        const valEl = el.querySelector("[data-u4-value]");
        const fillEl = el.querySelector(".u4-bar-fill");
        if (nameEl) {
          nameEl.textContent = "";
          if (item.strong) {
            const s = document.createElement("strong");
            s.textContent = item.label;
            nameEl.appendChild(s);
          } else {
            nameEl.textContent = item.label;
          }
        }
        if (valEl) valEl.textContent = item.value;
        if (fillEl) {
          fillEl.className = `u4-bar-fill u4-bar-fill--${item.tone}`;
          fillEl.style.setProperty("--pct", item.pct);
        }
      });
    }

    buttons.forEach((btn) => {
      btn.addEventListener("click", () => select(btn.dataset.u4Metric));
    });
  }

  function bindInstall(panel) {
    if (panel.dataset.u4Bound === "true") return;
    panel.dataset.u4Bound = "true";

    const buttons = panel.querySelectorAll("[data-u4-tab]");
    const code = panel.querySelector("[data-u4-code]");
    const copyBtn = panel.querySelector("[data-u4-copy]");
    if (!code) return;

    let current = "sdk";
    let timer = null;

    buttons.forEach((btn) => {
      btn.addEventListener("click", () => {
        const key = btn.dataset.u4Tab;
        if (!(key in INSTALL_DATA)) return;
        current = key;
        buttons.forEach((b) => {
          b.setAttribute("aria-selected", b.dataset.u4Tab === key ? "true" : "false");
        });
        code.textContent = INSTALL_DATA[key];
      });
    });

    if (copyBtn) {
      copyBtn.addEventListener("click", async () => {
        const text = INSTALL_DATA[current] || code.textContent || "";
        try {
          await navigator.clipboard.writeText(text);
          copyBtn.textContent = "Copied";
          copyBtn.dataset.copied = "true";
        } catch {
          copyBtn.textContent = "Select text";
        }
        clearTimeout(timer);
        timer = setTimeout(() => {
          copyBtn.textContent = "Copy";
          delete copyBtn.dataset.copied;
        }, 1600);
      });
    }
  }

  function initUsb4Interactive() {
    document.querySelectorAll("[data-u4-bench]").forEach(bindBench);
    document.querySelectorAll("[data-u4-install]").forEach(bindInstall);
  }

  if (typeof document$ !== "undefined" && document$ && typeof document$.subscribe === "function") {
    document$.subscribe(initUsb4Interactive);
  } else if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initUsb4Interactive);
  } else {
    initUsb4Interactive();
  }
})();
