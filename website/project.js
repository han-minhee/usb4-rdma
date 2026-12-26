(() => {
  const BENCH_DATA = {
    duplex: {
      badge: "4.7× vs 10 GbE",
      note: "Relative to 10 GbE TCP on matched v0.1.0 runs (higher is better).",
      rows: [
        { label: "Dual USB4", value: "4.7×", pct: "100%", tone: "accent", strong: true },
        { label: "Single USB4", value: "2.6×", pct: "55%", tone: "titanium", strong: false },
        { label: "10 GbE TCP", value: "1.0× baseline", pct: "21%", tone: "muted", strong: false },
      ],
    },
    oneway: {
      badge: "4.3× vs 10 GbE",
      note: "One-way read throughput relative to 10 GbE TCP (higher is better).",
      rows: [
        { label: "Dual USB4", value: "4.3×", pct: "100%", tone: "accent", strong: true },
        { label: "Single USB4", value: "2.3×", pct: "54%", tone: "titanium", strong: false },
        { label: "10 GbE TCP", value: "1.0× baseline", pct: "23%", tone: "muted", strong: false },
      ],
    },
    latency: {
      badge: "5.8× lower RTT",
      note: "Small-message half-RTT relative to 10 GbE TCP (shorter bar is lower latency).",
      rows: [
        { label: "Single USB4", value: "5.8× lower", pct: "18%", tone: "accent", strong: true },
        { label: "Dual USB4", value: "5.2× lower", pct: "19%", tone: "titanium", strong: false },
        { label: "10 GbE TCP", value: "1.0× baseline", pct: "100%", tone: "muted", strong: false },
      ],
    },
    allreduce: {
      badge: "4.2× faster",
      note: "Host f32 AllReduce relative to 10 GbE TCP (shorter bar is faster).",
      rows: [
        { label: "Dual USB4", value: "4.2× faster", pct: "24%", tone: "accent", strong: true },
        { label: "Single USB4", value: "2.8× faster", pct: "36%", tone: "titanium", strong: false },
        { label: "10 GbE TCP", value: "1.0× baseline", pct: "100%", tone: "muted", strong: false },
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
