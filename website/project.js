// Delegate across Material's instant page transitions.
document.addEventListener("click", async (event) => {
  const button = event.target.closest("button");
  if (!button) return;
  if (button.matches(".sculpture")) {
    button.setAttribute("aria-pressed", String(button.getAttribute("aria-pressed") !== "true"));
    return;
  }

  const panel = button.closest("#install");
  if (!panel) return;
  const code = panel.querySelector(".install-code");
  const copy = panel.querySelector(".install-copy-btn");
  if (!code || !copy) return;
  const label = copy.querySelector("span");
  const reset = () => {
    copy.classList.remove("is-copied");
    label.textContent = "Copy";
  };
  clearTimeout(copy.timeout);
  reset();
  if (button.dataset.command) {
    panel.querySelectorAll("[data-command]").forEach((item) => {
      item.setAttribute("aria-pressed", String(item === button));
    });
    code.textContent = button.dataset.command;
  } else if (button === copy) {
    try {
      await navigator.clipboard.writeText(code.textContent);
      label.textContent = "Copied";
      copy.classList.add("is-copied");
    } catch {
      window.getSelection()?.selectAllChildren(code);
      label.textContent = "Selected";
    }
    copy.timeout = setTimeout(reset, 1600);
  }
});
