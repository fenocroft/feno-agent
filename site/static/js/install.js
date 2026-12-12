const install = document.querySelector("[data-install]");

if (install) {
  const list = install.querySelector("[data-tabs]");
  const tabs = [...list.querySelectorAll("button")];
  const panels = tabs.map(tab => document.getElementById(tab.dataset.target));

  function select(index, focus = false) {
    tabs.forEach((tab, i) => {
      tab.setAttribute("aria-selected", String(i === index));
      tab.tabIndex = i === index ? 0 : -1;
      panels[i].hidden = i !== index;
    });
    if (focus) tabs[index].focus();
  }

  list.setAttribute("role", "tablist");
  tabs.forEach((tab, index) => {
    tab.setAttribute("role", "tab");
    tab.setAttribute("aria-controls", panels[index].id);
    panels[index].setAttribute("role", "tabpanel");
    panels[index].setAttribute("aria-labelledby", tab.id);
    tab.addEventListener("click", () => select(index));
    tab.addEventListener("keydown", event => {
      const target = {
        ArrowRight: (index + 1) % tabs.length,
        ArrowLeft: (index - 1 + tabs.length) % tabs.length,
        Home: 0,
        End: tabs.length - 1,
      }[event.key];
      if (target === undefined) return;
      event.preventDefault();
      select(target, true);
    });
  });
  select(0);
  list.hidden = false;
}

if (navigator.clipboard) {
  const copyIcon = '<rect x="8" y="8" width="12" height="12" rx="2"/><path d="M16 8V6a2 2 0 0 0-2-2H6a2 2 0 0 0-2 2v8a2 2 0 0 0 2 2h2"/>';
  const checkIcon = '<path d="m5 12 4 4L19 6"/>';
  const errorIcon = '<path d="m6 6 12 12M18 6 6 18"/>';

  document.querySelectorAll("[data-panel] pre").forEach(block => {
    const commands = block.textContent.trim();
    const frame = document.createElement("div");
    frame.className = "code-block";
    frame.classList.toggle("single-line", !commands.includes("\n"));
    const button = document.createElement("button");
    button.className = "copy";
    button.type = "button";

    function showIcon(icon, label) {
      button.innerHTML = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75"
        stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${icon}</svg>`;
      button.setAttribute("aria-label", label);
      button.title = label;
    }

    let reset;
    showIcon(copyIcon, "Copy commands");
    button.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(commands);
        showIcon(checkIcon, "Copied");
      } catch {
        showIcon(errorIcon, "Copy unavailable");
      }
      clearTimeout(reset);
      reset = setTimeout(() => showIcon(copyIcon, "Copy commands"), 1800);
    });
    block.before(frame);
    frame.append(block, button);
  });
}
