// Source-local layout. Does not modify shared ROV or core navigation.
export function initSourceWorkspace() {
  const root = document.getElementById("source-workspace");
  if (!root || root.dataset.layoutBound === "1") return;
  root.dataset.layoutBound = "1";

  const controls = [...root.querySelectorAll("[data-source-layout]")];
  const panes = {
    data: {
      button: document.getElementById("source_toggle-left-rov-btn"),
      icon: document.getElementById("source_left-rov-toggle-icon"),
      label: "production data",
    },
    qc: {
      button: document.getElementById("source_toggle-right-rov-btn"),
      icon: document.getElementById("source_right-rov-toggle-icon"),
      label: "quality control",
    }
  };

  function refreshPlots() {
    // Give the browser a frame to resolve the new grid dimensions before resizing.
    requestAnimationFrame(() => requestAnimationFrame(() => {
      window.dispatchEvent(new Event("resize"));
      const panel = document.getElementById("source_right-rov-col");
      if (!panel || !panel.getClientRects().length) return;
      const plot = document.getElementById("source-bathy-plotly");
      if (plot?.classList.contains("js-plotly-plot") && plot.getClientRects().length) {
        Promise.resolve(window.Plotly?.Plots?.resize(plot)).catch(() => {});
      }
    }));
  }

  function setLayout(layout) {
    if (!["split", "data", "qc"].includes(layout)) return;
    root.dataset.layout = layout;
    for (const control of controls) {
      control.setAttribute("aria-pressed", String(control.dataset.sourceLayout === layout));
    }
    for (const [key, pane] of Object.entries(panes)) {
      const expanded = layout === key;
      const label = expanded ? "Restore split layout" : "Expand " + pane.label;
      pane.button?.setAttribute("aria-pressed", String(expanded));
      pane.button?.setAttribute("aria-label", label);
      if (pane.button) pane.button.title = label;
      pane.icon?.classList.toggle("fa-expand", !expanded);
      pane.icon?.classList.toggle("fa-compress", expanded);
    }
    refreshPlots();
  }

  for (const control of controls) {
    control.addEventListener("click", () => setLayout(control.dataset.sourceLayout));
  }
  for (const [key, pane] of Object.entries(panes)) {
    pane.button?.addEventListener("click", () => setLayout(root.dataset.layout === key ? "split" : key));
  }
  // Keep the compact row counter in sync after upload, deletion, sorting and filtering.
  const tableBody = document.getElementById("sps-table-tbody");
  const count = document.getElementById("sps-filter-count");
  if (tableBody && count) {
    const updateCount = () => {
      const rows = [...tableBody.querySelectorAll("tr[data-id]")];
      const visible = rows.filter(row => !row.classList.contains("d-none")).length;
      count.textContent = visible + " / " + rows.length + " rows";
    };
    new MutationObserver(updateCount).observe(tableBody, {
      childList: true, subtree: true, attributes: true, attributeFilter: ["class"]
    });
    updateCount();
  }
  setLayout("split");
}
