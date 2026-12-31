// Source-local workspace. Existing QC and production handlers retain their IDs.
export function initSourceWorkspace() {
  const root = document.getElementById("source-workspace");
  if (!root || root.dataset.layoutBound === "1") return;
  root.dataset.layoutBound = "1";
  const grid = document.getElementById("source-workspace-grid");
  const divider = document.getElementById("source-divider");
  const left = document.getElementById("source_left-rov-col");
  const right = document.getElementById("source_right-rov-col");
  const wide = window.matchMedia("(min-width: 1200px)");
  const key = "seisweblog:source-workspace-left";
  let width = 33.333;
  try { const saved = Number(localStorage.getItem(key)); if (saved >= 25 && saved <= 70) width = saved; } catch (_) {}

  function limits() {
    const available = Math.max(grid.clientWidth - 12, 1);
    const min = Math.min(45, Math.max(25, 100 * 310 / available));
    const max = Math.max(min, Math.min(70, 100 - 100 * 440 / available));
    return [min, max];
  }
  function applyWidth(value, save = false) {
    const [min, max] = limits();
    width = Math.max(min, Math.min(max, value));
    // Percentage of available columns, not including the separator.
    root.style.setProperty("--source-left-width", "calc(" + width + "% - " + (12 * width / 100) + "px)");
    divider.setAttribute("aria-valuemin", String(Math.round(min)));
    divider.setAttribute("aria-valuemax", String(Math.round(max)));
    divider.setAttribute("aria-valuenow", String(Math.round(width)));
    if (save) { try { localStorage.setItem(key, String(width)); } catch (_) {} }
  }
  function fitHeight() {
    if (!wide.matches) {
      root.style.removeProperty("--source-pane-height");
      return;
    }
    const top = grid.getBoundingClientRect().top;
    root.style.setProperty("--source-pane-height", Math.max(380, Math.floor(window.innerHeight - top - 12)) + "px");
    if (root.dataset.layout === "split") applyWidth(width);
  }
  let resizeFrame = 0;
  function refreshPlots() {
    cancelAnimationFrame(resizeFrame);
    resizeFrame = requestAnimationFrame(() => requestAnimationFrame(() => {
      window.dispatchEvent(new Event("resize"));
      if (right.getClientRects().length) {
        right.querySelectorAll(".js-plotly-plot").forEach(plot => {
          if (plot.getClientRects().length && window.Plotly?.Plots?.resize) {
            Promise.resolve(window.Plotly.Plots.resize(plot)).catch(() => {});
          }
        });
      }
    }));
  }
  const panes = {
    data: ["source_toggle-left-rov-btn", "source_left-rov-toggle-icon", "production data"],
    qc: ["source_toggle-right-rov-btn", "source_right-rov-toggle-icon", "quality control"]
  };
  function setLayout(layout) {
    root.dataset.layout = layout;
    for (const [name, [buttonId, iconId, label]] of Object.entries(panes)) {
      const button = document.getElementById(buttonId);
      const icon = document.getElementById(iconId);
      const expanded = layout === name;
      const title = expanded ? "Restore split layout" : "Expand " + label;
      button.setAttribute("aria-pressed", String(expanded));
      button.setAttribute("aria-label", title);
      button.title = title;
      icon.classList.toggle("fa-expand", !expanded);
      icon.classList.toggle("fa-compress", expanded);
    }
    fitHeight();
    refreshPlots();
  }
  for (const [name, [buttonId]] of Object.entries(panes)) {
    document.getElementById(buttonId).addEventListener("click", () => setLayout(root.dataset.layout === name ? "split" : name));
  }
  const collapse = document.getElementById("source-production-toggle");
  const productionScroll = document.getElementById("source-production-scroll");
  collapse.addEventListener("click", () => {
    const closed = !productionScroll.hidden;
    productionScroll.hidden = closed;
    collapse.setAttribute("aria-expanded", String(!closed));
    collapse.title = closed ? "Expand production" : "Collapse production";
    collapse.setAttribute("aria-label", collapse.title);
    collapse.querySelector("i").classList.toggle("fa-minus", !closed);
    collapse.querySelector("i").classList.toggle("fa-plus", closed);
  });

  let dragging = null;
  divider.addEventListener("pointerdown", event => {
    if (!wide.matches || root.dataset.layout !== "split" || event.button !== 0) return;
    event.preventDefault();
    dragging = event.pointerId;
    divider.setPointerCapture(dragging);
    root.classList.add("is-resizing");
    divider.classList.add("is-dragging");
  });
  divider.addEventListener("pointermove", event => {
    if (event.pointerId !== dragging) return;
    const rect = grid.getBoundingClientRect();
    applyWidth(100 * (event.clientX - rect.left - 6) / Math.max(1, rect.width - 12));
  });
  function stopDrag(event) {
    if (dragging !== event.pointerId) return;
    dragging = null;
    root.classList.remove("is-resizing");
    divider.classList.remove("is-dragging");
    applyWidth(width, true);
    refreshPlots();
  }
  for (const name of ["pointerup", "pointercancel", "lostpointercapture"]) divider.addEventListener(name, stopDrag);
  divider.addEventListener("dblclick", () => { applyWidth(33.333, true); refreshPlots(); });
  divider.addEventListener("keydown", event => {
    const step = event.shiftKey ? 1 : 3;
    const [min,max] = limits();
    const next = { ArrowLeft: width-step, ArrowRight: width+step, Home:min, End:max }[event.key];
    if (next === undefined) return;
    event.preventDefault();
    applyWidth(next, true);
    refreshPlots();
  });
  window.addEventListener("resize", fitHeight);
  wide.addEventListener("change", fitHeight);
  if (typeof ResizeObserver !== "undefined") {
    new ResizeObserver(fitHeight).observe(root.querySelector(".swl-source-header"));
  }
  root.addEventListener("shown.bs.tab", refreshPlots);
  setLayout("split");

  // Keep production totals and the existing vessel/purpose summary synchronized
  // after row replacements/deletions, but do not issue requests for simple row sorting.
  const count = document.getElementById("sps-filter-count");
  const checked = document.getElementById("sps-selected-count");
  const line = document.getElementById("source-selected-line");
  const sps = document.getElementById("sps-table-tbody");
  let lastLine = "";
  function updateSps() {
    if (!sps) return;
    const rows = [...sps.querySelectorAll("tr[data-id]")];
    const visible = rows.filter(row => !row.classList.contains("d-none")).length;
    if (count) count.textContent = visible + " / " + rows.length + " rows";
    const n = sps.querySelectorAll("tr:not(.d-none) input.row-check:checked").length;
    if (checked) checked.textContent = String(n);
    document.getElementById("sps-delete-button").disabled = n === 0;
    const selected = sps.querySelector("tr.sps-row-active");
    if (selected) {
      lastLine = selected.dataset.line || "";
      line.textContent = lastLine || "—";
      line.title = selected.dataset.sailline || "";
    } else if (lastLine) {
      lastLine = "";
      line.textContent = "—";
      line.title = "";
      if (typeof window.reloadCurrentSourceLinePlot === "function") window.reloadCurrentSourceLinePlot();
    }
  }
  let timer, currentRequest;
  async function refreshTotals() {
    if (!root.dataset.totalsUrl) return;
    currentRequest?.abort();
    const request = new AbortController();
    currentRequest = request;
    const status = document.getElementById("source-totals-status");
    try {
      const response = await fetch(root.dataset.totalsUrl, {
        credentials: "same-origin", cache:"no-store", signal:request.signal,
        headers: {"X-Requested-With":"XMLHttpRequest"}
      });
      if (!response.ok) throw new Error("HTTP " + response.status);
      const data = await response.json();
      if (!data.ok || !data.totals) throw new Error("Invalid totals");
      if (currentRequest !== request) return;
      root.querySelectorAll("[data-source-total]").forEach(el => {
        const [group, metric] = el.dataset.sourceTotal.split(".");
        el.textContent = Number(data.totals[group]?.[metric] ?? 0).toLocaleString();
      });
      const summary = document.getElementById("shot-stats-container");
      if (summary && typeof data.project_summary === "string") {
        // The lazy radial comparison can change even if the aggregate counts
        // have not. Always invalidate after actual upload/delete row updates.
        summary.innerHTML = data.project_summary;
        summary.dataset.lastSummary = data.project_summary.trim();
        document.dispatchEvent(new CustomEvent("source:statistics-changed"));
      }
      status.textContent = "";
    } catch (error) {
      if (error.name !== "AbortError" && currentRequest === request) status.textContent = "— refresh page to update totals";
    }
  }
  function queueTotals() {
    clearTimeout(timer);
    timer = setTimeout(refreshTotals, 250);
  }
  for (const body of [sps, document.getElementById("shot-summary-tbody"), document.getElementById("mfa-files-tbody")]) {
    if (!body) continue;
    const seen = new WeakSet(body.querySelectorAll("tr"));
    new MutationObserver(records => {
      let changed = false;
      for (const record of records) {
        if (record.type !== "childList" || record.target !== body) continue;
        for (const node of record.addedNodes) {
          if (node.nodeType === 1 && !seen.has(node)) { seen.add(node); changed = true; }
        }
        for (const node of record.removedNodes) {
          if (node.nodeType === 1 && node.parentElement !== body) changed = true;
        }
      }
      if (body === sps) updateSps();
      if (changed && body.id === "shot-summary-tbody") body.dispatchEvent(new CustomEvent("source:rows-updated"));
      if (changed) queueTotals();
    }).observe(body, {childList:true, subtree:true, attributes:true, attributeFilter:["class"]});
  }
  root.addEventListener("change", event => {
    if (event.target.id === "sps-check-all" || event.target.matches("#sps-table input.row-check")) updateSps();
  });
  root.addEventListener("sps:filtered", updateSps);
  const leftTabs = document.getElementById("sourceTab");
  function showTotals() {
    const tab = leftTabs.querySelector(".nav-link.active")?.id;
    const group = tab === "summary-tab" ? "shot" : tab === "mfa-tab" ? "mfa" : "sps";
    const names = {sps:"SPS",shot:"SHOT TABLE",mfa:"MFA"};
    root.querySelectorAll("[data-source-kpi]").forEach(el => el.classList.toggle("d-none", el.dataset.sourceKpi !== group));
    document.getElementById("source-totals-heading").textContent = names[group] + " · Project totals";
  }
  leftTabs.addEventListener("shown.bs.tab", () => { showTotals(); updateSps(); });
  showTotals();
  updateSps();
}

// Use the existing advanced sorter for both header clicks and the Sort modal.
// This keeps the two interfaces, persisted preferences and Ajax refreshes in sync.
export function initSourceSortControls() {
  const modal = document.getElementById("spsSortModal");
  const sorter = window.spsTableSort;
  if (!modal || !sorter) return;
  const keys = [1,2,3,4].map(i => document.getElementById("spss-key-" + i));
  const dirs = [1,2,3,4].map(i => document.getElementById("spss-dir-" + i));
  const options = new Map([...keys[0].options].map(option => [option.value.toLowerCase(), option.textContent]));
  
  for (const header of document.querySelectorAll("#sps-table-thead th[data-sort-key]")) {
    options.set(header.dataset.sortKey.toLowerCase(), header.textContent.trim());
  }
  for (const select of keys) {
    select.replaceChildren(...[...options].map(([key,label]) => new Option(label,key)));
  }
  modal.addEventListener("show.bs.modal", () => {
    const stack = sorter.getState();
    keys.forEach((select,i) => {
      const key = stack[i]?.key || "";
      if (key && ![...select.options].some(option => option.value === key)) select.add(new Option(key,key));
      select.value = key;
      dirs[i].value = stack[i]?.dir || "asc";
    });
  });
  document.getElementById("spss-apply").addEventListener("click", () => {
    const stack = [];
    keys.forEach((select,i) => {
      if (select.value && !stack.some(item => item.key === select.value)) stack.push({key:select.value,dir:dirs[i].value});
    });
    sorter.set(stack);
  });
  document.getElementById("spss-reset").addEventListener("click", () => {
    sorter.clear();
    keys.forEach((select,i) => { select.value = ""; dirs[i].value = "asc"; });
  });
}
