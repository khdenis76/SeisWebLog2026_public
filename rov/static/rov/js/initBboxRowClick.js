// initBboxRowClick.js

import { getCSRFToken } from "../../baseproject/js/csrf.js";
import { renderBokehInto } from "../../baseproject/js/renderBokeh.js";

export function initBboxPlotClick() {
  const tbody = document.getElementById("bbox-list-tbody");
  if (!tbody) return;

  let currentController = null;
  let selectedFilePayload = null;
  let loadedPlots = new Set();
  // SWL_BBOX_DEPTH_FILTER_v1
  const loadTokens = new Map();
  let renderId = 0;
  // SWL_BBOX_INS_USBL_TIME_v1
  const insKeys = new Set(["rov1_ins_usbl", "rov2_ins_usbl", "rov_ins_usbl_time"]);
  const scopeForm = document.getElementById("bbox-ins-depth-form");
  const enabled = document.getElementById("bbox-ins-depth-enabled");
  const minDepth = document.getElementById("bbox-ins-min-depth");
  const convention = document.getElementById("bbox-ins-depth-convention");
  const utm = document.getElementById("bbox-ins-utm");
  const status = document.getElementById("bbox-ins-depth-status");
  let qcScope = {depth_filter_enabled:true, min_depth_m:20, depth_convention:"elevation", reject_invalid_utm:true};


  // SWL_BBOX_PITCH_ROLL_v1
  // SWL_BBOX_ATTITUDE_MRU_v1
  const plots = [
  {
    key: "gnss_qc",
    divId: "gnss-qc-plot",
    paneId: "pane-gnss",
    label: "GNSS QC",
  },
  {
    key: "hdop",
    divId: "gnss-hdop-plot",
    paneId: "pane-hdop",
    label: "HDOP / PDOP",
  },
  {
    key: "rov_ins_usbl_time",
    divId: "rov-ins-usbl-time-plot",
    paneId: "pane-rov-ins-usbl-time",
    label: "INS/USBL vs Time",
  },
  {
    key: "rovs_depths",
    divId: "rov-depth-qc-plot",
    paneId: "pane-depths",
    label: "DEPTH",
  },
  {
    key: "vessel_sog",
    divId: "vessel-sog-plot",
    paneId: "pane-sog",
    label: "SOG",
  },
  {
    key: "vessel_cog",
    divId: "vessel-cog-plot",
    paneId: "pane-cog",
    label: "COG",
  },
  {
    key: "pitch_roll",
    divId: "pitch-roll-plot",
    paneId: "pane-pitch-roll",
    label: "PITCH / ROLL / HDG",
  },
  {
    key: "rov1_ins_usbl",
    divId: "rov1-ins-usbl-plot",
    paneId: "pane-rov1-ins-usbl",
    label: "ROV1 INS/USBL",
  },
  {
    key: "rov2_ins_usbl",
    divId: "rov2-ins-usbl-plot",
    paneId: "pane-rov2-ins-usbl",
    label: "ROV2 INS/USBL",
  },
  {
    key: "gnss_delta",
    divId: "gnss-delta-plot",
    paneId: "pane-gnss-delta",
    label: "GNSS ΔE/ΔN",
  },
];

  function getActivePlot() {
    const activePane = document.querySelector("#bboxPlotsTabsContent .tab-pane.active");
    if (!activePane) return plots[0];

    return plots.find((p) => p.paneId === activePane.id) || plots[0];
  }

  function syncScopeVisibility() {
    scopeForm?.classList.toggle("d-none", !insKeys.has(getActivePlot().key));
  }

  function syncDepthInputs() {
    if (minDepth && enabled) {
      minDepth.disabled = !enabled.checked;
      convention.disabled = !enabled.checked;
    }
  }
  enabled?.addEventListener("change", syncDepthInputs);
  syncDepthInputs();
  syncScopeVisibility();

  scopeForm?.addEventListener("submit", event => {
    event.preventDefault();
    if (!scopeForm.reportValidity()) return;
    const next = {
      depth_filter_enabled: enabled.checked,
      min_depth_m: enabled.checked ? Number(minDepth.value) : null,
      depth_convention: convention.value,
      reject_invalid_utm: utm.checked,
    };
    if (next.depth_filter_enabled && (!Number.isFinite(next.min_depth_m) || next.min_depth_m <= 0)) return;
    qcScope = next;
    status.textContent = next.depth_filter_enabled
      ? `Depth ≥ ${next.min_depth_m} m (${next.depth_convention === "elevation" ? "negative elevation" : "positive depth"})`
      : "All depths";
    for (const p of plots) {
      if (!insKeys.has(p.key)) continue;
      // Invalidate only the INS/USBL plots. Ignore stale asynchronous responses.
      loadTokens.delete(p.key);
      loadedPlots.delete(p.key);
      const slot = document.getElementById(p.divId);
      if (slot) slot.textContent = "Open tab to load the updated filter…";
    }
    if (insKeys.has(getActivePlot().key)) loadPlot(getActivePlot());
  });

  function resetPlotSlots() {
    for (const p of plots) {
      const el = document.getElementById(p.divId);
      if (!el) continue;

      const isActive = document.getElementById(p.paneId)?.classList.contains("active");

      el.innerHTML = isActive
        ? `<div class="text-muted p-2">Loading ${p.label}…</div>`
        : `<div class="text-muted p-2">Open tab to load…</div>`;
    }

  }

  async function loadPlot(plot) {
    if (!plot || !selectedFilePayload) return;
    if (loadedPlots.has(plot.key)) return;

    const url = tbody.dataset.plotItemUrl;
    const el = document.getElementById(plot.divId);

    if (!url) {
      console.warn("Missing data-plot-item-url on #bbox-list-tbody");
      return;
    }

    if (!el) return;

    loadedPlots.add(plot.key);
    const token = {};
    loadTokens.set(plot.key, token);
    const isCurrent = () => loadTokens.get(plot.key) === token;

    el.innerHTML = `<div class="text-muted p-2">Loading ${plot.label}…</div>`;

    try {
      const resp = await fetch(url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-CSRFToken": getCSRFToken(),
        },
        body: JSON.stringify({
          ...selectedFilePayload,
          plot_key: plot.key,
          ...(insKeys.has(plot.key) ? qcScope : {}),
        }),
        signal: currentController?.signal,
      });

      const data = await resp.json();
      if (!isCurrent()) return;

      if (!resp.ok || !data.ok) {
        loadedPlots.delete(plot.key);
        el.innerHTML = `
          <div class="text-danger p-2">
            Failed to load ${plot.label}: ${data.error || "Unknown error"}
          </div>
        `;
        console.error(data.error || "Failed to load plot", plot.key);
        return;
      }

      if (!data.item) {
        loadedPlots.delete(plot.key);
        el.innerHTML = `
          <div class="text-danger p-2">
            Server did not return Bokeh item for ${plot.label}.
          </div>
        `;
        console.error("Server did not return json_item", plot.key);
        return;
      }

      el.innerHTML = "";
      // A unique render target protects against an older asynchronous Bokeh embed.
      const host = document.createElement("div");
      host.id = `bbox-plot-render-${++renderId}`;
      host.style.height = ["gnss_qc", "rov_ins_usbl_time", "pitch_roll"].includes(plot.key) ? "auto" : (["hdop", "vessel_sog", "vessel_cog"].includes(plot.key) ? "auto" : (["rov_ins_usbl_time", "hdop"].includes(plot.key) ? "auto" : "100%"));
      host.style.width = "100%";
      el.appendChild(host);
      // SWL_BBOX_GNSS_BLANK_FIX_v1
      // SWL_BBOX_LINKED_STACK_FIX_v1 — await every linked BBOX embed.
      if (["gnss_qc", "hdop", "vessel_sog", "vessel_cog", "rov_ins_usbl_time", "pitch_roll"].includes(plot.key)) {
        // The first tab may be opened before its layout has completed.
        // Await the Bokeh promise directly so errors cannot disappear silently.
        host.style.minHeight = "800px";
        await new Promise(resolve => requestAnimationFrame(resolve));
        if (!isCurrent()) return;
        if (host.getBoundingClientRect().width <= 0) {
          // The operator switched tabs during the request; retry on shown.bs.tab.
          loadedPlots.delete(plot.key);
          el.textContent = "Open " + plot.label + " tab to load…";
          return;
        }
        if (!window.Bokeh?.embed?.embed_item) {
          throw new Error("BokehJS is not loaded. Refresh the page.");
        }
        console.info("BBOX QC: embedding " + plot.key, {pythonBokeh: data.item.version, browserBokeh: window.Bokeh.version});
        await window.Bokeh.embed.embed_item(data.item, host.id);
        if (!isCurrent()) return;
        await new Promise(resolve => requestAnimationFrame(resolve));
        if (!isCurrent()) return;
        if (!host.childElementCount) {
          throw new Error("Bokeh did not insert " + plot.label + " into its render target.");
        }
        host.style.minHeight = "";
      } else {
        renderBokehInto(host.id, data.item);
      }
    } catch (err) {
      if (!isCurrent() || err?.name === "AbortError") return;

      loadedPlots.delete(plot.key);
      console.error("BBOX plot load/render failed:", plot.key, err);
      if (["gnss_qc", "hdop", "vessel_sog", "vessel_cog", "rov_ins_usbl_time", "pitch_roll"].includes(plot.key)) {
        // Show the actual failure instead of an empty panel; allow a retry.
        el.replaceChildren();
        const msg = document.createElement("div");
        msg.className = "text-danger p-2";
        msg.textContent = plot.label + " failed: " + (err?.message || String(err));
        const retry = document.createElement("button");
        retry.type = "button";
        retry.className = "btn btn-sm btn-outline-primary ms-2";
        retry.textContent = "Retry " + plot.label;
        retry.addEventListener("click", () => loadPlot(plot));
        el.append(msg, retry);
      } else {
        el.innerHTML = `
          <div class="text-danger p-2">
            Error loading ${plot.label}.
          </div>
        `;
      }
    }
  }

  tbody.addEventListener("click", (e) => {
    if (e.target.closest(".bbox-file-checkbox")) return;

    const tr = e.target.closest("tr[data-file-id][data-file-name]");
    if (!tr) return;

    const fileId = tr.dataset.fileId;
    const fileName = tr.dataset.fileName;

    tbody
      .querySelectorAll("tr.table-active")
      .forEach((r) => r.classList.remove("table-active"));

    tr.classList.add("table-active");

    if (currentController) currentController.abort();
    currentController = new AbortController();

    loadedPlots = new Set();
    loadTokens.clear();

    selectedFilePayload = {
      file_id: fileId ? Number(fileId) : null,
      file_name: fileName || null,
    };

    resetPlotSlots();

    loadPlot(getActivePlot());
  });

  document.querySelectorAll('#bboxPlotsTabs button[data-bs-toggle="tab"]').forEach((btn) => {
    btn.addEventListener("shown.bs.tab", (e) => {
      syncScopeVisibility();
      if (!selectedFilePayload) return;

      const targetPaneId = (e.target.dataset.bsTarget || "").replace("#", "");
      const plot = plots.find((p) => p.paneId === targetPaneId);

      if (plot) {
        loadPlot(plot);
      }
    });
  });
}
// SWL_BBOX_DOP_QC_v1

// SWL_BBOX_LINKED_QC_v1

// SWL_BBOX_GNSS_INS_LINKED_v1
