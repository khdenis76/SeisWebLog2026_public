// SWL_FILTER_SELECTION_V1
import { visibleDsrChecks } from "../../baseproject/js/filterSelection.js?v=1";
export function initEOLReport() {
  const btn = document.getElementById("btn-eol-report");
  const modalEl = document.getElementById("eolReportModal");

  if (!btn || !modalEl) return;

  const runBtn = modalEl.querySelector("#btn-run-eol-report");
  const form = modalEl.querySelector("#eol-report-form");
  const selectedCountEl = modalEl.querySelector("#eol-selected-lines-count");
  const linesJsonEl = modalEl.querySelector("#eol-lines-json");
  const selectAllSectionsBtn = modalEl.querySelector("#eol-select-all-sections");
  const clearAllSectionsBtn = modalEl.querySelector("#eol-clear-all-sections");

  if (!runBtn || !form || !selectedCountEl || !linesJsonEl) return;

  function getCSRFToken() {
    const el = document.querySelector("[name=csrfmiddlewaretoken]");
    return el ? el.value : "";
  }

  function getSelectedLines() {
    return Array.from(visibleDsrChecks(true))
      .map((cb) => (cb.value || "").trim())
      .filter((v) => v !== "");
  }

  function refreshButtonState() {
    btn.disabled = getSelectedLines().length === 0;
  }

  function getSectionInputs() {
    return Array.from(form.querySelectorAll('input[name="sections"]'));
  }

  function getParentInputs() {
    return Array.from(modalEl.querySelectorAll(".eol-parent[data-children]"));
  }

  function getChildInputs() {
    return Array.from(
      modalEl.querySelectorAll(
        ".eol-child-deployment, .eol-child-bbox, .eol-child-source, .eol-child-recovery"
      )
    );
  }

  function updateParentChildrenState() {
    getParentInputs().forEach((parent) => {
      const selector = parent.getAttribute("data-children");
      if (!selector) return;

      const children = Array.from(modalEl.querySelectorAll(selector));
      children.forEach((child) => {
        child.disabled = !parent.checked;
        if (!parent.checked) {
          child.checked = false;
        }
      });
    });
  }

  function syncParentFromChildren(parent) {
    const selector = parent.getAttribute("data-children");
    if (!selector) return;

    const children = Array.from(modalEl.querySelectorAll(selector));
    if (!children.length) return;

    const checkedCount = children.filter((child) => child.checked).length;

    if (checkedCount === 0) {
      parent.checked = false;
      parent.indeterminate = false;
      return;
    }

    if (checkedCount === children.length) {
      parent.checked = true;
      parent.indeterminate = false;
      return;
    }

    parent.checked = true;
    parent.indeterminate = true;
  }

  function syncAllParentsFromChildren() {
    getParentInputs().forEach((parent) => syncParentFromChildren(parent));
  }

  function updateModalSelectedLines() {
    const lines = getSelectedLines();
    linesJsonEl.value = JSON.stringify(lines);
    selectedCountEl.textContent = String(lines.length);
    return lines;
  }

  function collectPayload(lines) {
    const fd = new FormData(form);

    return {
      lines: lines,
      prepared_by: fd.get("prepared_by") || "",
      comments_text: fd.get("comments_text") || "",
      output_mode: fd.get("output_mode") || "auto",
      pdf_engine: fd.get("pdf_engine") || "latex", // SWL_EOL_REPORTLAB_v1
      // SWL_UNIFIED_EOL_V2
      page_size: fd.get("page_size") || "A4",
      report_layout: fd.get("report_layout") || "auto",
      table_rows_per_page: Number(fd.get("table_rows_per_page") || 30),
      radial_limit_override: fd.get("radial_limit_override") || "",
      fb_vertical_mode: fd.get("fb_vertical_mode") || "omit",
      // SWL_EOL_GRAPHICS_V8
      html_graphics_engine: fd.get("html_graphics_engine") || "plotly",
      html_webgl: !!form.querySelector('[name="html_webgl"]')?.checked,
      html_lazy_charts: !!form.querySelector('[name="html_lazy_charts"]')?.checked,
      qc_inter_limit: fd.get("qc_inter_limit") || "",
      qc_nav_limit: fd.get("qc_nav_limit") || "",
      qc_depth_limit: fd.get("qc_depth_limit") || "",
      qc_gnss_limit: fd.get("qc_gnss_limit") || "",
      qc_gap_limit: fd.get("qc_gap_limit") || "",
      qc_min_depth: fd.get("qc_min_depth") || "",
      qc_max_depth: fd.get("qc_max_depth") || "",
      qc_event_window: fd.get("qc_event_window") || "60",
      qc_rolling_window: fd.get("qc_rolling_window") || "60",
      qc_depth_sign: fd.get("qc_depth_sign") || "positive",
      qc_depth_reference: fd.get("qc_depth_reference") || "unverified",
      qc_gnss_reference: fd.get("qc_gnss_reference") || "antenna",
      include_tgs_logo: !!form.querySelector('[name="include_tgs_logo"]')?.checked,
      include_page_numbers: !!form.querySelector('[name="include_page_numbers"]')?.checked,
      auto_orientation: !!form.querySelector('[name="auto_orientation"]')?.checked,
      bbox_hours_per_page: Number(fd.get("bbox_hours_per_page") || 6),

      // Front Page and Table of Contents are generated automatically
      sections: getSectionInputs()
        .filter((el) => el.checked && !el.disabled)
        .map((el) => el.value),
    };
  }

  async function postGenerate(payload) {
    const generateUrl = btn.dataset.generateUrl;
    if (!generateUrl) {
      throw new Error("EOL generate URL is missing.");
    }

    const resp = await fetch(generateUrl, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-CSRFToken": getCSRFToken(),
        "X-Requested-With": "XMLHttpRequest",
      },
      body: JSON.stringify(payload),
    });

    if (!resp.ok) {
      let message = "Report generation failed.";
      try {
        const err = await resp.json();
        if (err && err.error) {
          message = err.error;
        }
      } catch (_) {
        // ignore
      }
      throw new Error(message);
    }

    return await resp.blob();
  }

  function downloadBlob(blob, filename) {
    const url = window.URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    window.URL.revokeObjectURL(url);
  }

  function setRunButtonBusy(isBusy) {
    if (isBusy) {
      runBtn.disabled = true;
      runBtn.innerHTML = "Generating...";
    } else {
      runBtn.disabled = false;
      runBtn.innerHTML = "Generate Report";
    }
  }

  function selectAllSections() {
    getSectionInputs().forEach((input) => {
      if (!input.disabled) input.checked = true;
    });

    getParentInputs().forEach((parent) => {
      parent.indeterminate = false;
    });

    updateParentChildrenState();
    syncAllParentsFromChildren();
  }

  function clearAllSections() {
    getSectionInputs().forEach((input) => {
      input.checked = false;
    });

    getParentInputs().forEach((parent) => {
      parent.indeterminate = false;
    });

    updateParentChildrenState();
    syncAllParentsFromChildren();
  }

  document.addEventListener("change", (ev) => {
    if (ev.target.matches(".dsr-line-checkbox") || (ev.target.id === "dsr-check-all" || ev.target.id === "mainDSRLInesCheckBox")) {
      refreshButtonState();
    }
  });

  document.addEventListener("dsr:filtered", refreshButtonState);
  const linesBody = document.getElementById("dsr-line-table-body");
  if (linesBody) new MutationObserver(refreshButtonState).observe(linesBody, {childList:true});

  btn.addEventListener("click", () => {
    updateModalSelectedLines();
    updateParentChildrenState();
    syncAllParentsFromChildren();
  });

  getParentInputs().forEach((parent) => {
    parent.addEventListener("change", () => {
      parent.indeterminate = false;
      updateParentChildrenState();

      const selector = parent.getAttribute("data-children");
      if (!selector) return;

      const children = Array.from(modalEl.querySelectorAll(selector));
      if (parent.checked) {
        children.forEach((child) => {
          child.disabled = false;
          child.checked = true;
        });
      }
    });
  });

  getChildInputs().forEach((child) => {
    child.addEventListener("change", () => {
      syncAllParentsFromChildren();
      updateParentChildrenState();
    });
  });

  if (selectAllSectionsBtn) {
    selectAllSectionsBtn.addEventListener("click", () => {
      selectAllSections();
    });
  }

  if (clearAllSectionsBtn) {
    clearAllSectionsBtn.addEventListener("click", () => {
      clearAllSections();
    });
  }

  const engineInput = form.querySelector('[name="pdf_engine"]');
  function syncEngine() {
    const unified = engineInput.value !== "latex"; // SWL_EOL_HTML_V3
    form.querySelectorAll("[data-unified-only]").forEach(el => {
      el.hidden = !unified;
      el.classList.toggle("d-none", !unified);
      el.querySelectorAll("input,select,button").forEach(input => input.disabled = !unified);
    });
    const isHTML = engineInput.value === "html"; // SWL_EOL_ADVANCED_HTML_V6
    form.querySelectorAll("[data-html-only]").forEach(el => {
      el.hidden = !isHTML;
      el.classList.toggle("d-none", !isHTML);
      el.querySelectorAll("input,select,button").forEach(input => input.disabled = !isHTML);
    });
    form.querySelectorAll("[data-pdf-only]").forEach(el => {
      el.hidden = isHTML;
      el.classList.toggle("d-none", isHTML);
      const blocked = !unified && !!el.closest("[data-unified-only]");
      el.querySelectorAll("input,select,button").forEach(input => input.disabled = isHTML || blocked);
    });
  }
  engineInput.addEventListener("change", syncEngine);
  syncEngine();
  const compact = new Set(["qc_compliance","position_statistics","node_event_qc","rov_ins_usbl","qc_exceptions","line_summary","executive_summary","qc_dashboard","project_map","deployment_summary_statistic","deployment_preplot","deployment_water_depth","source_summary","recovery_qc_package","final_comparison","comments"]);
  const position = new Set(["qc_compliance","position_statistics","position_diagnostics","qc_exceptions","line_summary","executive_summary","qc_dashboard","dsr_info_table","deployment_summary_statistic","deployment_primary_secondary","deployment_preplot","deployment_water_depth","recovery_qc_package","final_comparison","position_table","xy_preplot","xy_cross","station_offsets","il_xl_radial","recdb_cross","cdf_boxplots","heatmaps","directional","polar","comments"]);
  for (const [id, preset] of [["eol-preset-full",null],["eol-preset-compact",compact],["eol-preset-position",position]]) {
    form.querySelector("#"+id)?.addEventListener("click", () => getSectionInputs().forEach(el => {
      if (!el.disabled) el.checked = !preset || preset.has(el.value);
    }));
  }

  runBtn.addEventListener("click", async () => {
    if (!form.reportValidity()) return;
    const lines = updateModalSelectedLines();

    if (!lines.length) {
      alert("Please select at least one line.");
      return;
    }

    setRunButtonBusy(true);

    try {
      const payload = collectPayload(lines);

      if (!payload.sections.length) {
        throw new Error("Please select at least one report chapter.");
      }

      if (!Number.isFinite(payload.bbox_hours_per_page) || payload.bbox_hours_per_page < 1) {
        throw new Error("BBox QC: hours per page must be 1 or greater.");
      }

      const blob = await postGenerate(payload);
      const filename = lines.length === 1 && payload.output_mode !== "zip"
        ? `EOL_Line_${lines[0]}.${payload.pdf_engine === "html" ? "html" : "pdf"}`
        : payload.pdf_engine === "html" ? "EOL_HTML_Reports.zip" : "EOL_Reports.zip";

      downloadBlob(blob, filename);

      const bsModal = bootstrap.Modal.getInstance(modalEl);
      if (bsModal) {
        bsModal.hide();
      }
    } catch (err) {
      alert(err.message || "Failed to generate EOL report.");
    } finally {
      setRunButtonBusy(false);
    }
  });

  refreshButtonState();
  updateParentChildrenState();
  syncAllParentsFromChildren();
}