// SWL_FILTER_SELECTION_V1
import { visibleDsrChecks } from "../../baseproject/js/filterSelection.js?v=1";
import { initSpsExportConfigs } from "./initSpsExportConfigs.js";
// initExportSpsModal.js
import { getCSRFToken } from "../../baseproject/js/csrf.js";

export function initExportSpsModal() {
    const modalEl = document.getElementById("export-sps-modal");
    if (!modalEl) return;

    const form = document.getElementById("export-sps-form");
    if (!form) return;

    // SWL_SPS_EXPORT_CONFIGS_v1
    initSpsExportConfigs(modalEl, form, getCSRFToken);

    const exportBtn = document.getElementById("export-sps-btn") || modalEl.querySelector("button[data-url]");
    if (!exportBtn) return;

    let statusEl = document.getElementById("export-sps-status");

    if (!statusEl) {
        statusEl = document.createElement("div");
        statusEl.id = "export-sps-status";
        statusEl.className = "px-3 pb-3";
        const modalBody = modalEl.querySelector(".modal-body");
        if (modalBody) {
            modalBody.appendChild(statusEl);
        }
    }

    const setStatus = (html) => {
        statusEl.innerHTML = html || "";
    };

    const setBtnLoading = (isLoading) => {
        exportBtn.disabled = isLoading;
        exportBtn.innerHTML = isLoading
            ? `<span class="spinner-border spinner-border-sm me-2"></span>Exporting...`
            : `<i class="fas fa-file-export me-2"></i>Export SPS`;
    };

    const tideScope = document.getElementById("sps-tide-scope");
    const tideTime = document.getElementById("sps-tide-time-source");
    const tideConfirm = document.getElementById("sps-tide-confirm");
    function updateTideUI() {
        const enabled = tideScope && tideScope.value !== "none";
        if (tideTime) tideTime.disabled = !enabled;
        if (tideConfirm) {
            tideConfirm.disabled = !enabled;
            tideConfirm.required = !!enabled;
            tideConfirm.checked = false;
        }
    }
    tideScope?.addEventListener("change", updateTideUI);
    modalEl.addEventListener("show.bs.modal", updateTideUI);
    updateTideUI();

    // SWL_SPS21_DEPTH_v1
    const sps21Version = form.querySelector('[name="sps_ver"]');
    const sps21PointDepth = document.getElementById("sps21-point-depth");
    const sps21PointGroup = document.getElementById("sps21-point-depth-group");
    // SWL_SPS21_INTEGER_DEPTH_v2
    const sps21Mode = document.getElementById("sps21-point-depth-mode");
    const sps21ValueGroup = document.getElementById("sps21-point-depth-value-group");
    const sps21Warning = document.getElementById("sps21-point-depth-warning");
    function syncSps21Depth() {
        const enabled = sps21Version?.value === "2";
        const integer = enabled && sps21Mode?.value === "integer_total";
        if (sps21Mode) sps21Mode.disabled = !enabled;
        if (sps21PointDepth) {
            sps21PointDepth.disabled = !enabled || integer;
            sps21PointDepth.required = !!enabled && !integer;
        }
        sps21PointGroup?.classList.toggle("d-none", !enabled);
        sps21ValueGroup?.classList.toggle("d-none", integer);
        sps21Warning?.classList.toggle("d-none", !integer);
    }
    sps21Mode?.addEventListener("change", syncSps21Depth);
    sps21Version?.addEventListener("change", syncSps21Depth);
    modalEl.addEventListener("show.bs.modal", syncSps21Depth);
    syncSps21Depth();

    // SWL_SPS_DAY_NUMBERING_V1
    const dayMode = document.getElementById("sps-day-mode");
    const startYear = document.getElementById("sps-start-year");
    const yearGroup = document.getElementById("sps-day-year-group");
    const calendarWarning = document.getElementById("sps-day-calendar-warning");
    function syncSpsDayMode() {
        const calendar = dayMode?.value === "calendar";
        yearGroup?.classList.toggle("d-none", calendar);
        calendarWarning?.classList.toggle("d-none", !calendar);
        if (startYear) {
            startYear.disabled = calendar;
            startYear.required = !calendar && !startYear.dataset.projectYear;
        }
    }
    dayMode?.addEventListener("change", syncSpsDayMode);
    modalEl.addEventListener("show.bs.modal", syncSpsDayMode);
    syncSpsDayMode();

    exportBtn.addEventListener("click", async () => {
        if (startYear && !startYear.disabled && !startYear.reportValidity()) return;
        if (sps21PointDepth && !sps21PointDepth.disabled && !sps21PointDepth.reportValidity()) return;
        if (tideScope && tideScope.value !== "none" && !tideConfirm?.checked) {
            tideConfirm?.reportValidity();
            return;
        }
        const url = exportBtn.dataset.url;
        if (!url) return;

        const selectedLines = Array.from(
            visibleDsrChecks(true)
        )
            .map((cb) => cb.value || cb.dataset.line)
            .filter(Boolean);

        if (!selectedLines.length) {
            setStatus(`
                <div class="alert alert-warning mb-0">
                    <i class="fas fa-triangle-exclamation me-2"></i>
                    Select at least one line.
                </div>
            `);
            return;
        }

        const fd = new FormData(form);

        ["export_header", "use_seq", "use_line_seq", "use_line_fn"].forEach((name) => {
            if (!fd.has(name)) fd.append(name, "0");
        });

        fd.set("selected_lines", JSON.stringify(selectedLines));

        // New coordinate unit fields
        fd.set("xy_unit", document.getElementById("sps-xy-unit")?.value || "m");
        fd.set("z_unit", document.getElementById("sps-z-unit")?.value || "m");

        try {
            setStatus("");
            setBtnLoading(true);

            const resp = await fetch(url, {
                method: "POST",
                headers: {
                    "X-CSRFToken": getCSRFToken(),
                    "X-Requested-With": "XMLHttpRequest",
                },
                body: fd,
            });

            const data = await resp.json();

            if (!resp.ok || !data?.ok) {
                const msg = data?.message || data?.error || `Export failed HTTP ${resp.status}`;
                const details = data?.errors
                    ? `<pre class="mb-0 mt-2">${JSON.stringify(data.errors, null, 2)}</pre>`
                    : "";

                setStatus(`
                    <div class="alert alert-danger mb-0">
                        <i class="fas fa-circle-xmark me-2"></i>
                        ${msg}
                        ${details}
                    </div>
                `);
                return;
            }

            const filesHtml = Array.isArray(data.files) && data.files.length
                ? `<ul class="mb-0 mt-2">${data.files.map((f) => `<li>${f}</li>`).join("")}</ul>`
                : "";

            setStatus(`
                <div class="alert alert-success mb-0">
                    <i class="fas fa-circle-check me-2"></i>
                    ${data.message || "SPS export completed."}
                    ${filesHtml}
                </div>
            `);

        } catch (err) {
            console.error(err);
            setStatus(`
                <div class="alert alert-danger mb-0">
                    <i class="fas fa-bug me-2"></i>
                    ${err.message || "Unexpected SPS export error."}
                </div>
            `);
        } finally {
            setBtnLoading(false);
        }
    });
}