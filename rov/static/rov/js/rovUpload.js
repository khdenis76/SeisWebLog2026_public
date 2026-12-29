import { getCSRFToken } from "../../baseproject/js/csrf.js";
import { showToast } from "./toast.js";

export function initRovUploadModal() {
    const form = document.getElementById("rov-upload-form");
    const typeSelect = document.getElementById("rov-file-type");
    const fileInput = document.getElementById("rov-file-input");
    const helpText = document.getElementById("rov-file-help");
    const uploadBtn = document.getElementById("rov-upload-btn");
    const statusEl = document.getElementById("rov-upload-status");
    const countEl = document.getElementById("rov-files-count");
    const modalEl = document.getElementById("rovUploadModal");

    const tbody = document.getElementById("bbox-list-tbody");
    const dsrbody = document.getElementById("dsr-line-table-body");
    const dsrstatbody = document.getElementById("rov-stat-card-body");

    const cfgSelect = document.getElementById("bblog-config-select");
    const cfgGroup = cfgSelect ? cfgSelect.closest(".input-group") : null;

    if (!form || !typeSelect || !fileInput || !uploadBtn || !modalEl) return;

    // SWL_SM_UPLOAD_REFRESH_V1: consume the one-time state saved before reload.
    const smRefreshKey = "swl.sm-upload-refresh:" + window.location.pathname + window.location.search;
    try {
        const saved = JSON.parse(sessionStorage.getItem(smRefreshKey) || "null");
        if (saved) {
            sessionStorage.removeItem(smRefreshKey);
            // All ROV tab and day/line event handlers are initialized synchronously
            // by init.js. Restore selections on the next event-loop turn.
            window.setTimeout(() => {
                const showTab = (id) => {
                    const tab = id ? document.getElementById(id) : null;
                    if (tab && window.bootstrap?.Tab) {
                        window.bootstrap.Tab.getOrCreateInstance(tab).show();
                    }
                };
                showTab(saved.productionTab);
                showTab(saved.smTab);
                const day = document.getElementById("sm-day-select");
                const line = document.getElementById("sm-line-input");
                const productionDay = document.getElementById("production-day-select");
                // A line selection clears the day in initSMLineSelect.js. If both
                // had a value, the user selected a day after selecting a line.
                if (day && saved.day) {
                    if (line) line.value = "";
                    day.value = saved.day;
                    day.dispatchEvent(new Event("change", { bubbles: true }));
                } else if (line && saved.line) {
                    if (day) day.value = "";
                    line.value = saved.line;
                    line.dispatchEvent(new Event("change", { bubbles: true }));
                }
                if (productionDay && saved.productionDay) {
                    productionDay.value = saved.productionDay;
                    productionDay.dispatchEvent(new Event("change", { bubbles: true }));
                }
                if (saved.toast) showToast(saved.toast);
            }, 0);
        }
    } catch (error) {
        console.warn("Unable to restore SM upload selections:", error);
    }

    const rules = {
        DSR: {
            accept: ".txt,.csv",
            help: "DSR files (.txt / .csv)",
            url: "urlDsr",
        },
        SURVEY_MANAGER: {
            accept: ".csv,.txt",
            help: "Survey Manager (.csv / .txt)",
            url: "urlSurveyManager",
        },
        BLACK_BOX: {
            accept: ".csv,.txt",
            help: "Black Box logs (.csv / .txt)",
            url: "urlBlackBox",
        },
        REC_DB: {
            accept: ".*,.txt",
            help: "REC_DB (.* / .txt)",
            url: "urlRecDb",
        },
    };

    const setStatus = (t = "") => {
        if (statusEl) statusEl.textContent = t;
    };

    const setCount = (t = "") => {
        if (countEl) countEl.textContent = t;
    };

    const cleanupBackdrops = () => {
        document.querySelectorAll(".modal-backdrop").forEach((b) => b.remove());
        document.body.classList.remove("modal-open");
        document.body.style.removeProperty("padding-right");
    };


    // SWL_BBOX_REPLACE_V1_1 — also create the control if the server returned
    // a cached upload template from before V1. Never pre-check replacement.
    function ensureBBoxReplaceControl() {
        let group = form.querySelector("#bbox-replace-group");
        if (!group) {
            group = document.createElement("div");
            group.id = "bbox-replace-group";
            group.className = "form-check mt-3";
            const input = document.createElement("input");
            input.type = "checkbox";
            input.className = "form-check-input";
            input.id = "bbox-replace-existing";
            input.name = "replace_existing";
            input.value = "1";
            const label = document.createElement("label");
            label.className = "form-check-label fw-semibold";
            label.htmlFor = input.id;
            label.textContent = "Replace existing Black Box files";
            const hint = document.createElement("div");
            hint.className = "form-text";
            hint.textContent = "Only enable for corrected, extended or legacy files with the same name and configuration. Existing data is retained if replacement fails.";
            group.append(input, label, hint);
            const container = cfgSelect?.closest(".rov-section-body");
            if (container) container.append(group);
            else fileInput.parentElement.insertBefore(group, fileInput);
        }
        const checkbox = group.querySelector("#bbox-replace-existing");
        if (!checkbox) throw new Error("Black Box replacement checkbox is missing.");
        checkbox.name = "replace_existing";
        checkbox.value = "1";
        return {group, checkbox};
    }

    function setCfgVisibility(fileType) {
        const show = fileType === "BLACK_BOX";
        if (cfgSelect) cfgSelect.disabled = !show;
        const {group, checkbox} = ensureBBoxReplaceControl();
        // Remove V1's hidden Bootstrap class. Do not depend on it for display.
        group.classList.remove("d-none");
        group.hidden = !show;
        group.style.display = show ? "" : "none";
        checkbox.disabled = !show;
        if (!show) checkbox.checked = false;
        if (cfgGroup) cfgGroup.classList.toggle("d-none", !show);
    }

    function resetForm() {
        form.reset();
        fileInput.disabled = true;
        fileInput.accept = "";
        uploadBtn.disabled = true;
        form.action = "";

        setStatus("");
        setCount("");

        if (helpText) helpText.textContent = "Select file type first";

        setCfgVisibility("");
    }

    function buildSuccessMessage(data) {
        if (data.toast?.message) return data.toast.message;
        if (data.success) return data.success;
        if (data.message) return data.message;

        if (
            data.total_processed !== undefined ||
            data.total_upserted !== undefined ||
            data.total_skipped !== undefined
        ) {
            return `Upload completed.
Processed: ${data.total_processed ?? 0}, upserted: ${data.total_upserted ?? 0}, skipped: ${data.total_skipped ?? 0}.`;
        }

        return "Upload completed successfully.";
    }

    function updateHtmlTargets(data) {
        if (data.bbox_file_tbody !== undefined && tbody) {
            tbody.innerHTML = data.bbox_file_tbody;
        }

        // DSR / SM use dsr_lines_body.
        // REC_DB currently returns dsr_line_body_html.
        const dsrHtml = data.dsr_lines_body || data.dsr_line_body_html;
        if (dsrHtml && dsrbody) {
            dsrbody.innerHTML = dsrHtml;
        }

        if (data.dsr_statistics_table && dsrstatbody) {
            dsrstatbody.innerHTML = data.dsr_statistics_table;
        }
    }

    async function refreshProgressMap() {
        const wrap = document.getElementById("rov-progress-map-wrap");
        const target = document.getElementById("rov-progress-map-target");

        if (!wrap || !target) return;

        const url = wrap.dataset.progressMapUrl;
        if (!url) return;

        target.innerHTML = `
            <div class="d-flex justify-content-center align-items-center p-4 text-muted">
                <span class="spinner-border spinner-border-sm me-2"></span>
                Refreshing progress map...
            </div>
        `;

        const resp = await fetch(url, {
            method: "GET",
            headers: {
                "X-Requested-With": "XMLHttpRequest",
            },
        });

        const data = await resp.json().catch(() => ({}));

        if (!resp.ok || !data.ok) {
            throw new Error(data.error || "Progress map refresh failed");
        }

        target.innerHTML = "";

        if (window.Bokeh && data.item) {
            await window.Bokeh.embed.embed_item(data.item);
            document.dispatchEvent(new CustomEvent("swl:overview-plot-ready"));
        }
    }

    const modal = bootstrap.Modal.getOrCreateInstance(modalEl, {
        backdrop: true,
        keyboard: true,
    });

    modalEl.addEventListener("show.bs.modal", () => {
        cleanupBackdrops();
        resetForm();
    });

    modalEl.addEventListener("hidden.bs.modal", () => {
        cleanupBackdrops();
    });

    typeSelect.addEventListener("change", () => {
        const fileType = typeSelect.value;
        const rule = rules[fileType];

        if (!rule) return;

        fileInput.disabled = false;
        uploadBtn.disabled = false;
        fileInput.value = "";
        fileInput.accept = rule.accept;

        if (helpText) helpText.textContent = rule.help;

        const url = typeSelect.dataset[rule.url];
        if (url) form.action = url;

        setStatus("");
        setCount("");
        setCfgVisibility(fileType);
    });

    fileInput.addEventListener("change", () => {
        ensureBBoxReplaceControl().checkbox.checked = false;
        const n = fileInput.files?.length || 0;
        setCount(n ? `Selected: ${n} file(s)` : "");
    });

    form.addEventListener("submit", async (e) => {
        e.preventDefault();

        if (!form.action) {
            showToast({
                title: "Upload",
                message: "Select file type first.",
                type: "warning",
            });
            return;
        }

        const files = fileInput.files;

        if (!files || files.length === 0) {
            showToast({
                title: "Upload",
                message: "Select at least one file.",
                type: "warning",
            });
            return;
        }

        const fileType = typeSelect.value;
        const fd = new FormData();

        fd.append("file_type", fileType);

        if (fileType === "BLACK_BOX") {
            const cfgId = cfgSelect?.value || "";

            if (!cfgId) {
                showToast({
                    title: "Black Box upload",
                    message: "Select BBLog configuration.",
                    type: "warning",
                });
                return;
            }

            fd.append("config_id", cfgId);
            const {checkbox} = ensureBBoxReplaceControl();
            if (checkbox.checked && !checkbox.disabled) {
                fd.append("replace_existing", "1");
            }

        }

        for (const f of files) {
            fd.append("files", f);
        }

        uploadBtn.disabled = true;
        const oldHtml = uploadBtn.innerHTML;
        uploadBtn.innerHTML = `Uploading...`;
        setStatus(`Uploading ${files.length} file(s)...`);

        try {
            const resp = await fetch(form.action, {
                method: "POST",
                headers: {
                    "X-CSRFToken": getCSRFToken(),
                },
                body: fd,
            });

            const data = await resp.json().catch(() => ({}));

            if (!resp.ok || data.ok === false) {
                throw new Error(data.error || data.message || `Upload failed (${resp.status})`);
            }

            updateHtmlTargets(data);

            // Summary counts are committed before this response. Reload the
            // page so embedded Bokeh/Plotly figures and SM tables are regenerated.
            if (fileType === "SURVEY_MANAGER" && data.reload_rov_page === true) {
                const toast = data.toast || {
                    title: "Survey Manager upload",
                    message: buildSuccessMessage(data),
                    type: "success"
                };
                setStatus("Refreshing all ROV tables and plots...");
                try {
                    sessionStorage.setItem(smRefreshKey, JSON.stringify({
                        productionTab: document.querySelector("#pills-tab .nav-link.active")?.id || "",
                        smTab: document.querySelector("#sm-sub-tabs .nav-link.active")?.id || "",
                        day: document.getElementById("sm-day-select")?.value || "",
                        line: document.getElementById("sm-line-input")?.value || "",
                        productionDay: document.getElementById("production-day-select")?.value || "",
                        toast
                    }));
                } catch (error) {
                    // Private browsing/storage restrictions: still refresh the
                    // entire page, but display the result before navigating.
                    showToast(toast);
                    await new Promise(resolve => window.setTimeout(resolve, 2000));
                }
                window.location.reload();
                return;
            }

            // Redraw progress map after data that changes progress layers.
            if (["DSR", "SURVEY_MANAGER", "REC_DB"].includes(fileType)) {
                setStatus("Refreshing progress map...");
                await refreshProgressMap();
            }

            const toastPayload = data.toast || {
                title: "Upload",
                message: buildSuccessMessage(data),
                type: "success",
            };

            modalEl.addEventListener(
                "hidden.bs.modal",
                () => showToast(toastPayload),
                { once: true }
            );

            modal.hide();
        } catch (err) {
            console.error(err);

            const msg = err.message || "Upload failed";
            setStatus(msg);

            showToast({
                title: "Upload failed",
                message: msg,
                type: "danger",
            });
        } finally {
            uploadBtn.disabled = false;
            uploadBtn.innerHTML = oldHtml;
        }
    });

    cfgSelect?.addEventListener("change", () => {
        ensureBBoxReplaceControl().checkbox.checked = false;
    });
    setCfgVisibility(typeSelect.value);
}