import {renderShotTable, renderLineStatistics} from "./lineQcDetails.js?v=20261231-line-details";

export function initSpsRowLinePlot() {
    const mapEl = document.getElementById("source-line-map-plot");
    const depthEl = document.getElementById("gun-depth-plot");
    const offsetsEl = document.getElementById("source-offsets-plot");
    const scopeForm = document.getElementById("source-plot-scope");
    if (!mapEl?.dataset.url || !depthEl || !offsetsEl || !scopeForm) return;
    if (scopeForm.dataset.initialized) return;
    scopeForm.dataset.initialized = "1";

    const panes = {
        depth: { el: depthEl, pane: "gun-water-pane", summary: document.getElementById("source-depth-summary") },
        map: { el: mapEl, pane: "line-map-pane" },
        offsets_en: { el: offsetsEl, pane: "sp-offsets-pane", summary: document.getElementById("source-offsets-summary") },
        offsets_ilxl: { el: document.getElementById("source-ilxl-plot"), pane: "sp-ilxl-pane", summary: document.getElementById("source-ilxl-summary") },
        timing: { el: document.getElementById("source-timing-plot"), pane: "sp-timing-pane", summary: document.getElementById("source-timing-summary") },
    };
    panes.info = {el: document.getElementById("line-info-content"), pane:"line-info-pane", summary:document.getElementById("source-info-summary")};
    panes.statistics = {el: document.getElementById("source-line-statistics-content"), pane:"line-statistics-pane", summary:document.getElementById("source-line-statistics-summary")};
    const plotKinds = ["depth", "offsets_en", "offsets_ilxl", "timing"];
    const scopedKinds = [...plotKinds, "info", "statistics"];
    let infoFilters = {q:"", point_code:"", sort:"Point", dir:"asc", page:1};
    const allKinds = [...scopedKinds, "map"];
    const correction = document.getElementById("source-apply-tide");
    const qcScroll = document.getElementById("source-qc-scroll");
    // Fill the actual remaining height inside the resizable right pane.
    // On short screens keep a readable minimum and let the existing pane scroll.
    let fitFrame = 0;
    function fitPlots() {
        cancelAnimationFrame(fitFrame);
        fitFrame = requestAnimationFrame(() => {
            if (!qcScroll || !qcScroll.clientHeight) return;
            for (const kind of plotKinds) {
                const el = panes[kind].el;
                if (!el.getClientRects().length) continue;
                const offset = el.getBoundingClientRect().top - qcScroll.getBoundingClientRect().top + qcScroll.scrollTop;
                const minimum = kind === "depth" || kind === "offsets_en" || kind === "timing" ? 530 : kind === "offsets_ilxl" ? 390 : 320;
                const height = Math.max(minimum, Math.floor(qcScroll.clientHeight - offset - 12));
                if (el.style.height !== height + "px") el.style.height = height + "px";
            }
        });
    }
    window.addEventListener("resize", fitPlots);
    if (qcScroll && typeof ResizeObserver !== "undefined") {
        const observer = new ResizeObserver(fitPlots);
        for (const el of [qcScroll, scopeForm, document.getElementById("lineTabs"),
                         ...plotKinds.map(k => panes[k].summary)]) {
            if (el) observer.observe(el);
        }
    }
    const rangeFields = document.getElementById("source-plot-range-fields");
    const from = document.getElementById("source-from-sp");
    const to = document.getElementById("source-to-sp");
    const selection = document.getElementById("source-plot-selection");
    let selected = null;
    let mode = "sail";
    let range = null;
    let generation = 0;
    let pending = null;
    const displayed = new Map();

    function message(el, msg) {
        el.replaceChildren();
        const div = document.createElement("div");
        div.className = "text-muted p-2";
        div.textContent = msg;
        el.append(div);
    }
    function activeKind() {
        // Only build plots when their outer Line Summary and inner plot tabs are visible.
        if (!document.getElementById("line-summary")?.classList.contains("active")) return null;
        return Object.keys(panes).find(k => document.getElementById(panes[k].pane)?.classList.contains("active")) || null;
    }
    function updateControls() {
        const innerActive = document.querySelector("#lineTabsContent > .tab-pane.active")?.id;
        scopeForm.classList.toggle("d-none", !scopedKinds.some(k => panes[k].pane === innerActive));
        rangeFields.classList.toggle("d-none", mode !== "range");
        rangeFields.classList.toggle("d-flex", mode === "range");
        from.disabled = to.disabled = mode !== "range";
        from.required = to.required = mode === "range";
        selection.textContent = selected
            ? `Line ${selected.line} | Sail line ${selected.sail}`
                + (mode === "range" && range ? ` | SP ${range[0]}–${range[1]}` : "")
            : "Select a row in SOURCE SPS.";
    }
    function cancelPending() {
        generation++;
        if (pending) pending.controller.abort();
        pending = null;
    }
    function clearKinds(kinds) {
        cancelPending();
        for (const kind of kinds) {
            displayed.delete(kind);
            const p = panes[kind];
            if (p.summary) p.summary.textContent = "";
            message(p.el, selected ? "Open this plot to load the selection." : "Select a row in SOURCE SPS.");
        }
    }
    function parseRange() {
        if (!from.checkValidity() || !to.checkValidity() ||
            from.value === "" || to.value === "") return null;
        const a = Number(from.value), b = Number(to.value);
        if (![a,b].every(v => Number.isInteger(v) && v >= -2147483648 && v <= 2147483647)) return null;
        return [Math.min(a,b), Math.max(a,b)];
    }

    async function loadActive(force = false) {
        updateControls();
        fitPlots();
        const kind = activeKind();
        if (!kind) { cancelPending(); return; }
        const p = panes[kind];
        if (!selected) { message(p.el,"Select a row in SOURCE SPS."); return; }
        if (kind !== "map" && mode === "range" && !range) {
            message(p.el,"Enter From SP and To SP, then click Apply.");
            return;
        }
        const qs = new URLSearchParams({line: selected.line, plot: kind});
        qs.set("theme", document.documentElement.getAttribute("data-bs-theme") === "dark" ? "dark" : "light");
        if (kind !== "map") {
            if (kind === "depth" || kind === "statistics") qs.set("apply_tide", correction.checked ? "1" : "0");
            if (kind === "info") for (const [name, value] of Object.entries(infoFilters)) qs.set(name,String(value));
            qs.set("scope",mode);
            if (mode !== "line") qs.set("sail_line",selected.sail);
            if (mode === "range") {
                qs.set("from_sp",String(range[0]));
                qs.set("to_sp",String(range[1]));
            }
        }
        const key = qs.toString();
        if (!force && displayed.get(kind) === key) { cancelPending(); return; }
        if (!force && pending?.key === key) return;
        cancelPending();
        const requestId = generation;
        const controller = new AbortController();
        pending = {key, controller};
        displayed.delete(kind);
        if (p.summary) p.summary.textContent = "";
        message(p.el, "Loading selected data…");
        try {
            const response = await fetch(`${mapEl.dataset.url}?${key}`, {
                signal: controller.signal,
                headers: {"X-Requested-With":"XMLHttpRequest"},
            });
            const data = await response.json();
            if (requestId !== generation) return;
            if (!response.ok || !data.ok) throw new Error(data.error || `HTTP ${response.status}`);
            if (p.summary) p.summary.textContent = data.summary || "";
            if (kind === "info" && data.details) {
                const details = data.details;
                infoFilters.page = details.page;
                infoFilters.sort = details.sort;
                infoFilters.dir = details.dir;
                renderShotTable(p.el, details, infoFilters, changes => {
                    Object.assign(infoFilters, changes);
                    loadActive(true);
                });
                displayed.set(kind,key);
                return;
            }
            if (kind === "statistics" && data.details) {
                renderLineStatistics(p.el, data.details);
                displayed.set(kind,key);
                return;
            }
            if (!data.item) {
                message(p.el, "No valid records in the selected section.");
                displayed.set(kind,key);
                return;
            }
            if (!window.Bokeh?.embed?.embed_item) throw new Error("Bokeh JS is not loaded.");
            // A unique host prevents an outdated asynchronous embed from replacing a newer plot.
            const host = document.createElement("div");
            host.className = "w-100";
            if (kind === "map" || plotKinds.includes(kind)) host.style.height = "100%";
            p.el.replaceChildren(host);
            fitPlots();
            await window.Bokeh.embed.embed_item(data.item, host);
            fitPlots();
            if (requestId === generation) displayed.set(kind,key);
        } catch (err) {
            if (requestId !== generation || err.name === "AbortError") return;
            message(p.el, `Failed to load plot: ${err.message || err}`);
            console.error(err);
        } finally {
            if (requestId === generation) pending = null;
        }
    }

    function chooseRow(tr, force = false) {
        const line = Number(tr.dataset.line);
        const sail = tr.dataset.sailline || "";
        if (!Number.isInteger(line) || line <= 0 || !sail) return;
        document.querySelectorAll("tr.sps-row-active").forEach(row => row.classList.remove("sps-row-active"));
        tr.classList.add("sps-row-active");
        const changed = !selected || selected.line !== String(line) || selected.sail !== sail;
        selected = {line: String(line), sail};
        if (changed) {
            infoFilters = {...infoFilters, q:"", point_code:"", page:1};
            from.value = tr.dataset.fsp || "";
            to.value = tr.dataset.lsp || "";
            range = parseRange();
            clearKinds(allKinds);
        } else if (force) clearKinds(allKinds);
        loadActive(force);
    }

    document.addEventListener("click", event => {
        const tr = event.target.closest("tr[id^='sps-row-']");
        if (!tr || event.target.closest("input,button,a,label,select,textarea,option")) return;
        chooseRow(tr);
    });
    scopeForm.addEventListener("change", event => {
        if (event.target.name !== "source-plot-mode") return;
        mode = event.target.value;
        infoFilters = {...infoFilters, q:"", point_code:"", page:1};
        updateControls();
        if (mode === "range") range = parseRange();
        clearKinds(scopedKinds);
        loadActive();
    });
    scopeForm.addEventListener("submit", event => {
        event.preventDefault();
        if (mode !== "range") return;
        const next = parseRange();
        if (!next) {
            from.reportValidity(); to.reportValidity();
            return;
        }
        range = next;
        infoFilters = {...infoFilters, q:"", point_code:"", page:1};
        clearKinds(scopedKinds);
        loadActive();
    });
    correction.addEventListener("change", () => {
        clearKinds(["depth", "statistics"]);
        loadActive();
    });
    new MutationObserver(() => {
        clearKinds(allKinds);
        loadActive();
    }).observe(document.documentElement, {attributes:true, attributeFilter:["data-bs-theme"]});
    // Bootstrap events bubble from either tab level.
    document.addEventListener("shown.bs.tab", event => {
        if (event.target.closest("#sourceQcTabs, #lineTabs")) loadActive();
    });
    window.reloadCurrentSourceLinePlot = () => {
        const activeRow = document.querySelector("tr.sps-row-active");
        if (activeRow) chooseRow(activeRow, true);
        else {
            selected = null;
            clearKinds(allKinds);
            updateControls();
        }
    };
    updateControls();
    clearKinds(allKinds);
}
