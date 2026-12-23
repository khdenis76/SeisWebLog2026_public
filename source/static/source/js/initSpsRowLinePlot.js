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
        offsets: { el: offsetsEl, pane: "sp-offsets-pane", summary: document.getElementById("source-offsets-summary") },
    };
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
        scopeForm.classList.toggle("d-none", !["gun-water-pane", "sp-offsets-pane"].includes(innerActive));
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
        const kind = activeKind();
        if (!kind) { cancelPending(); return; }
        const p = panes[kind];
        if (!selected) { message(p.el,"Select a row in SOURCE SPS."); return; }
        if (kind !== "map" && mode === "range" && !range) {
            message(p.el,"Enter From SP and To SP, then click Apply.");
            return;
        }
        const qs = new URLSearchParams({line: selected.line, plot: kind});
        if (kind !== "map") {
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
            if (!data.item) {
                message(p.el, "No valid records in the selected section.");
                displayed.set(kind,key);
                return;
            }
            if (!window.Bokeh?.embed?.embed_item) throw new Error("Bokeh JS is not loaded.");
            // A unique host prevents an outdated asynchronous embed from replacing a newer plot.
            const host = document.createElement("div");
            host.className = "w-100";
            if (kind === "map") host.style.height = "100%";
            p.el.replaceChildren(host);
            await window.Bokeh.embed.embed_item(data.item, host);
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
            from.value = tr.dataset.fsp || "";
            to.value = tr.dataset.lsp || "";
            range = parseRange();
            clearKinds(["depth","map","offsets"]);
        } else if (force) clearKinds(["depth","map","offsets"]);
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
        updateControls();
        if (mode === "range") range = parseRange();
        clearKinds(["depth","offsets"]);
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
        clearKinds(["depth","offsets"]);
        loadActive();
    });
    // Bootstrap events bubble from either tab level.
    document.addEventListener("shown.bs.tab", event => {
        if (event.target.closest("#sourceQcTabs, #lineTabs")) loadActive();
    });
    window.reloadCurrentSourceLinePlot = () => {
        const activeRow = document.querySelector("tr.sps-row-active");
        if (activeRow) chooseRow(activeRow, true);
        else {
            selected = null;
            clearKinds(["depth","map","offsets"]);
            updateControls();
        }
    };
    updateControls();
    clearKinds(["depth","map","offsets"]);
}
