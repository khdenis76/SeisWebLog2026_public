import {getCSRFToken} from "./csrf.js";

function initPreplotTideManager() {
    const root = document.getElementById("swl-preplot-tide-manager");
    const tab = document.getElementById("pills-tides-tab");
    if (!root || !tab) return;
    const get = id => root.querySelector("#" + id);
    const form = get("rov-tide-form");
    if (!form || form.dataset.bound === "1") return;
    form.dataset.bound = "1";
    const summary = get("rov-tide-summary");
    const message = get("rov-tide-message");
    const gaps = get("rov-tide-gaps");
    const editor = get("rov-tide-editor");
    const readonly = get("rov-tide-readonly");
    const mode = get("rov-tide-mode");
    const hint = get("rov-tide-mode-hint");
    const submit = get("rov-tide-submit");
    const chartForm = get("rov-tide-chart-form");
    const chartSection = get("rov-tide-plot-section");
    const chartStart = get("rov-tide-chart-start");
    const chartEnd = get("rov-tide-chart-end");
    const chartStatus = get("rov-tide-chart-status");
    const fullRange = get("rov-tide-full-range");
    const plot = get("rov-tide-chart");
    const exportLink = get("rov-tide-export");
    const deleteForm = get("rov-tide-delete-form");
    const deleteStart = get("rov-tide-delete-start");
    const deleteEnd = get("rov-tide-delete-end");
    const deleteAll = get("rov-tide-delete-all");
    const refresh = get("swl-tide-refresh");
    let busy = false, ready = false, canEdit = false, prediction = null;
    let chartPending = false, plotlyPromise = null;
    const active = () => tab.classList.contains("active");

    function notify(text, kind = "info") {
        message.textContent = text;
        message.className = text ? `alert alert-${kind} mb-3` : "alert d-none";
    }
    function makeUrl(params = {}) {
        const url = new URL(form.dataset.url, document.baseURI);
        Object.entries(params).forEach(([k, v]) => url.searchParams.set(k, v));
        return url;
    }
    function syncControls() {
        const edit = ready && canEdit && !busy;
        const hasData = !!prediction?.sample_count;
        refresh.disabled = busy;
        editor.hidden = !ready || !canEdit;
        readonly.hidden = !ready || canEdit;
        chartSection.hidden = !hasData;
        exportLink.classList.toggle("d-none", !hasData);
        exportLink.href = makeUrl({action:"csv"}).href;
        exportLink.setAttribute("aria-disabled", String(busy));
        exportLink.classList.toggle("disabled", busy);
        form.querySelectorAll("input, select, button").forEach(el => { el.disabled = !edit; });
        deleteForm.querySelectorAll("input, button").forEach(el => { el.disabled = !edit || !hasData; });
        chartForm.querySelectorAll("input, button").forEach(el => { el.disabled = !ready || busy || !hasData; });
    }
    function updateMode() {
        hint.textContent = mode.value === "replace"
            ? "Delete the entire existing dataset and import this file as the new active prediction."
            : "Add new timestamps and update overlapping timestamps. Location, MSL, UTC, interval and sample grid must match.";
    }
    function render(data) {
        ready = true;
        canEdit = Boolean(data.can_edit);
        prediction = data.prediction;
        const p = prediction;
        summary.replaceChildren();
        gaps.classList.add("d-none");
        gaps.replaceChildren();
        if (p && p.sample_count) {
            const dl = document.createElement("dl");
            dl.className = "swl-tide-metadata";
            for (const [name, val] of [
                ["Last imported file", p.filename],
                ["Prediction location", `${p.latitude}°, ${p.longitude}°`],
                ["Datum / units / time", "MSL (confirmed at import) / m / UTC"],
                ["Coverage (UTC)", `${p.start_utc} – ${p.end_utc}`],
                ["Samples", Number(p.sample_count).toLocaleString()],
                ["Interval", `${p.interval_seconds / 60} min`],
                ["Water level", `${Number(p.minimum_m).toFixed(3)} to ${Number(p.maximum_m).toFixed(3)} m`],
                ["Last import (UTC)", p.imported_at],
            ]) {
                const dt = document.createElement("dt"), dd = document.createElement("dd");
                const metric = document.createElement("div");
                metric.className = "swl-tide-metric";
                dt.textContent = name;
                dd.textContent = val;
                metric.append(dt, dd);
                dl.append(metric);
            }
            summary.append(dl);
            if (p.gap_count || p.irregular_intervals || p.metadata_consistent === false) {
                gaps.classList.remove("d-none");
                const lead = document.createElement("div");
                lead.textContent = `Missing intervals: ${p.gap_count || 0}; missing expected samples: ${Number(p.missing_samples || 0).toLocaleString()}.`;
                gaps.append(lead);
                for (const g of p.gap_examples || []) {
                    const line = document.createElement("div");
                    line.textContent = `${g.start_utc} – ${g.end_utc} UTC (${g.missing_samples} missing)`;
                    gaps.append(line);
                }
                if (p.irregular_intervals || p.metadata_consistent === false) {
                    const caution = document.createElement("div");
                    caution.textContent = "Inconsistent stored sample grid or metadata. Reload a verified prediction.";
                    gaps.append(caution);
                }
                const warning = document.createElement("div");
                warning.textContent = "SPS tide correction will stop for times in missing intervals. Merge the missing predictions.";
                gaps.append(warning);
            }
        } else {
            summary.textContent = "No tide prediction loaded for this project.";
            chartPending = false;
            if (window.Plotly) window.Plotly.purge(plot);
            chartStatus.textContent = "";
        }
        syncControls();
    }
    function localUTC(s) {
        return s.replace(" ", "T");
    }
    function setChartRange(full = false) {
        if (!prediction?.sample_count) return;
        const start = new Date(localUTC(prediction.start_utc) + "Z").getTime();
        const end = new Date(localUTC(prediction.end_utc) + "Z").getTime();
        const now = Date.now();
        const day = 86400000;
        let lo = start, hi = end;
        if (!full) {
            if (now >= start && now <= end) {
                lo = Math.max(start, now - 3 * day);
                hi = Math.min(end, now + 3 * day);
            } else {
                hi = Math.min(end, start + 7 * day);
            }
        }
        chartStart.value = new Date(lo).toISOString().slice(0,19);
        chartEnd.value = new Date(hi).toISOString().slice(0,19);
    }
    async function request(method, body, params = {}) {
        const response = await fetch(makeUrl(params), {
            method, body, cache: "no-store",
            headers: {"X-CSRFToken": form.querySelector('input[name="csrfmiddlewaretoken"]')?.value || getCSRFToken(), "X-Requested-With": "XMLHttpRequest"}
        });
        let data;
        try { data = await response.json(); }
        catch { throw new Error(`Tide request failed (HTTP ${response.status}).`); }
        if (!response.ok || !data.ok) throw new Error(data.error || `HTTP ${response.status}`);
        return data;
    }
    function ensurePlotly() {
        if (window.Plotly?.newPlot) return Promise.resolve(window.Plotly);
        if (plotlyPromise) return plotlyPromise;
        // Load the installed Python Plotly package's local JS only if the
        // shared base template hasn't already provided Plotly.
        plotlyPromise = new Promise((resolve, reject) => {
            if (!root.dataset.plotlyAnchor) { reject(new Error("Plotly is unavailable. The CSV export is still available.")); return; }
            const script = document.createElement("script");
            script.src = new URL("../vendor/tide_plotly.min.js", new URL(root.dataset.plotlyAnchor, document.baseURI)).href;
            script.onload = () => window.Plotly?.newPlot ? resolve(window.Plotly) : reject(new Error("Plotly is unavailable. The CSV export is still available."));
            script.onerror = () => { script.remove(); reject(new Error("Plotly is unavailable. The CSV export is still available.")); };
            document.head.append(script);
        }).catch(err => { plotlyPromise = null; throw err; });
        return plotlyPromise;
    }
    function chartPalette() {
        const dark = document.documentElement.getAttribute("data-bs-theme") === "dark";
        return {ink:dark ? "#e2e8f0" : "#253345", grid:dark ? "#39495b" : "#e1e7ee", zero:dark ? "#92a2b7" : "#8997a5"};
    }
    function resizeChart() {
        if (!active() || !plot.data || !window.Plotly?.Plots?.resize || !plot.getClientRects().length) return;
        try {
            const result = window.Plotly.Plots.resize(plot);
            if (result?.catch) result.catch(() => {});
        } catch (_) {}
    }
    function applyChartTheme() {
        if (!active() || !plot.data || !window.Plotly?.relayout) return;
        const p = chartPalette();
        try {
            const result = window.Plotly.relayout(plot, {"font.color":p.ink,"xaxis.gridcolor":p.grid,
                "yaxis.gridcolor":p.grid,"yaxis.zerolinecolor":p.zero});
            if (result?.catch) result.catch(() => {});
        } catch (_) {}
    }
    async function loadChart() {
        chartPending = false;
        if (!prediction?.sample_count) return;
        if (!active()) { chartPending = true; return; }
        chartStatus.textContent = "Loading plot...";
        try {
            const data = await request("GET", undefined, {action:"chart",start:chartStart.value,end:chartEnd.value});
            await ensurePlotly();
            if (!active()) { chartPending = true; return; }
            if (!data.sample_count) {
                window.Plotly.purge(plot);
                chartStatus.textContent = "No tide samples in the requested range.";
                return;
            }
            const palette = chartPalette();
            await window.Plotly.newPlot(plot, [{
                x:data.x, y:data.y, type:"scattergl", mode:data.sample_count === 1 ? "markers" : "lines",
                connectgaps:false, line:{color:"#2878d7",width:1.5},
                hovertemplate:"%{x|%Y-%m-%d %H:%M:%S} UTC<br>Tide: %{y:.3f} m<extra></extra>"
            }], {
                margin:{l:60,r:16,t:12,b:50},
                font:{color:palette.ink}, paper_bgcolor:"rgba(0,0,0,0)", plot_bgcolor:"rgba(0,0,0,0)",
                xaxis:{type:"date",title:"Date/time (UTC)",showgrid:true,gridcolor:palette.grid},
                yaxis:{title:"Water level (m, MSL)",zeroline:true,zerolinecolor:palette.zero,gridcolor:palette.grid},
                dragmode:"zoom", hovermode:"closest"
            }, {responsive:true, displaylogo:false, scrollZoom:true});
            chartStatus.textContent = `${Number(data.sample_count).toLocaleString()} samples · drag to zoom · double-click to reset · hover for UTC and tide height`;
        } catch (err) {
            if (window.Plotly) window.Plotly.purge(plot);
            chartStatus.textContent = err.message || "Plot could not be loaded.";
        }
    }
    async function run(work) {
        if (busy) return;
        busy = true;
        syncControls();
        try { await work(); }
        catch (err) {
            notify(err.message || "Tide operation failed.", "danger");
            if (!ready) summary.textContent = "Could not load the tide database. Use Refresh to try again.";
        }
        finally {
            busy = false;
            syncControls();
            // A request may have completed while the tab was hidden. Delay
            // drawing until the user returns to the tab.
            if (chartPending && active() && ready && prediction?.sample_count) run(loadChart);
        }
    }
    async function mutate(body) {
        await run(async () => {
            notify("", "info");
            const data = await request("POST", body);
            render(data);
            const c = data.counts || {};
            if (data.operation.startsWith("delete")) {
                notify(`Deleted ${Number(c.deleted || 0).toLocaleString()} tide records.`, "success");
                deleteForm.reset();
            } else {
                notify(`Import complete: ${Number(c.added || 0).toLocaleString()} added, ${Number(c.updated || 0).toLocaleString()} updated, ${Number(c.unchanged || 0).toLocaleString()} unchanged, ${Number(c.deleted || 0).toLocaleString()} previous records removed.`, "success");
                form.reset();
                updateMode();
            }
            if (prediction?.sample_count) {
                setChartRange();
                await loadChart();
            }
        });
    }

    async function reload() {
        if (busy || !active()) return;
        ready = false; canEdit = false; prediction = null; chartPending = false;
        updateMode(); notify("");
        summary.textContent = "Loading...";
        gaps.classList.add("d-none");
        if (window.Plotly) window.Plotly.purge(plot);
        await run(async () => {
            render(await request("GET"));
            if (prediction?.sample_count) {
                setChartRange();
                await loadChart();
            }
        });
    }
    tab.addEventListener("shown.bs.tab", () => {
        if (!ready && !busy) reload();
        else if (chartPending && !busy) run(loadChart);
        else { applyChartTheme(); resizeChart(); }
    });
    refresh.addEventListener("click", reload);
    exportLink.addEventListener("click", e => {
        if (busy || !prediction?.sample_count) e.preventDefault();
    });
    new MutationObserver(applyChartTheme).observe(document.documentElement, {
        attributes:true, attributeFilter:["data-bs-theme"]
    });
    window.addEventListener("resize", resizeChart);
    // The professional splitter dispatches a resize when panel sizes change.
    mode.addEventListener("change", updateMode);
    form.addEventListener("submit", e => {
        e.preventDefault();
        if (busy || !canEdit || !form.reportValidity()) return;
        const replacing = mode.value === "replace";
        const prompt = replacing
            ? "Replace all currently loaded tide predictions with this file? Existing records will be removed."
            : "Merge this prediction file? Overlapping timestamps will use the new values; all other records are kept.";
        if (!window.confirm(prompt)) return;
        const body = new FormData(form);
        body.set("confirm", "1");
        mutate(body);
    });
    deleteForm.addEventListener("submit", e => {
        e.preventDefault();
        if (busy || !canEdit || !prediction || !deleteForm.reportValidity()) return;
        if (new Date(deleteStart.value + "Z") > new Date(deleteEnd.value + "Z")) {
            notify("Delete range start must be at or before end.", "danger"); return;
        }
        if (!window.confirm(`Delete tide samples from ${deleteStart.value} to ${deleteEnd.value} UTC, inclusive? SPS export will not interpolate across the resulting gap.`)) return;
        const body = new FormData();
        body.set("action","delete_range"); body.set("confirm","1");
        body.set("start",deleteStart.value); body.set("end",deleteEnd.value);
        mutate(body);
    });
    deleteAll.addEventListener("click", () => {
        if (busy || !canEdit || !prediction) return;
        if (!window.confirm(`Delete all ${prediction.sample_count.toLocaleString()} tide records for this project? This does not delete DSR or REC_DB data.`)) return;
        const body = new FormData();
        body.set("action","delete_all"); body.set("confirm","1");
        mutate(body);
    });
    chartForm.addEventListener("submit", e => {
        e.preventDefault();
        if (!busy && chartForm.reportValidity()) run(loadChart);
    });
    fullRange.addEventListener("click", () => {
        if (!busy && prediction?.sample_count) { setChartRange(true); run(loadChart); }
    });
    updateMode();
    syncControls();
    if (active()) reload();
}
if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initPreplotTideManager, {once:true});
} else {
    initPreplotTideManager();
}
