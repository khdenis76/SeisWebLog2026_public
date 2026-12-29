import { getCSRFToken } from "../../baseproject/js/csrf.js";
import { renderBokehInto } from "../../baseproject/js/renderBokeh.js";

// SWL GROUPED LINE QC V2 — only the currently visible leaf is requested.
export function initDSRLineQCTabs() {
  const root = document.getElementById("dsr-qc-root");
  const lineTab = document.getElementById("pills-line-tab");
  const linePane = document.getElementById("pills-line");
  if (!root || !lineTab || !root.dataset.plotItemUrl || root.dataset.groupedQcReady) return;
  root.dataset.groupedQcReady = "1";
  let line = null, pending = null, serial = 0, mapFull = false;
  const loaded = new Set();
  const leaves = [...root.querySelectorAll("[data-qc-plot-key]")];
  const slot = leaf => leaf.querySelector("[data-qc-target]") || leaf.querySelector("#dsr-table-body");
  const visible = () => lineTab.classList.contains("active") && (!linePane || linePane.classList.contains("active"));
  function activeLeaf() {
    const group = root.querySelector("#qcTabsContent > .tab-pane.active");
    if (!group) return null;
    return group.dataset.qcPlotKey ? group : group.querySelector("[data-qc-plot-key].active");
  }
  function theme() {
    const t = root.closest("[data-bs-theme]")?.getAttribute("data-bs-theme")
      || document.documentElement.getAttribute("data-bs-theme") || document.body?.getAttribute("data-bs-theme");
    return t === "dark" ? "dark" : "light";
  }
  function message(leaf, text, error=false, loading=false) {
    const el = slot(leaf);
    if (!el) return;
    el.replaceChildren();
    let container = el;
    if (el.tagName === "TBODY") {
      const tr = el.insertRow(), td = tr.insertCell();
      td.colSpan = 99; container = td;
    }
    const msg = document.createElement("div");
    msg.className = "p-2 " + (error ? "text-danger" : "text-muted");
    if (loading) {
      const spinner = document.createElement("span");
      spinner.className = "spinner-border spinner-border-sm me-2";
      spinner.setAttribute("aria-hidden","true");
      msg.append(spinner);
    }
    msg.append(document.createTextNode(text));
    if (error) {
      const retry=document.createElement("button");
      retry.type="button"; retry.className="btn btn-sm btn-outline-secondary ms-2";
      retry.textContent="Retry"; retry.addEventListener("click",()=>loadActive());
      msg.append(retry);
    }
    container.append(msg);
  }
  function cancelPending() {
    if (!pending) return;
    const old = pending;
    pending = null;
    clearTimeout(old.timer);
    old.controller.abort();
    // Remove the old unique Bokeh mount before it can paint over another line.
    if (!loaded.has(old.key)) message(old.leaf, "Open tab to load…");
  }
  function updateLabel() {
    let label = lineTab.querySelector("[data-selected-line-label]");
    if (!label) {
      const icon = lineTab.querySelector("i");
      label = document.createElement("span"); label.dataset.selectedLineLabel = "1";
      lineTab.replaceChildren(...(icon ? [icon,label] : [label]));
    }
    label.textContent = "LINE:" + (line || "");
  }
  async function loadActive() {
    const leaf = activeLeaf();
    if (!visible() || !line || !leaf) { cancelPending(); return; }
    const key = leaf.dataset.qcPlotKey;
    const serverKey=key==="map" && mapFull ? "map_full" : key;
    if (pending?.key === key && pending.line === line && pending.serverKey===serverKey) return;
    cancelPending();
    if (loaded.has(key)) return;
    const target = slot(leaf);
    if (!target) return;
    const request = { key, serverKey, line, leaf, controller: new AbortController() };
    pending = request;
    const current = () => pending === request && !request.controller.signal.aborted && line === request.line;
    message(leaf, "Loading " + leaf.dataset.qcLabel + " for line " + line + "…", false, true);
    request.timer=setTimeout(()=>{
      if (!current()) return;
      pending=null;
      request.controller.abort();
      message(leaf,"Plot loading timed out. Check the Django server log and retry.",true);
    },serverKey==="map_full" ? 180000 : 90000);
    try {
      const resp = await fetch(root.dataset.plotItemUrl, {
        method:"POST",headers:{"Content-Type":"application/json","X-CSRFToken":getCSRFToken(),
                              "X-Requested-With":"XMLHttpRequest"},
        body:JSON.stringify({line:request.line,plot_key:serverKey,color_scheme:theme(),fb_layout:key==="fbbullseye"?"responsive":undefined}),
        signal:request.controller.signal
      });
      let data;
      try {data=await resp.json();}
      catch (_) {throw new Error("Server returned HTTP "+resp.status+" instead of plot JSON. Check the Django log.");}
      if (!current()) return;
      if (!resp.ok || !data.ok) throw new Error(data.error || "Failed to load plot.");
      if (typeof data.html === "string" && key === "lineinfo") {
        target.innerHTML = data.html; // Trusted Django-rendered table rows.
      } else if (key === "fbbullseye" && Array.isArray(data.fb_items)) {
        // SWL FB RESPONSIVE V2: each Bokeh root has its own definite-size
        // native CSS grid cell. Browser zoom and workspace splitter reflow it.
        if (data.fb_items.length !== 3) throw new Error("Expected three First Break plots.");
        const intro = document.createElement("div");
        Object.assign(intro.style,{width:"100%",minWidth:"0",fontSize:"13px",lineHeight:"1.5",marginBottom:"8px"});
        intro.innerHTML = data.fb_intro || ""; // Escaped HTML from the Django view.
        const grid = document.createElement("div");
        grid.className = "swl-fb-responsive-grid";
        Object.assign(grid.style,{
          display:"grid", gridTemplateColumns:"repeat(auto-fit, minmax(min(100%, 320px), 1fr))",
          gap:"10px", width:"100%", minWidth:"0", maxWidth:"100%", alignItems:"start"
        });
        const mounts = data.fb_items.map(() => {
          const cell = document.createElement("div");
          Object.assign(cell.style,{
            position:"relative", width:"100%", minWidth:"0", minHeight:"330px",
            maxHeight:"650px", aspectRatio:"1 / 1.12", boxSizing:"border-box"
          });
          const mount = document.createElement("div");
          mount.id = "swl-line-fb-" + (++serial);
          Object.assign(mount.style,{
            position:"absolute", inset:"0", width:"100%", height:"100%", minWidth:"0", minHeight:"0"
          });
          cell.append(mount);
          grid.append(cell);
          return mount;
        });
        const statistics = document.createElement("div");
        Object.assign(statistics.style,{width:"100%",minWidth:"0",maxWidth:"100%"});
        statistics.innerHTML = data.fb_statistics || ""; // Escaped HTML from the Django view.
        target.replaceChildren(intro,grid,statistics);
        for (let i=0;i<mounts.length;i++) {
          if (!current()) break;
          if (window.Bokeh?.embed?.embed_item) {
            await window.Bokeh.embed.embed_item(data.fb_items[i], mounts[i].id);
          } else {
            await renderBokehInto(mounts[i].id, data.fb_items[i]);
          }
        }
      } else if (data.item) {
        const mount = document.createElement("div");
        mount.id = "swl-line-plot-" + (++serial);
        mount.style.width = "100%";
        // Maintain the available height for legacy stretch_both water/map plots.
        mount.style.minHeight = target.style.minHeight || "0";
        if (["water","recwater","map","ellipse"].includes(key)) mount.style.height = target.style.minHeight || "78vh";
        target.replaceChildren(mount);
        if (key==="map") {
          const controls=document.createElement("div"); controls.className="d-flex align-items-center gap-2 flex-wrap pb-2";
          const button=document.createElement("button"); button.type="button";
          button.className="btn btn-sm btn-outline-secondary";
          button.textContent=mapFull ? "Use quick track view" : "Load full Black Box track";
          const note=document.createElement("span"); note.className="small text-muted";
          note.textContent=mapFull ? "Full-resolution track" : "Quick track view · up to 12,000 regular samples plus station-time samples";
          button.addEventListener("click",()=>{
            mapFull=!mapFull; loaded.delete("map"); loadActive();
          });
          controls.append(button,note); target.prepend(controls);
        }
        if (window.Bokeh?.embed?.embed_item) {
          await window.Bokeh.embed.embed_item(data.item, mount.id);
        } else {
          await renderBokehInto(mount.id, data.item);
        }
      } else throw new Error("No plot or table returned.");
      if (current()) loaded.add(key);
    } catch (err) {
      if (current() && err.name !== "AbortError") message(leaf, err.message || "Unable to load plot.", true);
    } finally {
      clearTimeout(request.timer);
      if (pending === request) pending = null;
    }
  }
  // Select line immediately, including while another ROV main tab is open.
  document.addEventListener("click", event => {
    if (event.target.closest("input,button,a,select,textarea,label")) return;
    const tr = event.target.closest("tr.dsr-line[data-line], #dsrLineTable tr[data-line]");
    if (!tr) return;
    const selected = String(tr.dataset.line || "").trim();
    if (!selected) return;
    tr.parentElement?.querySelectorAll("tr.is-active").forEach(row=>row.classList.remove("is-active"));
    tr.classList.add("is-active");
    tr.querySelector("i.dsr-line-click")?.classList.remove("d-none");
    if (line !== selected || !pending) {
      cancelPending();
      if (line !== selected) mapFull=false;
      line = selected;
      loaded.clear();
      leaves.forEach(leaf=>message(leaf,"Open tab to load…"));
    }
    updateLabel();
    loadActive();
  });
  document.addEventListener("shown.bs.tab", event => {
    if (event.target === lineTab || root.contains(event.target)) loadActive();
    else if (!visible()) cancelPending();
  });
  // Also support an explicit refresh after a data import; tab revisits remain cached.
  root.addEventListener("swl:refresh-line-qc", () => {
    cancelPending(); loaded.clear(); leaves.forEach(leaf=>message(leaf,"Open tab to load…")); loadActive();
  });
  leaves.forEach(leaf=>message(leaf,"Select a line…"));
}
