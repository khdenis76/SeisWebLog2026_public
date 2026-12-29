/* SeisWebLog — scoped Project Overview theme + basemap switch. */
(() => {
  "use strict";
  const PREFIX = "swl_overview_";
  const storageKey = "swl.rov.overview.tiles";
  const palette = {
    light: { bg:"#ffffff", text:"#253347", grid:"#dce4ed", border:"#bcc8d6", legend:"#ffffff", muted:"#536478" },
    dark: { bg:"#202a37", text:"#e3ebf5", grid:"#3e4c60", border:"#53647a", legend:"#202a37", muted:"#afbdce" }
  };
  const sections = {
    progress: "rov-progress-map-target",
    deployment: "daily-dep-container",
    recovery: "daily-rec-container"
  };
  const bokehState = new WeakMap();
  const plotlyState = new WeakMap();
  const pieOriginals = new WeakMap();
  const pieRuntime = new WeakMap();
  const pieWorking = new WeakSet();
  function isVisible(el) {
    return !!el && el.isConnected && el.getClientRects().length>0 && el.clientWidth>0 && el.clientHeight>0;
  }
  function pieError(host,text) {
    const msg=document.createElement("div");msg.className="alert alert-warning m-2";msg.textContent=text;
    host.replaceChildren(msg);
  }
  // Embedded JSON is inert. The two charts use the already-loaded page runtime
  // and are created only when their overview pane is visible.
  function mountPie(host,id) {
    const plot=host.querySelector("[data-swl-pie-graph]");
    if (!plot) return host.querySelector(".js-plotly-plot");
    if (plot.dataset.swlPieInit==="ready") return plot;
    if (plot.dataset.swlPieInit==="working" || plot.dataset.swlPieInit==="failed") return null;
    const api=window.Plotly, source=host.querySelector("script[type='application/json']");
    if (!api?.newPlot || !source) return null;
    plot.dataset.swlPieInit="working";
    try {
      let fig=JSON.parse(source.textContent);
      if (typeof fig==="string") fig=JSON.parse(fig);
      if (!fig || !Array.isArray(fig.data)) {
        pieError(host,fig?.message || "No production chart data available.");
        return null;
      }
      pieRuntime.set(plot,api);
      Promise.resolve(api.newPlot(plot,fig.data,fig.layout || {},{responsive:true})).then(()=>{
        plot.dataset.swlPieInit="ready"; schedule(false);
      },error=>{
        plot.dataset.swlPieInit="failed";
        pieError(host,"Unable to draw production chart. Refresh the page to retry.");
        console.warn("ROV overview pie initialization:",error);
      });
    } catch(error) {
      plot.dataset.swlPieInit="failed";
      pieError(host,"Unable to read production chart data.");
      console.warn("ROV overview pie initialization:",error);
    }
    return null;
  }
  const originalColors = new WeakMap();
  let tilesEnabled = true;
  try { tilesEnabled = localStorage.getItem(storageKey) !== "off"; } catch (_) {}
  let panel, tileToggle;
  let frame = 0, retryTimer = 0, remainingRetries = 0;

  function theme() {
    const own = panel && panel.closest("[data-bs-theme]");
    const value = own?.getAttribute("data-bs-theme") ||
      document.documentElement.getAttribute("data-bs-theme") ||
      document.body?.getAttribute("data-bs-theme") || "light";
    return value === "dark" ? "dark" : "light";
  }

  function set(model, props) {
    if (!model) return;
    const changes = {};
    for (const [key, value] of Object.entries(props)) {
      if (key in model && model[key] !== value) changes[key] = value;
    }
    if (!Object.keys(changes).length) return;
    if (typeof model.setv === "function") model.setv(changes);
    else Object.assign(model, changes);
  }

  // Recolor only fixed literal dark colors, never mapped/field values.
  // Restore the exact originals when returning to Light mode.
  function contrastGlyph(glyph, mode) {
    if (!glyph || typeof glyph !== "object") return;
    if (!originalColors.has(glyph)) {
      const colors = {};
      for (const prop of ["line_color", "fill_color", "text_color"]) {
        if (!(prop in glyph)) continue;
        const old = glyph[prop];
        const raw = typeof old === "string" ? old : old?.value;
        if (typeof raw !== "string") continue;
        const color = raw.toLowerCase();
        const swap = {
          "black":"#d6e0ec", "#000":"#d6e0ec", "#000000":"#d6e0ec",
          "#111111":"#d6e0ec", "blue":"#659cff", "#0000ff":"#659cff",
          "#00f":"#659cff", "navy":"#83b0ff"
        }[color];
        if (swap) colors[prop] = { old, dark: swap };
      }
      originalColors.set(glyph, colors);
    }
    const values = {};
    for (const [prop, pair] of Object.entries(originalColors.get(glyph))) {
      values[prop] = mode === "dark" ? pair.dark : pair.old;
    }
    set(glyph, values);
  }

  function stylePlot(plot, mode) {
    const c = palette[mode];
    set(plot, {
      background_fill_color: c.bg, border_fill_color: c.bg,
      outline_line_color: c.border
    });
    set(plot.title, {text_color:c.text});
    for (const model of [...(plot.above || []), ...(plot.below || []),
      ...(plot.left || []), ...(plot.right || []), ...(plot.center || [])]) {
      set(model, {
        axis_line_color:c.border, major_tick_line_color:c.border,
        minor_tick_line_color:c.border, major_label_text_color:c.text,
        axis_label_text_color:c.text, grid_line_color:c.grid,
        minor_grid_line_color:c.grid, label_text_color:c.text,
        title_text_color:c.text, background_fill_color:c.legend,
        border_line_color:c.border
      });
    }
    // Apply to the actual glyphs (not data sources) including selection variants.
    for (const renderer of plot.renderers || []) {
      for (const key of ["glyph", "selection_glyph", "nonselection_glyph", "muted_glyph", "hover_glyph"])
        contrastGlyph(renderer[key], mode);
    }
  }

  function styleTiles(plot, mode) {
    const renderers = (plot.renderers || []).filter(r => r.name?.startsWith(PREFIX + "tile_"));
    const darkIndices = new Set(renderers.filter(r => r.name.startsWith(PREFIX + "tile_dark_"))
      .map(r => r.name.split("_").pop()));
    for (const tile of renderers) {
      const index = tile.name.split("_").pop();
      const dark = tile.name.startsWith(PREFIX + "tile_dark_");
      const show = tilesEnabled && (dark ? mode === "dark" : mode !== "dark" || !darkIndices.has(index));
      set(tile, {visible:show});
    }
    return { available:renderers.length > 0, dark:darkIndices.size > 0 };
  }

  function documentsFor(host) {
    const bk = window.Bokeh;
    if (!bk || !host) return [];
    // Prefer the currently mounted Bokeh root. The upload refresh can leave
    // older standalone documents in Bokeh.documents.
    const idx = bk.index;
    let views = [];
    if (idx && typeof idx.values === "function") views = Array.from(idx.values());
    else if (idx) views = Object.values(idx);
    const live = views.filter(v => v?.el && host.contains(v.el))
      .map(v => v.model?.document).filter(Boolean);
    if (live.length) return [...new Set(live)];
    const ids = [...host.querySelectorAll("[data-root-id]")].map(el => el.dataset.rootId);
    const docs = Array.from(bk.documents || []).reverse();
    if (ids.length) {
      const matching = docs.filter(doc => ids.some(id => doc.get_model_by_id?.(id)));
      if (matching.length) return matching;
    }
    // Bokeh.embed.embed_item may not leave a data-root-id marker.
    return docs;
  }

  function syncBokeh(section, mode) {
    const host = document.getElementById(sections[section]);
    if (!host || !isVisible(host)) return true;
    for (const doc of documentsFor(host)) {
      if (!doc.get_model_by_name?.(PREFIX + section + "_root")) continue;
      let tileInfo = null;
      for (let i = 0; i < 100; i++) {
        const plot = doc.get_model_by_name(PREFIX + section + "_plot_" + i);
        if (!plot) break;
        const prev = bokehState.get(plot);
        if (prev !== mode) {
          stylePlot(plot, mode);
          bokehState.set(plot, mode);
        }
        if (section === "progress") tileInfo = styleTiles(plot, mode);
      }
      if (section === "progress") {
        const available = tileInfo?.available === true;
        tileToggle = doc.get_model_by_name(PREFIX + "tile_toggle");
        if (tileToggle) {
          set(tileToggle, {
            disabled: !available, active: tilesEnabled,
            button_type: available && tilesEnabled ? "primary" : "default",
            label: !available ? "No basemap" :
              tilesEnabled ? "Basemap tiles: On" : "Basemap tiles: Off"
          });
        }
      }
      return true;
    }
    return false;
  }

  const rovPalette = [
    "#0284c7", "#ea580c", "#16a34a", "#dc2626", "#7c3aed",
    "#0891b2", "#db2777", "#a16207", "#4f46e5", "#059669"
  ];

  const escapeText = value => String(value ?? "").replace(/&/g,"&amp;")
    .replace(/</g,"&lt;").replace(/>/g,"&gt;").replace(/"/g,"&quot;");
  const formatCount = value => Number(value).toLocaleString("en-GB", {maximumFractionDigits:0});
  const formatPct = (value, base) => base > 0 ? (100 * value / base).toFixed(1) + "%" : "—";

  function contrastingText(hex) {
    const rgb = hex.slice(1).match(/../g).map(x => parseInt(x,16)/255)
      .map(v => v<=0.04045 ? v/12.92 : ((v+0.055)/1.055)**2.4);
    const lum = rgb[0]*0.2126 + rgb[1]*0.7152 + rgb[2]*0.0722;
    // Maximise contrast with an explicit near-black/white label for every sector.
    return lum > 0.179 ? "#0b1220" : "#ffffff";
  }

  function pieModel(plot, id) {
    if (pieOriginals.has(plot)) return pieOriginals.get(plot);
    const index = plot.data?.findIndex(t => t.type === "sunburst") ?? -1;
    if (index < 0) return null;
    const trace = plot.data[index];
    const labels = Array.from(trace.labels || []);
    const parents = Array.from(trace.parents || []);
    const values = Array.from(trace.values || [], Number);
    const root = parents.findIndex(p => p === "" || p == null);
    if (root < 0 || !labels.length || labels.length !== values.length) return null;
    const children = labels.map((_,i)=>i).filter(i => parents[i] === labels[root]);
    const remaining = children.find(i => /remain|pending|not (?:deployed|recovered)/i.test(labels[i])) ?? -1;
    const total = children.find(i => i !== remaining) ?? -1;
    if (total < 0) return null;
    const rovs = labels.map((_,i)=>i).filter(i=>parents[i]===labels[total]);
    // When production exceeds baseline the sunburst root value is max(total,baseline).
    // Recover the real baseline from the original server annotation, not that root.
    const originalText = plot.layout?.annotations?.[0]?.text || "";
    const pieces = originalText.split(/<br\s*\/?>/i).map(v=>v.replace(/<[^>]*>/g,"").trim());
    const baselineText = pieces[1]?.replace(/[,\s]/g,"");
    const declaredBaseline = baselineText && /^\d+(?:\.\d+)?$/.test(baselineText) ? Number(baselineText) : NaN;
    const baseline = Number.isFinite(declaredBaseline) ? declaredBaseline : values[root];
    const title = id === "dep-pie-container" ? "Deployment" : "Recovery";
    const model = {index,labels,values,root,total,remaining,rovs,baseline,title,
      traceNames:plot.data.map(t=>String(t.name || ""))};
    pieOriginals.set(plot,model);
    return model;
  }

  function syncPie(id, mode) {
    const host = document.getElementById(id);
    if (!host || !isVisible(host)) return true;
    const plot = mountPie(host,id);
    if (!plot) {
      // Failed/empty charts have a visible error, and must never trigger retries.
      return !host.querySelector("[data-swl-pie-graph]") || !!host.querySelector("[data-swl-pie-graph]")?.dataset.swlPieInit;
    }
    const api=pieRuntime.get(plot) || window.Plotly;
    if (!plot.layout || !plot._fullLayout || !api?.update) return false;
    if (pieWorking.has(plot) || plotlyState.get(plot) === mode) return true;
    const c = palette[mode];
    const pie = pieModel(plot,id);
    const base = {
      paper_bgcolor:c.bg, plot_bgcolor:c.bg, "font.color":c.text,
      "title.font.color":c.text, "legend.font.color":c.text,
      "legend.bgcolor":c.bg, "hoverlabel.bgcolor":c.legend,
      "hoverlabel.font.color":c.text, "hoverlabel.bordercolor":c.border
    };
    let dataUpdates = {}, updates = base;
    if (pie) {
      const {index,labels,values,root,total,remaining,rovs,baseline,title,traceNames} = pie;
      const colors = labels.map(() => "#64748b");
      colors[root] = mode === "dark" ? "#202a37" : "#ffffff";
      colors[total] = title === "Deployment" ? "#1d4ed8" : "#047857";
      if (remaining >= 0) colors[remaining] = mode === "dark" ? "#64748b" : "#7c8fa6";
      rovs.forEach((i,j)=>{ colors[i]=rovPalette[j%rovPalette.length]; });
      const sectorText = colors.map(contrastingText);
      const totalValue = values[total];
      const remainingValue = remaining >= 0 ? values[remaining] : Math.max(0,baseline-totalValue);
      const over = Math.max(0,totalValue-baseline);
      const mainSummary = "<b>" + escapeText(labels[total]) + "</b> " + formatCount(totalValue) +
        " (" + formatPct(totalValue,baseline) + ")";
      const restSummary = over > 0 ?
        "<b>Over baseline</b> " + formatCount(over) :
        "<b>Remaining</b> " + formatCount(remainingValue) + " (" + formatPct(remainingValue,baseline) + ")";
      const annotations = [
        {text:escapeText(labels[root])+"<br><b>"+formatCount(baseline)+"</b>",x:.5,y:.61,xref:"paper",yref:"paper",
          showarrow:false,align:"center",xanchor:"center",yanchor:"middle",
          font:{size:14,color:c.text,family:"Arial, sans-serif"}},
        {text:mainSummary+"<br>"+restSummary,x:.5,y:.145,xref:"paper",yref:"paper",
          showarrow:false,align:"center",xanchor:"center",yanchor:"middle",
          font:{size:13,color:c.text,family:"Arial, sans-serif"}}
      ];
      updates = {...base, annotations, "title.font.size":20,
        "uniformtext.minsize":11,"uniformtext.mode":"hide",
        "legend.font.size":11,"legend.y":.033,"legend.yanchor":"middle",
        "legend.x":.5,"legend.xanchor":"center","margin.b":18};
      const forSun = value => plot.data.map((_,i)=>i===index ? value : undefined);
      const nameIndex = name => labels.indexOf(name);
      // One Plotly.update keeps geometry, percentages and all legend swatches in sync.
      dataUpdates = {
        "marker.colors":forSun(colors),
        "marker.line.color":forSun(c.bg),
        "marker.line.width":forSun(2),
        "leaf.opacity":forSun(1),
        "insidetextfont.color":forSun(sectorText),
        "insidetextfont.size":forSun(12),
        "insidetextorientation":forSun("auto"),
        "domain.y":forSun([.24,.98]),
        "marker.color":plot.data.map((t,i)=>{
          const j=nameIndex(traceNames[i]);
          return i!==index && t.type==="scatter" && j>=0 ? colors[j] : undefined;
        }),
        "name":plot.data.map((t,i)=>{
          if (i===index || t.type!=="scatter") return undefined;
          const name = traceNames[i], j=nameIndex(name);
          return rovs.includes(j) ? name+" · "+formatCount(values[j])+" ("+formatPct(values[j],baseline)+")" : name;
        })
      };
    }
    plotlyState.set(plot,mode); // Remember failed attempts too; no redraw/retry storm.
    pieWorking.add(plot);
    try {
      Promise.resolve(api.update(plot,dataUpdates,updates)).catch(error => {
        console.warn("ROV overview pie theme:",error);
      }).finally(()=>{
        pieWorking.delete(plot);
        if (theme()!==mode && isVisible(host)) schedule(false);
      });
    } catch (error) {
      pieWorking.delete(plot);
      console.warn("ROV overview pie theme:",error);
    }
    return true;
  }

  function sync() {
    frame = 0;
    const mode = theme();
    panel.dataset.swlOverviewTheme = mode;
    let ready = true;
    for (const section of Object.keys(sections)) {
      try { ready = syncBokeh(section, mode) && ready; }
      catch (e) { ready = false; console.warn("ROV overview plot theme:", e); }
    }
    for (const id of ["dep-pie-container", "rec-pie-container"]) {
      try { ready = syncPie(id, mode) && ready; }
      catch (e) { ready = false; console.warn("ROV overview pie theme:", e); }
    }
    clearTimeout(retryTimer);
    if (!ready && remainingRetries-- > 0) retryTimer = setTimeout(() => schedule(false), 250);
  }
  function schedule(retry = true) {
    if (retry) remainingRetries = 40;
    if (!frame) frame = requestAnimationFrame(sync);
  }

  function init() {
    panel = document.getElementById("rov-overview-tab-content");
    if (!panel) return;
    document.addEventListener("swl:overview-tile-toggle", event => {
      if (!tileToggle || event.detail?.id !== tileToggle.id || tileToggle.disabled) return;
      const active = event.detail.active === true;
      if (active === tilesEnabled) return;
      tilesEnabled = active;
      try { localStorage.setItem(storageKey, tilesEnabled ? "on" : "off"); } catch (_) {}
      schedule();
    });
    const appearance = new MutationObserver(() => schedule());
    for (const element of [document.documentElement, document.body, panel.closest("#rov-workspace")].filter(Boolean))
      appearance.observe(element, {attributes:true, attributeFilter:["data-bs-theme"]});
    // Only observe the embedding hosts, not chart SVG/canvas mutations.
    const embeds = new MutationObserver(() => schedule());
    for (const id of [...Object.values(sections), "dep-pie-container", "rec-pie-container"]) {
      const host = document.getElementById(id);
      if (host) embeds.observe(host, {childList:true});
    }
    document.addEventListener("shown.bs.tab", () => {
      if (isVisible(panel)) schedule();
    });
    window.addEventListener("load",()=>schedule(),{once:true});
    document.addEventListener("swl:overview-plot-ready", () => schedule());
    schedule();
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init, {once:true});
  else init();
})();
