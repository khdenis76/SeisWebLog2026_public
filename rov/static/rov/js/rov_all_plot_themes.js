/* SeisWebLog ROV interactive plot theme controller. Scope: ROV workspace + tide modal.
   No data reloads, range changes, visibility changes or edits to measurement data. */
(() => {
  "use strict";
  const palettes = {
    light: {bg:"#ffffff",fg:"#25354b",grid:"#e1e7ee",border:"#b9c6d5",panel:"#f5f7fa",input:"#ffffff"},
    dark:  {bg:"#19232f",fg:"#e3eaf3",grid:"#39495b",border:"#586a7e",panel:"#202d3b",input:"#243344"}
  };
  const bokehState = new WeakMap(), propertyState = new WeakMap(), divState = new WeakMap();
  const plotlyState = new WeakMap(), rootState = new WeakMap();
  let workspace, tide, overviewManaged, timer, retryTimer, canvasCtx;
  const overviewSelector = "#rov-progress-map-target,#progress-map-container,#daily-dep-container,#daily-rec-container,#dep-pie-container,#rec-pie-container";
  const has = (m,k) => m != null && typeof m === "object" && k in m;
  const type = m => String(m?.type || m?.constructor?.__name__ || m?.constructor?.name || "");
  function scheme(el) {
    const v = el?.closest?.("[data-bs-theme]")?.getAttribute("data-bs-theme")
      || document.documentElement.getAttribute("data-bs-theme")
      || document.body?.getAttribute("data-bs-theme");
    return v === "dark" ? "dark" : "light";
  }
  function scope(el) {
    if (!el?.isConnected) return null;
    if (workspace?.contains(el)) return workspace;
    if (tide?.contains(el)) return tide;
    return null;
  }
  function managed(el) {
    // Preserve the specialist progress-map basemap switch and sunburst palettes.
    return Boolean(overviewManaged && el?.closest?.("#pills-project-overview") && el.closest(overviewSelector));
  }
  function set(m, props) {
    if (!m || typeof m !== "object") return;
    const change = {};
    for (const [key,value] of Object.entries(props))
      if (has(m,key) && m[key] !== value) change[key] = value;
    if (Object.keys(change).length) {
      if (typeof m.setv === "function") m.setv(change);
      else Object.assign(m,change);
    }
  }
  function rgb(value) {
    if (typeof value !== "string") return null;
    let s = value.trim().toLowerCase();
    if (!s || s === "transparent" || s === "none" || s.startsWith("var(")) return null;
    if (/^#[0-9a-f]{3}$/.test(s)) s = "#"+s.slice(1).split("").map(c=>c+c).join("");
    if (/^#[0-9a-f]{6}$/.test(s)) return [1,3,5].map(i=>parseInt(s.slice(i,i+2),16));
    // CSS canvas normalization handles named colors without modifying the DOM.
    if (!canvasCtx) canvasCtx = document.createElement("canvas").getContext("2d");
    if (!canvasCtx) return null;
    canvasCtx.fillStyle = "#010203";
    canvasCtx.fillStyle = s;
    const a = canvasCtx.fillStyle;
    canvasCtx.fillStyle = "#040506";
    canvasCtx.fillStyle = s;
    const b = canvasCtx.fillStyle;
    if (a !== b) return null;
    if (/^#[0-9a-f]{6}$/i.test(a)) return [1,3,5].map(i=>parseInt(a.slice(i,i+2),16));
    const parts = /^rgba?\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)(?:\s*,\s*([\d.]+))?\s*\)$/.exec(a);
    if (parts && (parts[4] === undefined || +parts[4] === 1)) return parts.slice(1,4).map(Number);
    return null; // preserve alpha and complex/field-based colors
  }
  function luminance(c) {
    return c.map(v=>v/255).map(v=>v<=.04045 ? v/12.92 : ((v+.055)/1.055)**2.4)
      .reduce((sum,x,i)=>sum+x*[.2126,.7152,.0722][i],0);
  }
  function ratio(c,b) {
    const a=luminance(c), z=luminance(b);
    return (Math.max(a,z)+.05)/(Math.min(a,z)+.05);
  }
  const hex = c => "#"+c.map(v=>Math.round(v).toString(16).padStart(2,"0")).join("");
  function contrast(value, mode, minimum=3, background) {
    const fg=rgb(value), bg=rgb(background || palettes[mode].bg);
    if (!fg || !bg || ratio(fg,bg)>=minimum) return value;
    // Change brightness only as required. Preserve series hue and QC colors.
    const toward = luminance(bg)<.35 ? 255 : 0;
    for (let n=1;n<=20;n++) {
      const color=fg.map(v=>v+(toward-v)*n/20);
      if (ratio(color,bg)>=minimum) return hex(color);
    }
    return hex([toward,toward,toward]);
  }
  function literal(value, mode, minimum) {
    if (typeof value==="string") return contrast(value,mode,minimum);
    // Bokeh value spec: don't touch field, expr or transform specs and mappings.
    if (value && typeof value==="object" && typeof value.value==="string" &&
          !value.field && !value.expr && !value.transform) {
      const c=contrast(value.value,mode,minimum);
      return c===value.value ? value : {...value,value:c};
    }
    return value;
  }
  function glyphColor(model,key,mode,min) {
    if (!has(model,key)) return;
    let state = propertyState.get(model);
    if (!state) propertyState.set(model,state={});
    const now=model[key];
    let saved=state[key];
    if (!saved || (now!==saved.last && now!==saved.original)) {
      // Respect user/application color changes after the initial render.
      state[key]=saved={original:now,last:now};
    }
    const value=literal(saved.original,mode,min);
    set(model,{[key]:value});
    saved.last=model[key];
  }
  function recolorGlyph(model,mode) {
    if (!model || typeof model !== "object") return;
    for (const [k,m] of [["line_color",3],["fill_color",2.4],["text_color",4.5],["hatch_color",3]])
      glyphColor(model,k,mode,m);
  }
  function styleDiv(m,mode) {
    if (typeof m.text!=="string" || !has(m,"styles")) return;
    if (!/Div|Paragraph|PreText/i.test(type(m)) && !has(m,"render_as_text")) return;
    const c=palettes[mode];
    // Bokeh's static summary boxes have hard-coded light inline backgrounds.
    let saved=divState.get(m);
    if (!saved || (m.text!==saved.last && m.text!==saved.original))
      divState.set(m,saved={original:m.text,last:m.text,styles:m.styles});
    const template=document.createElement("template");
    template.innerHTML=saved.original;
    // Do not rebuild interactive widgets, scripts, embedded SVG or charts.
    if (!template.content.querySelector("button,input,select,textarea,script,iframe,svg,canvas,video,audio")) {
      for (const node of template.content.querySelectorAll("[style]")) {
        const s=node.style;
        let raw=s.getPropertyValue("background-color") || s.getPropertyValue("background");
        const color=rgb(raw);
        if (color) {
          // Tint colored summary/status backgrounds; neutral backgrounds use the panel color.
          const opposite = mode==="dark" ? luminance(color)>.30 : luminance(color)<.22;
          if (opposite) {
            const base=rgb(c.panel);
            const saturation=Math.max(...color)-Math.min(...color);
            const adjusted=saturation<18 ? c.panel : hex(base.map((v,i)=>v*.88+color[i]*.12));
            s.setProperty("background-color",adjusted);
          }
        }
        const text=s.getPropertyValue("color");
        if (text) s.setProperty("color",contrast(text,mode,4.5,s.getPropertyValue("background-color")||c.bg));
        const border=s.getPropertyValue("border-color");
        if (border && rgb(border)) s.setProperty("border-color",contrast(border,mode,2.2));
      }
      const converted=template.innerHTML;
      // Use original bytes on the mode where no conversion was necessary.
      set(m,{text:converted});
      saved.last=m.text;
    }
    if (saved.styles && typeof saved.styles.setv==="function") {
      set(saved.styles,{color:c.fg});
      return;
    }
    const styles=saved.styles instanceof Map ? Object.fromEntries(saved.styles) :
      (saved.styles && typeof saved.styles==="object" ? {...saved.styles} : {});
    if (!styles.color || typeof styles.color==="string") styles.color=c.fg;
    set(m,{styles});
  }
  // SWL BBOX WIDGET THEMES V1 — scoped to the Black Box QC plot tab.
  const bboxStyles = new WeakMap();
  const bboxScope = el => Boolean(el?.closest?.("#pills-bbox,#bboxPlotsTabsContent"));
  const bboxText = m => typeof m.text === "string" &&
    (/Div|Paragraph|PreText/i.test(type(m)) || has(m,"render_as_text"));
  function bboxTextColor(value,mode,bg) {
    const color=rgb(value);
    if (!color) return value;
    if (mode==="dark" && Math.max(...color)-Math.min(...color)<35) {
      return luminance(color)<.20 ? palettes.dark.fg : "#b7c6d6";
    }
    // Keep the sensor identity (blue, orange, green, etc.) and warning hues.
    return contrast(value,mode,mode==="dark"?6:4.5,bg);
  }
  function bboxSurface(value,mode) {
    const color=rgb(value);
    if (!color) return value;
    return (mode==="dark" && luminance(color)>.30) ||
           (mode==="light" && luminance(color)<.22)
      ? palettes[mode].panel : value;
  }
  function bboxBorder(value,mode) {
    if (mode!=="dark" || typeof value!=="string") return value;
    const s=document.createElement("span").style;
    s.border=value;
    return s.borderColor && rgb(s.borderColor)
      ? value.replace(/(?:#[0-9a-f]{3,8}\b|rgba?\([^)]*\)|\b(?:white|black|gray|grey|lightgray|lightgrey)\b)/i,palettes.dark.border)
      : value;
  }
  function bboxBox(m,mode) {
    if (!has(m,"styles")) return;
    const c=palettes[mode], current=m.styles;
    const isModel=current && typeof current.setv==="function";
    const fromStyles=() => {
      if (isModel) {
        const props={};
        for(const name of ["background","background_color","color","border","border_color"])
          if(has(current,name) && current[name]!=null) props[name]=current[name];
        return props;
      }
      return current instanceof Map ? Object.fromEntries(current) :
        current && typeof current==="object" ? {...current} : {};
    };
    let saved=bboxStyles.get(m);
    if (!saved || saved.last!==current) {
      saved={original:fromStyles(),last:current};
      bboxStyles.set(m,saved);
    }
    const result={...saved.original};
    for (const name of ["background","background-color","background_color"])
      if (name in result) result[name]=bboxSurface(result[name],mode);
    for (const name of ["border-color","border_color"])
      if (mode==="dark" && rgb(result[name])) result[name]=c.border;
    if ("border" in result) result.border=bboxBorder(result.border,mode);
    if (result.color) result.color=bboxTextColor(result.color,mode,c.panel);
    else if (bboxText(m)) result.color=c.fg;
    if (isModel) {set(current,result);return;}
    // Preserve Bokeh's native mapping representation and all non-color styles.
    if (Object.keys(result).length)
      set(m,{styles:current instanceof Map ? new Map(Object.entries(result)) : result});
    saved.last=m.styles;
  }
  function bboxDiv(m,mode) {
    if (!bboxText(m)) return;
    const c=palettes[mode];
    let saved=divState.get(m);
    if (!saved || (m.text!==saved.last && m.text!==saved.original))
      divState.set(m,saved={original:m.text,last:m.text,styles:m.styles});
    const template=document.createElement("template");
    template.innerHTML=saved.original;
    // Never recreate controls, scripts, or embedded plots from HTML.
    if (m.render_as_text || template.content.querySelector("button,input,select,textarea,script,iframe,svg,canvas,video,audio")) return;
    for(const node of template.content.querySelectorAll("[style]")) {
      const s=node.style;
      const raw=s.getPropertyValue("background-color") || s.getPropertyValue("background");
      if (rgb(raw)) {
        // The little solid strips in the shared legend are series swatches,
        // not backgrounds. Keep the hue matched to its graph.
        const swatch=node.tagName==="SPAN" && s.display==="inline-block" &&
          parseFloat(s.height)>0 && parseFloat(s.height)<=8 && !node.textContent.trim();
        const color=swatch ? contrast(raw,mode,3,c.bg) : bboxSurface(raw,mode);
        if(color!==raw) s.setProperty("background-color",color);
      }
      const fg=s.getPropertyValue("color");
      if(fg) s.setProperty("color",bboxTextColor(fg,mode,c.panel));
      if(mode==="dark") {
        const border=s.getPropertyValue("border-color");
        if(rgb(border)) s.setProperty("border-color",c.border);
      }
    }
    set(m,{text:template.innerHTML});
    saved.last=m.text;
  }

  function styleModel(m,mode,bbox=false) {
    const c=palettes[mode], t=type(m);
    // Bokeh plots, including maps, histograms, shared-axis layouts.
    if (has(m,"renderers") && has(m,"x_range") && has(m,"background_fill_color")) {
      set(m,{background_fill_color:c.bg,border_fill_color:c.bg,outline_line_color:c.border});
      set(m.title,{text_color:c.fg});
      for (const r of m.renderers || []) {
        for (const key of ["glyph","selection_glyph","nonselection_glyph","muted_glyph","hover_glyph"])
          recolorGlyph(r?.[key],mode);
      }
    }
    set(m,{axis_line_color:c.border,major_tick_line_color:c.border,minor_tick_line_color:c.border,
      major_label_text_color:c.fg,axis_label_text_color:c.fg,grid_line_color:c.grid,minor_grid_line_color:c.grid,
      label_text_color:c.fg,title_text_color:c.fg,bar_line_color:c.border,
      group_text_color:c.fg,separator_line_color:c.border});
    if (/Legend|ColorBar|Title|Tooltip/i.test(t)) {
      set(m,{background_fill_color:c.panel,border_line_color:c.border,inactive_fill_color:c.bg});
    }
    // LabelSet text can be a data field; preserve mapped values.
    if (/Label|Title|Span|Arrow|Head/i.test(t)) {
      glyphColor(m,"text_color",mode,4.5);
      glyphColor(m,"line_color",mode,3);
      if (/Label/i.test(t)) set(m,{background_fill_color:c.panel,border_line_color:c.border});
    }
    if (/GlyphRenderer/i.test(t))
      for (const key of ["glyph","selection_glyph","nonselection_glyph","muted_glyph","hover_glyph"])
        recolorGlyph(m[key],mode);
    if (bbox) {bboxBox(m,mode);bboxDiv(m,mode);} else styleDiv(m,mode);
  }

  function models(root) {
    // BokehJS 3.x models offer references(); explicit traversal covers layout
    // children on versions lacking the public convenience method.
    const seen=new Set([root]), todo=[root];
    try {
      const refs=root.references?.();
      if (refs && typeof refs[Symbol.iterator]==="function") for (const r of refs) if (r) seen.add(r);
    } catch (_) {}
    const keys=["children","tabs","child","renderers","above","below","left","right","center","title","toolbar",
      "items","glyph","selection_glyph","nonselection_glyph","muted_glyph","hover_glyph","head","start","end"];
    function enqueue(v) {
      if (Array.isArray(v)) { for (const o of v) enqueue(o); return; }
      if (!v || typeof v!=="object" || seen.has(v)) return;
      seen.add(v); todo.push(v);
    }
    while(todo.length) {
      const m=todo.pop();
      for (const k of keys) if (has(m,k)) enqueue(m[k]);
    }
    return seen;
  }
  function roots() {
    const B=window.Bokeh, out=new Map();
    if (!B) return out;
    function add(model,el) {
      if (model && scope(el) && !managed(el)) out.set(model,el);
    }
    const idx=B.index;
    let views=[];
    try {
      if (idx && typeof idx.values==="function") views=Array.from(idx.values());
      else if (idx) views=Object.values(idx);
      for (const view of views) add(view?.model,view?.el);
    } catch (_) {}
    for (const host of [workspace,tide].filter(Boolean)) {
      const holders=host.querySelectorAll("[data-root-id]");
      for (const el of holders) {
        if (managed(el)) continue;
        const id=el.getAttribute("data-root-id");
        if (!id) continue;
        for (const doc of B.documents || []) {
          try {
            const m=doc.get_model_by_id?.(id);
            if (m) {add(m,el);break;}
          } catch (_) {}
        }
      }
    }
    return out;
  }

  function widgetStyle(el,mode) {
    // Local shadow styles for Bokeh toolbars and widgets; never invert plot imagery.
    const c=palettes[mode];
    const css=`:host { color-scheme:${mode}; color:${c.fg}; }
      .bk-input,.bk-btn-default {color:${c.fg}!important;background-color:${c.input}!important;border-color:${c.border}!important;}
      .bk-btn-default:hover {background-color:${c.panel}!important;}
      .bk-tool-icon {background-color:${c.fg}!important;}
      .bk-tooltip {color:${c.fg};background-color:${c.panel};border-color:${c.border};}`;
    const queue=[el], visited=new Set();
    while(queue.length) {
      const node=queue.pop();
      if (!node || visited.has(node)) continue;
      visited.add(node);
      if (node.shadowRoot) {
        const shadow=node.shadowRoot;
        let style=shadow.querySelector("style[data-swl-plot-theme]");
        if (!style) {
          style=document.createElement("style"); style.dataset.swlPlotTheme="1"; shadow.append(style);
        }
        if (style.textContent!==css) style.textContent=css;
        queue.push(shadow);
      }
      for (const child of node.children || []) {
        // Skip canvas, SVG chart drawing DOM and text nodes.
        if (!["CANVAS","SVG","STYLE","SCRIPT"].includes(child.tagName)) queue.push(child);
      }
    }
  }
  function styleBokeh() {
    for (const [model,el] of roots()) {
      const mode=scheme(el), bbox=bboxScope(el);
      try {
        for (const m of models(model)) {
          // Sources, ranges and mappers must never be modified.
          if (!m || typeof m!=="object" || /Source|Range|Mapper|Ticker|Formatter|Transform|Filter|Selection/i.test(type(m))) continue;
          if (bokehState.get(m)===mode) {
            // Summary Divs may receive updated text through CustomJS.
            const d=divState.get(m);
            if (d && m.text!==d.last && m.text!==d.original) {
              if (bbox) bboxDiv(m,mode); else styleDiv(m,mode);
            }
            continue;
          }
          try {
            styleModel(m,mode,bbox);
            bokehState.set(m,mode);
          } catch(e) {
            // Do not let a legacy/custom model prevent all other panels from switching.
            bokehState.set(m,mode);
            console.warn("SeisWebLog: Bokeh model theme",type(m),e);
          }
        }
        if (rootState.get(el)!==mode) {widgetStyle(el,mode);rootState.set(el,mode);}
      } catch(e) {console.warn("SeisWebLog: Bokeh plot theme",e);}
    }
  }

  function axisUpdate(up,path,axis,c) {
    if (!axis || typeof axis!=="object") return;
    for (const [k,v] of Object.entries({
      color:c.fg,gridcolor:c.grid,zerolinecolor:c.border,linecolor:c.border,tickcolor:c.border
    })) if (k in axis) up[path+"."+k]=v;
    if (axis.tickfont) up[path+".tickfont.color"]=c.fg;
    if (axis.title && typeof axis.title==="object") up[path+".title.font.color"]=c.fg;
  }
  function plotlyUpdate(gd,mode,state) {
    const c=palettes[mode], layout=gd._fullLayout||gd.layout||{};
    const up={paper_bgcolor:c.bg,plot_bgcolor:c.bg,"font.color":c.fg,
      "title.font.color":c.fg,"legend.font.color":c.fg,"legend.bgcolor":c.bg,
      "legend.bordercolor":c.border,"hoverlabel.font.color":c.fg,"hoverlabel.bgcolor":c.panel,
      "hoverlabel.bordercolor":c.border};
    for (const key of Object.keys(layout)) {
      const m=layout[key];
      if (/^[xy]axis\d*$/.test(key)) axisUpdate(up,key,m,c);
      else if (/^polar\d*$/.test(key)) {
        up[key+".bgcolor"]=c.bg;
        for (const ax of ["radialaxis","angularaxis"]) axisUpdate(up,key+"."+ax,m?.[ax],c);
      } else if (/^scene\d*$/.test(key)) {
        up[key+".bgcolor"]=c.bg;
        for (const ax of ["xaxis","yaxis","zaxis"]) {
          axisUpdate(up,key+"."+ax,m?.[ax],c);
          if (m?.[ax]) up[key+"."+ax+".backgroundcolor"]=c.panel;
        }
      } else if (/^coloraxis\d*$/.test(key) && m?.colorbar) {
        up[key+".colorbar.tickfont.color"]=c.fg;
        up[key+".colorbar.title.font.color"]=c.fg;
        up[key+".colorbar.outlinecolor"]=c.border;
      }
    }
    for (let i=0;i<(layout.annotations||[]).length;i++) {
      const key="annotation_"+i;
      if (!(key in state.originals)) state.originals[key]=layout.annotations[i]?.font?.color;
      const old=state.originals[key];
      up["annotations["+i+"].font.color"]=old ? contrast(old,mode,4.5) : c.fg;
    }
    // Deliberately omit ranges, autorange, data, visible, template and trace colors.
    return up;
  }
  function stylePlotlyTraces(P,gd,mode,state) {
    if (!P.restyle) return Promise.resolve();
    const c=palettes[mode], updates=[];
    const full=gd._fullData || gd.data;
    for (let i=0;i<gd.data.length;i++) {
      const trace=full[i] || gd.data[i], up={};
      // Adjust only literal series colors, leaving arrays/colorscales/field values intact.
      for(const [path,old,min] of [["line.color",trace.line?.color,3],
        ["marker.color",trace.marker?.color,2.4],["marker.line.color",trace.marker?.line?.color,3]]) {
        if (typeof old!=="string") continue;
        const key=i+"_"+path;
        if (!(key in state.originals)) state.originals[key]=old;
        const next=contrast(state.originals[key],mode,min);
        if (next!==old) up[path]=next;
      }
      // Trace colorbars also require contrasting text (unchanged numeric colorscale).
      for (const [prefix,cb] of [["colorbar",trace.colorbar],["marker.colorbar",trace.marker?.colorbar]]) {
        if (!cb) continue;
        if (cb.tickfont) up[prefix+".tickfont.color"]=c.fg;
        if (cb.title) up[prefix+".title.font.color"]=c.fg;
        up[prefix+".outlinecolor"]=c.border;
      }
      if (trace.outsidetextfont) up["outsidetextfont.color"]=c.fg;
      if(Object.keys(up).length) updates.push([up,i]);
    }
    // Sequential restyles avoid concurrent Plotly redraws.
    return updates.reduce((p,[up,i])=>p.then(()=>P.restyle(gd,up,[i])),Promise.resolve());
  }
  function stylePlotly() {
    const P=window.Plotly;
    if (!P?.relayout) return;
    for (const host of [workspace,tide].filter(Boolean)) for (const gd of host.querySelectorAll(".js-plotly-plot")) {
      if (!scope(gd) || managed(gd) || !gd._fullLayout || !gd.data) continue;
      const mode=scheme(gd);
      let state=plotlyState.get(gd);
      if (!state) plotlyState.set(gd,state={mode:null,data:null,working:false,originals:{}});
      if (state.working || (state.mode===mode && state.data===gd.data)) continue;
      // New traces loaded by uploads/newPlot get new original colors.
      if (state.data!==gd.data) state.originals={};
      state.working=true;
      try {
        Promise.resolve(P.relayout(gd,plotlyUpdate(gd,mode,state)))
          .then(()=>stylePlotlyTraces(P,gd,mode,state)).then(()=>{
          state.mode=mode; state.data=gd.data; state.working=false;
          if (scheme(gd)!==mode) schedule();
        },err=>{state.mode=mode;state.data=gd.data;state.working=false;console.warn("SeisWebLog: Plotly theme",err);});
      } catch(e) {state.mode=mode;state.data=gd.data;state.working=false;console.warn("SeisWebLog: Plotly theme",e);}
    }
  }
  function sync() {
    timer=null;
    for (const host of [workspace,tide].filter(Boolean)) {
      host.dataset.swlPlotTheme=scheme(host);
    }
    styleBokeh();
    stylePlotly();
  }
  function schedule(retry=false) {
    if (timer==null) timer=setTimeout(sync,60);
    if (retry) {
      clearTimeout(retryTimer);
      // Embed promises/registering Bokeh views may complete after the initial DOM insertion.
      retryTimer=setTimeout(()=>schedule(),420);
    }
  }
  function init() {
    workspace=document.getElementById("rov-workspace");
    if (!workspace) return;
    tide=document.getElementById("rov-tides-modal");
    overviewManaged=Boolean(document.querySelector('script[src*="rov_overview_theme.js"]'));
    const themeObserver=new MutationObserver(()=>schedule(true));
    for(const el of new Set([document.documentElement,document.body,workspace,tide,
        workspace.closest("[data-bs-theme]")].filter(Boolean)))
      themeObserver.observe(el,{attributes:true,attributeFilter:["data-bs-theme"]});
    const embeds=new MutationObserver(records=>{
      // React to root insertion and lazy plot mounts, not each SVG redraw.
      if (records.some(r=>{
        if (!r.addedNodes.length) return false;
        const target=r.target, graph=target.closest?.(".js-plotly-plot"), root=target.closest?.("[data-root-id]");
        if (graph) return Array.from(r.addedNodes).some(n=>n.nodeType===1 &&
          (n.matches?.(".plot-container,.svg-container") || n.querySelector?.(".plot-container,.svg-container")));
        return !root || root===target;
      })) schedule(true);
    });
    for (const el of [workspace,tide].filter(Boolean)) embeds.observe(el,{childList:true,subtree:true});
    document.addEventListener("shown.bs.tab",()=>schedule(true));
    document.addEventListener("shown.bs.modal",()=>schedule(true));
    document.addEventListener("swl:overview-plot-ready",()=>schedule(true));
    window.addEventListener("load",()=>schedule(true),{once:true});
    schedule(true);
  }
  if (document.readyState==="loading") document.addEventListener("DOMContentLoaded",init,{once:true});
  else init();
})();
