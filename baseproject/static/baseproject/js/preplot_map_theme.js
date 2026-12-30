/* SeisWebLog Preplot map chrome and optional basemap toggle.
   Existing tile URLs, source coordinates, range, layer data, visibility and styles are preserved
   except the user's explicit basemap toggle and contrast-adjusted literal glyph colors in dark tile-free view. */
(() => {
  "use strict";
  const palettes = {
    light: {bg:"#ffffff",fg:"#25354b",grid:"#e1e7ee",border:"#b9c6d5",panel:"#f5f7fa",input:"#ffffff"},
    dark:  {bg:"#19232f",fg:"#e3eaf3",grid:"#39495b",border:"#586a7e",panel:"#202d3b",input:"#243344"}
  };
  const has=(m,k)=>m!=null && typeof m==="object" && k in m;
  const type=m=>String(m?.type || m?.constructor?.__name__ || m?.constructor?.name || "");
  const propertyState=new WeakMap();
  let canvasCtx;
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
  const tileDefaults=new WeakMap(), painted=new WeakMap(), mapDivState=new WeakMap();
  function theme() {return document.documentElement.getAttribute("data-bs-theme")==="dark" ? "dark":"light";}
  function references(model) {
    const found=new Set(), todo=[model];
    try {for (const r of model.references?.()||[]) todo.push(r);} catch(_) {}
    while(todo.length) {
      const m=todo.pop();
      if (!m || typeof m!=="object" || found.has(m)) continue;
      found.add(m);
      for(const key of ["children","tabs","child","renderers","above","below","left","right","center",
                        "title","toolbar","items","glyph","selection_glyph","nonselection_glyph","muted_glyph","hover_glyph"]) {
        const value=m[key];
        if (Array.isArray(value)) todo.push(...value); else if(value) todo.push(value);
      }
    }
    return found;
  }
  function findRoots(target) {
    const B=window.Bokeh,out=new Map();if(!B)return out;
    const add=(model,el)=>{if(model&&el?.isConnected&&target.contains(el))out.set(model,el);};
    try {
      const views=typeof B.index?.values==="function"?Array.from(B.index.values()):Object.values(B.index||{});
      for(const v of views)add(v.model,v.el);
    } catch(_) {}
    for(const el of target.querySelectorAll("[data-root-id]")) {
      for(const doc of B.documents||[]) {
        try{const m=doc.get_model_by_id?.(el.getAttribute("data-root-id"));if(m){add(m,el);break;}}catch(_){}
      }
    }
    return out;
  }
  function tileRenderer(m) {return /TileRenderer/.test(type(m)) || (has(m,"tile_source")&&has(m,"visible"));}
  function restoreLiteral(m,key) {
    const p=propertyState.get(m)?.[key];if(!p)return;
    if(m[key]!==p.last && m[key]!==p.original) {
      p.original=m[key];
    }
    set(m,{[key]:p.original});p.last=m[key];
  }
  function glyph(m,adjust) {
    if(!m)return;
    for(const [k,min] of [["line_color",3],["fill_color",2.4],["hatch_color",3],["text_color",4.5]]) {
      if(adjust)glyphColor(m,k,"dark",min);else restoreLiteral(m,k);
    }
  }
  function styleError(m,mode) {
    if(typeof m.text!=="string" || !/Div/.test(type(m)))return;
    let s=mapDivState.get(m);
    if(!s||m.text!==s.last)mapDivState.set(m,s={original:m.text,last:m.text});
    if(!/Preplot map/i.test(s.original))return;
    const value=mode==="dark"?s.original.replace(/#f5c2c7/gi,"#875961").replace(/#f8d7da/gi,"#4b3034").replace(/#842029/gi,"#ffc0ba"):s.original;
    set(m,{text:value});s.last=m.text;
  }
  function styleModels(models,mode,withTiles) {
    const c=palettes[mode],adjust=mode==="dark"&&!withTiles;
    const signature=mode+(adjust?":tilefree":":tiles");
    for(const m of models) {
      try {
        if(painted.get(m)===signature) {styleError(m,mode);continue;}
        if(has(m,"renderers")&&has(m,"x_range")&&has(m,"background_fill_color")) {
          set(m,{background_fill_color:c.bg,border_fill_color:c.bg,outline_line_color:c.border});
          set(m.title,{text_color:c.fg});
        }
        const t=type(m);
        // Renderers never change visibility here: layer toggles remain user-controlled.
        if(/GlyphRenderer/.test(t)||has(m,"glyph")) for(const k of ["glyph","selection_glyph","nonselection_glyph","muted_glyph","hover_glyph"])glyph(m[k],adjust);
        if(/LabelSet|Label|Arrow|Span/.test(t))glyph(m,adjust);
        if(/Axis/.test(t))set(m,{axis_line_color:c.border,major_tick_line_color:c.border,minor_tick_line_color:c.border,
          major_label_text_color:c.fg,axis_label_text_color:c.fg});
        // Light raster tiles retain their original grid/shape style.
        if(/Grid/.test(t))set(m,{grid_line_color:withTiles?"#d7dee5":c.grid,minor_grid_line_color:withTiles?"#e6e9ef":c.grid});
        if(/Legend|ColorBar/.test(t))set(m,{background_fill_color:c.panel,border_line_color:c.border,label_text_color:c.fg,
          title_text_color:c.fg,major_label_text_color:c.fg,inactive_fill_color:c.bg});
        if(/Title/.test(t))set(m,{text_color:c.fg});
        styleError(m,mode);painted.set(m,signature);
      }catch(err){console.warn("SeisWebLog preplot map theme:",type(m),err);}
    }
  }
  const shadowCss=new WeakMap();
  function styleWidgets(root,mode) {
    const c=palettes[mode],css=`:host{color-scheme:${mode};color:${c.fg}}
      .bk-input,.bk-btn-default{background-color:${c.input}!important;color:${c.fg}!important;border-color:${c.border}!important}
      .bk-btn-default:hover{background-color:${c.panel}!important}
      .bk-tool-icon{background-color:${c.fg}!important}
      .bk-tooltip{background-color:${c.panel};color:${c.fg};border-color:${c.border}}`;
    const todo=[root],seen=new Set();
    while(todo.length) {
      const n=todo.pop();if(!n||seen.has(n))continue;seen.add(n);
      if(n.shadowRoot) {
        const sh=n.shadowRoot;let style=shadowCss.get(sh);
        if(!style||!style.isConnected) {
          style=document.createElement("style");style.dataset.swlPreplotTheme="1";sh.append(style);shadowCss.set(sh,style);
        }
        if(style.textContent!==css)style.textContent=css;
        todo.push(sh);
      }
      for(const child of n.children||[])if(!["CANVAS","SVG","SCRIPT","STYLE"].includes(child.tagName))todo.push(child);
    }
  }
  function start() {
    const page=document.getElementById("preplot-workspace"),target=document.getElementById("preplot-map-div"),
          bar=document.getElementById("pp-map-toolbar"),check=document.getElementById("pp-map-tiles");
    if(!page||!target||!bar||!check)return;
    const key="seisweblog.preplot.basemap.v1";
    let wanted=null,scheduled=0,retry=0,activeTiles=[];
    try{const prev=localStorage.getItem(key);if(prev==="on"||prev==="off")wanted=prev==="on";}catch(_){}
    function sync() {
      scheduled=0;
      const mode=theme(),roots=findRoots(target),all=new Set();
      for(const model of roots.keys())for(const m of references(model))all.add(m);
      activeTiles=Array.from(all).filter(tileRenderer);
      for(const tile of activeTiles) {
        if(!tileDefaults.has(tile))tileDefaults.set(tile,tile.visible!==false);
        if(wanted!==null)set(tile,{visible:wanted&&tileDefaults.get(tile)});
      }
      const withTiles=activeTiles.some(r=>r.visible!==false);
      bar.hidden=activeTiles.length===0;check.disabled=activeTiles.length===0;check.checked=withTiles;
      const label=bar.querySelector("[data-pp-tile-state]");
      if(label)label.textContent=withTiles?"On":"Off";
      styleModels(all,mode,withTiles);
      for(const el of roots.values())styleWidgets(el,mode);
    }
    function schedule(later=false) {
      if(!scheduled)scheduled=setTimeout(sync,60);
      if(later){clearTimeout(retry);retry=setTimeout(()=>schedule(),450);}
    }
    check.addEventListener("change",()=>{
      // Only the existing tile renderer visibility is changed.
      wanted=check.checked;
      try{localStorage.setItem(key,wanted?"on":"off");}catch(_){}
      for(const r of activeTiles) {if(wanted)tileDefaults.set(r,true);set(r,{visible:wanted});}
      schedule();
    });
    new MutationObserver(()=>schedule(true)).observe(document.documentElement,{attributes:true,attributeFilter:["data-bs-theme"]});
    new MutationObserver(records=>{
      if(records.some(r=>r.addedNodes.length||r.removedNodes.length))schedule(true);
    }).observe(target,{childList:true,subtree:true});
    document.addEventListener("shown.bs.tab",e=>{if(page.contains(e.target))schedule(true);});
    window.addEventListener("load",()=>schedule(true),{once:true});
    schedule(true);
  }
  if(document.readyState==="loading")document.addEventListener("DOMContentLoaded",start,{once:true});else start();
})();
