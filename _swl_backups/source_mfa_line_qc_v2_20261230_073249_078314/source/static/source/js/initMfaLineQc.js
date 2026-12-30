// LINE > MFA: load metadata first, then only the selected plot page.
const COLORS = ["#2563eb","#e55a28","#16a34a","#9333ea","#0e7490","#b45309","#db2777","#64748b",
                "#0891b2","#84a126","#c2410c","#0f766e"];
const escapePlotText = value => String(value ?? "").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;");

function groupChannels(pageTitle, series) {
  // Do not mix the different GPS-quality metrics or explicitly different
  // speed units on a common y scale. Unknown pages retain the source order.
  const title = String(pageTitle).toUpperCase();
  const groups = new Map();
  for (const channel of series) {
    let metric = "Measurements";
    if (title.includes("GPS QUALITY")) {
      const known = channel.name.match(/(NSats Tracked|HDOP|PDOP|Height|PCALC)\s*$/i);
      if (known) metric = known[1];
    } else if (title === "SPEED") {
      if (/\(knots\)/i.test(channel.name)) metric = "Speed (knots)";
      else if (/\(m\/s\)/i.test(channel.name)) metric = "Speed (m/s)";
      else metric = "Speed (unit not specified)";
    } else if (title === "SOURCE DC") {
      const known = channel.name.match(/\b(dDc|dDa)\b/i);
      if (known) metric = known[1];
    }
    if (!groups.has(metric)) groups.set(metric, []);
    groups.get(metric).push(channel);
  }
  const panels = [];
  for (const [metric, channels] of groups) {
    const limit = 6;
    for (let i=0; i<channels.length; i+=limit) {
      panels.push({name: metric + (channels.length > limit ? ` · channels ${i+1}–${Math.min(i+limit,channels.length)}` : ""),
                   channels: channels.slice(i,i+limit)});
    }
  }
  return panels;
}

export function initMfaLineQc() {
  const pane = document.getElementById("mfa-line-qc-pane");
  const body = document.getElementById("mfa-files-tbody");
  const root = document.getElementById("source-workspace");
  const mainTab = document.getElementById("line-summary-tab");
  const subTab = document.getElementById("mfa-line-qc-tab");
  if (!pane || !body || !root || !mainTab || !subTab || pane.dataset.initialized) return;
  pane.dataset.initialized = "1";

  const $ = id => document.getElementById(id);
  const list = $("mfa-qc-page-list"), search = $("mfa-qc-search"), plots = $("mfa-qc-plots");
  const status = $("mfa-qc-status"), refresh = $("mfa-qc-refresh"), fileLabel = $("mfa-qc-file-title");
  const fileDetail = $("mfa-qc-file-detail"), pageTitle = $("mfa-qc-page-title"), pageDetail = $("mfa-qc-page-detail");
  const pageCount = $("mfa-qc-page-count"), mainMfa = $("source-selected-mfa");
  const plotArea = pane.querySelector(".swl-mfa-plot-area");
  let current = null, activePage = null, listReady = false, fileGeneration = 0, plotGeneration = 0;
  let listRequest = null, plotRequest = null, graphs = [], syncing = false;
  let rawCache = new Map();
  let resizeFrame = 0;
  const isActive = () => mainTab.classList.contains("active") && subTab.classList.contains("active");

  function updateHeader() {
    root.classList.toggle("mfa-qc-active", isActive());
    if (mainMfa) {
      mainMfa.textContent = current?.line || current?.name || "—";
      mainMfa.title = current?.name || "";
    }
  }
  function openTab() {
    if (root.dataset.layout === "data") $("source_toggle-left-rov-btn")?.click();
    if (!window.bootstrap?.Tab) return;
    bootstrap.Tab.getOrCreateInstance(mainTab).show();
    bootstrap.Tab.getOrCreateInstance(subTab).show();
    updateHeader();
  }
  function setStatus(message, error=false) {
    status.textContent = message;
    status.classList.toggle("text-danger", error);
    status.setAttribute("role",error ? "alert":"status");
  }
  function listMessage(message) {
    const el=document.createElement("div");el.className="small text-muted p-2";el.textContent=message;list.replaceChildren(el);
  }
  function disposeGraph(el) {
    if (window.Plotly?.purge) { try { Plotly.purge(el); } catch (_) {} }
  }
  function clearGraphs() {
    graphs.forEach(disposeGraph);graphs=[];
    plots.replaceChildren();
  }
  function cancelPage() {
    plotGeneration++;
    plotRequest?.abort();plotRequest=null;
    clearGraphs();
  }
  function resetPage(message) {
    cancelPage(); activePage=null;pageTitle.textContent="Select a plot page";pageDetail.textContent="";
    setStatus(message);
  }
  function updateSearch() {
    const q=search.value.trim().toLowerCase();
    list.querySelectorAll("button[data-page-id]").forEach(btn=>{btn.hidden=!btn.textContent.toLowerCase().includes(q);});
    const any=[...list.querySelectorAll("button[data-page-id]")].some(btn=>!btn.hidden);
    let empty=list.querySelector("[data-empty-search]");
    if (!any && q && listReady) {
      if (!empty) {empty=document.createElement("div");empty.dataset.emptySearch="1";empty.className="small text-muted p-2";empty.textContent="No matching pages.";list.append(empty);}
    } else empty?.remove();
  }
  function urlPages(id) {
    return pane.dataset.pagesUrl.replace(/\/0\/pages\/?$/, `/${id}/pages/`);
  }
  function urlPage(id,pageId) {
    return pane.dataset.pageUrl.replace(/\/0\/page\/0\/?$/, `/${id}/page/${pageId}/`);
  }
  async function getJSON(url, controller) {
    const response=await fetch(url,{method:"GET",credentials:"same-origin",cache:"no-store",
      signal:controller.signal,headers:{"X-Requested-With":"XMLHttpRequest","Accept":"application/json"}});
    if (!response.headers.get("content-type")?.includes("application/json")) throw new Error("Session expired or invalid response. Refresh SeisWebLog.");
    const data=await response.json();
    if (!response.ok || !data.ok) throw new Error(data.error || `HTTP ${response.status}`);
    return data;
  }

  function fillPages(pages) {
    list.replaceChildren();
    pageCount.textContent = `(${pages.length})`;
    if (!pages.length) {listMessage("No pages imported for this file.");return;}
    const fragment=document.createDocumentFragment();
    for (const page of pages) {
      const btn=document.createElement("button");
      btn.type="button";btn.className="swl-mfa-page-btn";btn.dataset.pageId=String(page.ID);
      btn.setAttribute("aria-pressed","false");
      btn.title=page.PageTitle;
      const number=document.createElement("span");number.className="swl-mfa-page-num";number.textContent=String(page.PageNo).padStart(2,"0");
      const name=document.createElement("span");name.className="swl-mfa-page-name";name.textContent=page.PageTitle;
      btn.append(number,name);fragment.append(btn);
      btn.addEventListener("click",()=>selectPage(page));
    }
    list.append(fragment);search.disabled=false;updateSearch();
  }

  async function loadList() {
    if (!current) return;
    const file = current, seq=++fileGeneration;
    listRequest?.abort();
    const controller=new AbortController();listRequest=controller;
    listReady=false;rawCache.clear();search.value="";search.disabled=true;
    pageCount.textContent="";listMessage("Loading page list…");
    resetPage("Select a page to load its plot.");
    setStatus("Loading page list…");
    refresh.disabled=true;
    try {
      const data=await getJSON(urlPages(file.id),controller);
      if(seq!==fileGeneration || current!==file) return;
      const f=data.file;
      file.name=f.FileName || file.name;file.line=f.Line || file.line;
      fileLabel.textContent=f.FileName;
      const info=[f.Line!=null ? "Line "+f.Line : null, f.Seq!=null ? "Seq "+f.Seq:null,
                  f.Attempt!=null && f.Attempt!=="" ? "Attempt "+f.Attempt:null,
                  f.LineName || null].filter(Boolean);
      fileDetail.textContent=info.join(" · ");
      listReady=true;fillPages(data.pages || []);updateHeader();
      setStatus(data.pages?.length?"Choose a page on the left. Plot data is loaded only when requested.":"No plot pages are available.");
    } catch (err) {
      if(seq!==fileGeneration || err.name==="AbortError") return;
      listMessage("Page list unavailable.");setStatus(err.message || String(err),true);
    } finally {
      if(seq===fileGeneration){listRequest=null;refresh.disabled=false;}
    }
  }

  function pickRow(row) {
    const id=Number(row.dataset.mfaFileId);
    if (!Number.isSafeInteger(id)||id<=0) return;
    for (const r of body.querySelectorAll("tr.mfa-plot-active")) r.classList.remove("mfa-plot-active");
    row.classList.add("mfa-plot-active");
    row.setAttribute("aria-current","true");
    if (current?.row && current.row!==row) current.row.removeAttribute("aria-current");
    openTab();
    if (current?.id===id && current.row===row && (listReady || listRequest)) return;
    current={id,row,line:row.dataset.line||"",name:row.dataset.fileName||row.querySelector("[data-mfa-open]")?.textContent.trim()||"MFA file "+id};
    fileLabel.textContent=current.name;
    fileDetail.textContent=current.line ? "Line "+current.line : "";
    updateHeader();loadList();
  }

  function theme() {
    const css=getComputedStyle(root);
    return {
      bg:css.getPropertyValue("--src-surface").trim()||"#fff",
      ink:css.getPropertyValue("--src-ink").trim()||"#202c3c",
      grid:css.getPropertyValue("--src-line").trim()||"#e0e6ef"
    };
  }
  function resizePlots() {
    cancelAnimationFrame(resizeFrame);
    resizeFrame=requestAnimationFrame(()=>{
      if(!isActive())return;
      for(const graph of graphs) if(graph.isConnected && graph.clientWidth && window.Plotly?.Plots?.resize) {
        Promise.resolve(Plotly.Plots.resize(graph)).catch(()=>{});
      }
    });
  }
  function syncAxes(source, ev) {
    if(syncing)return;
    let settings;
    if(ev["xaxis.autorange"]===true) settings={"xaxis.autorange":true};
    else if(Array.isArray(ev["xaxis.range"])) settings={"xaxis.range":ev["xaxis.range"]};
    else if(ev["xaxis.range[0]"]!==undefined && ev["xaxis.range[1]"]!==undefined)
      settings={"xaxis.range":[ev["xaxis.range[0]"],ev["xaxis.range[1]"]]};
    if(!settings)return;
    syncing=true;
    Promise.allSettled(graphs.filter(g=>g!==source).map(g=>Promise.resolve().then(()=>Plotly.relayout(g,settings)))).finally(()=>{syncing=false;});
  }

  async function draw(data, generation) {
    if (!window.Plotly?.newPlot) throw new Error("Plotly is not available on this page.");
    const groups=groupChannels(data.page.PageTitle,data.series||[]);
    pageTitle.textContent=`Page ${data.page.PageNo} · ${data.page.PageTitle}`;
    const shots=data.shots||[];
    pageDetail.textContent=[
      `${shots.length.toLocaleString()} rows with SP number`,
      `${data.series.length} numeric channels`,
      data.page.FirstOnlineShot!=null && data.page.LastOnlineShot!=null ? `SP ${data.page.FirstOnlineShot}–${data.page.LastOnlineShot}`:null,
      data.missing_shot_rows ? `${data.missing_shot_rows} rows without SP number omitted`:null
    ].filter(Boolean).join(" · ");
    if(!groups.length || !shots.length){setStatus("No numeric, shot-indexed measurements are available for this page.");return;}
    setStatus("Drawing plots…");
    const palette=theme();
    const rowGraph=[];
    const host=document.createElement("div");plots.replaceChildren(host);
    // All charts are from one page; each panel contains a manageable number
    // of channels, and x-axis zoom/reset is linked across the panels.
    for (const group of groups) {
      if(generation!==plotGeneration)break;
      const card=document.createElement("div");card.className="swl-mfa-plot-card";
      const label=document.createElement("h4");label.textContent=group.name;card.append(label);
      const el=document.createElement("div");el.className="swl-mfa-plot-graph";card.append(el);host.append(card);
      const traces=group.channels.map((channel,index)=>{
        const quality=channel.quality?.map(v=>v==null?"—":String(v));
        const trace={
          x:shots,y:channel.values,name:escapePlotText(channel.name),type:"scatter",
          mode:channel.valid_count===1?"markers":"lines",line:{width:1.35,color:COLORS[(channel.index+index)%COLORS.length]},
          marker:{size:5,color:COLORS[(channel.index+index)%COLORS.length]},connectgaps:false,
          hovertemplate:"SP %{x}<br>Value %{y}"+(quality?"<br>Quality flag %{customdata}":"")+"<extra>%{fullData.name}</extra>"
        };
        if(quality)trace.customdata=quality;
        return trace;
      });
      const layout={
        autosize:true,height:330+Math.ceil(group.channels.length/2)*17,
        paper_bgcolor:palette.bg,plot_bgcolor:palette.bg,font:{color:palette.ink,size:11},
        margin:{l:60,r:18,t:15,b:110},hovermode:"closest",
        showlegend:true,legend:{orientation:"h",x:0,y:-0.25,font:{size:10},itemclick:"toggle",itemdoubleclick:"toggleothers"},
        xaxis:{title:{text:"SP number"},gridcolor:palette.grid,zeroline:false,automargin:true,showexponent:"none"},
        yaxis:{title:{text:group.name.split(" · ")[0]},gridcolor:palette.grid,zeroline:false,automargin:true},
        dragmode:"zoom"
      };
      try {
        await Plotly.newPlot(el,traces,layout,{responsive:true,displaylogo:false,scrollZoom:true,toImageButtonOptions:{format:"png",filename:"MFA_"+data.page.PageNo}});
      } catch(error) {disposeGraph(el);throw error;}
      if(generation!==plotGeneration){disposeGraph(el);break;}
      rowGraph.push(el);graphs.push(el);
      el.on("plotly_relayout",ev=>syncAxes(el,ev));
    }
    if(generation!==plotGeneration){rowGraph.forEach(disposeGraph);return;}
    setStatus("Scroll to inspect all panels. Click a legend item to hide/show a channel; zooming links the SP axes.");
    resizePlots();
  }

  async function selectPage(page) {
    if(!current || !listReady)return;
    cancelPage();
    const file=current, gen=plotGeneration;
    activePage=page;
    list.querySelectorAll("button[data-page-id]").forEach(btn=>{
      const on=Number(btn.dataset.pageId)===Number(page.ID);
      btn.classList.toggle("active",on);btn.setAttribute("aria-pressed",String(on));
    });
    pageTitle.textContent=`Page ${page.PageNo} · ${page.PageTitle}`;pageDetail.textContent="";
    plotArea.scrollTop=0;
    setStatus("Loading selected page…");
    try {
      let data=rawCache.get(page.ID);
      if(!data){
        const controller=new AbortController();plotRequest=controller;
        data=await getJSON(urlPage(file.id,page.ID),controller);
        if(gen!==plotGeneration || current!==file)return;
        rawCache.set(page.ID,data);
        while(rawCache.size>4)rawCache.delete(rawCache.keys().next().value);
      } else {rawCache.delete(page.ID);rawCache.set(page.ID,data);}
      if(gen!==plotGeneration || current!==file)return;
      await draw(data,gen);
    } catch(err) {
      if(gen!==plotGeneration || err.name==="AbortError")return;
      clearGraphs();setStatus("Could not load plot: "+(err.message||String(err))+". Click the page again to retry.",true);
    } finally {if(gen===plotGeneration)plotRequest=null;}
  }

  body.addEventListener("click",event=>{
    const row=event.target.closest("tr[data-mfa-file-id]");
    if(!row || !body.contains(row))return;
    if(event.target.closest("input,label,select,textarea,a,button:not([data-mfa-open])"))return;
    pickRow(row);
  });
  // A checked checkbox remains a report/delete selection, not a plot selection.
  new MutationObserver(()=>{
    if(current && !body.contains(current.row)){
      listRequest?.abort();listRequest=null;fileGeneration++;current=null;listReady=false;
      rawCache.clear();resetPage("Select an MFA file to continue.");listMessage("Select a file to list its pages.");
      fileLabel.textContent="No MFA file selected";fileDetail.textContent="The previously selected file was removed or replaced.";
      pageCount.textContent="";search.value="";search.disabled=true;refresh.disabled=true;updateHeader();
    }
  }).observe(body,{childList:true,subtree:true});
  search.addEventListener("input",updateSearch);
  refresh.addEventListener("click",loadList);
  document.addEventListener("shown.bs.tab",()=>{updateHeader();resizePlots();});
  // Returning to the SPS table should display SPS QC, rather than the prior
  // MFA file's graph, when an actual SPS row is chosen.
  document.addEventListener("click",event=>{
    if(!isActive() || !event.target.closest("tr[id^='sps-row-']") ||
       event.target.closest("input,button,a,label,select,textarea,option"))return;
    const depth=$("gun-water-tab");
    if(depth && window.bootstrap?.Tab)bootstrap.Tab.getOrCreateInstance(depth).show();
  });
  if(typeof ResizeObserver!=="undefined")new ResizeObserver(resizePlots).observe(plotArea);
  window.addEventListener("resize",resizePlots);
  // Match the existing Source light/dark switch without re-querying the file.
  const themeObserver=new MutationObserver(()=>{
    const p=theme();
    graphs.forEach(g=>{Promise.resolve(Plotly.relayout(g,{paper_bgcolor:p.bg,plot_bgcolor:p.bg,"font.color":p.ink,"xaxis.gridcolor":p.grid,"yaxis.gridcolor":p.grid})).catch(()=>{});});
  });
  themeObserver.observe(document.documentElement,{attributes:true,attributeFilter:["data-bs-theme","class","data-theme"]});
  themeObserver.observe(document.body,{attributes:true,attributeFilter:["data-bs-theme","class","data-theme"]});
  updateHeader();
}

if(document.readyState==="loading")document.addEventListener("DOMContentLoaded",initMfaLineQc,{once:true});
else initMfaLineQc();
