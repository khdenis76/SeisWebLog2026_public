/* SVP log, individual casts, map and depth-averaged ensemble. */
const fields = [
  ["date_utc","Date"],["time_utc","Time (UTC)"],["unit_type","Unit type"],["serial","Unit SN"],["rov","ROV"],
  ["dive","Dive",0],["coord_e","East (WGS84 UTM33 S)",2],["coord_n","North (WGS84 UTM33 S)",2],
  ["latitude_dms","Latitude (WGS 84)"],["longitude_dms","Longitude (WGS 84)"],["bottom_depth","Depth (m)",0],
  ["surface_velocity","Surface Velocity (m/s)",2],["mean_velocity","Average Velocity (m/s)",3],
  ["seabed_velocity","Seabed Velocity (m/s)",3],["mean_density","Mean Density (kg/m³)",4]
];
const numeric = new Set(["dive","coord_e","coord_n","latitude","longitude","bottom_depth","surface_velocity","mean_velocity","seabed_velocity","mean_density"]);
function format(v, decimals) {
  if(v===null || v===undefined || v==="")return "";
  if(decimals===undefined)return String(v);
  const n=Number(v);return Number.isFinite(n)?n.toFixed(decimals):"";
}
function cellValue(row, [key,,decimals]) {
  // Raw-only .000 files can contain dry samples, and raw density may be
  // an anomaly rather than absolute kg/m³. Do not report them as processed QC.
  if(String(row.profile_source||"").toLowerCase()!=="processed" &&
     ["surface_velocity","mean_velocity","seabed_velocity","mean_density"].includes(key))return "";
  return format(row[key], decimals);
}
function escapeHtml(v){return String(v??"").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;").replaceAll("'","&#039;");}
function token(){return document.querySelector("[name=csrfmiddlewaretoken]")?.value || decodeURIComponent(document.cookie.match(/(?:^|; )csrftoken=([^;]+)/)?.[1]||"");}
function theme(){return document.documentElement.dataset.bsTheme==="dark" || document.body.dataset.bsTheme==="dark" ? "dark" : "light";}
async function getJson(url, options={}){
  const r=await fetch(url,{...options,headers:{"X-Requested-With":"XMLHttpRequest",...(options.headers||{})}});
  const d=await r.json();if(!r.ok||!d.success)throw Error(d.error||d.message||`HTTP ${r.status}`);return d;
}
function showMessage(el,message,error=false){el.innerHTML="";const d=document.createElement("div");d.className=error?"p-3 small text-danger":"p-3 small text-muted";d.textContent=message;el.append(d);}
function setIframe(box,html,title){
  const iframe=document.createElement("iframe");iframe.className="svp-plot-frame";iframe.title=title;
  iframe.setAttribute("sandbox","allow-scripts allow-downloads");iframe.srcdoc=html;
  box.replaceChildren(iframe);
}

export function initSVPTable(){
  const $=id=>document.getElementById(id);
  const body=$("svpTableBody"), table=$("svpTable"), count=$("svpProfileCount"), selectAll=$("svpSelectAll");
  const deleteBtn=$("btnDeleteSelectedSVP"), exportBtn=$("btnExportSVP");
  const details=$("svpDetailsBox"), selectedLabel=$("svpSelectedLabel"), plot=$("svpPlotBox");
  const root=$("svpWorkspace"), pairStatus=$("svpPairStatus"), selectionStatus=$("svpSelectionStatus");
  const map=$("svpMapBox"), stats=$("svpStatisticsBox"), dataBody=$("svpDataTableBody");
  if(!body||!table)return;
  let rows=[], sort={field:"date_utc",desc:true}, selected=null, checked=new Set(), currentDetails=null;
  let generation=0, detailsGeneration=0, globalGeneration=0;
  let loaded={map:null,stats:null,plot:null}, pending={map:null,stats:null,plot:null};

  function refreshChecks(){
    const valid=new Set(rows.map(r=>String(r.id)));
    checked=new Set([...checked].filter(id=>valid.has(id)));
    if(selectAll){selectAll.checked=rows.length>0&&checked.size===rows.length;selectAll.indeterminate=checked.size>0&&checked.size<rows.length;}
    if(deleteBtn){deleteBtn.disabled=!checked.size;deleteBtn.innerHTML='<i class="fa-solid fa-trash-can me-1"></i> Delete'+(checked.size?` (${checked.size})`:"");}
    if(exportBtn) exportBtn.disabled=!rows.length;
    if(selectionStatus) selectionStatus.textContent=checked.size?`${checked.size} selected`:"";
  }
  function sortedRows(){
    const key=sort.field==="latitude_dms"?"latitude":sort.field==="longitude_dms"?"longitude":sort.field;
    return [...rows].sort((a,b)=>{
      const av=a[key],bv=b[key], aBlank=av==null||av==="",bBlank=bv==null||bv==="";
      if(aBlank||bBlank)return aBlank===bBlank?0:aBlank?1:-1;
      const cmp=numeric.has(key)?Number(av)-Number(bv):String(av).localeCompare(String(bv),undefined,{numeric:true});
      if(cmp===0&&key==="date_utc")return (sort.desc?-1:1)*String(a.time_utc||"").localeCompare(String(b.time_utc||""));
      return (sort.desc?-1:1)*cmp;
    });
  }
  function updateCoordinateHeaders(){
    const codes=[...new Set(rows.map(r=>r.coord_epsg).filter(v=>v!==null&&v!==undefined))];
    const label=codes.length===1?rows.find(r=>r.coord_epsg===codes[0])?.crs_label:codes.length>1?"native CRS":"WGS84 UTM33 S";
    fields[6][1]=`East (${label})`;fields[7][1]=`North (${label})`;
    $("svpEastHead").textContent=fields[6][1];$("svpNorthHead").textContent=fields[7][1];
  }
  function fileFlag(label, filename){
    const flag=document.createElement("span");
    flag.className="swl-svp-file-flag "+(filename?"present":"missing");
    const icon=document.createElement("i");icon.className="fa-solid "+(filename?"fa-check":"fa-minus");icon.setAttribute("aria-hidden","true");
    flag.append(icon,document.createTextNode(label));
    flag.title=filename||`Awaiting ${label} companion file`;
    flag.setAttribute("aria-label",filename?`${label} loaded: ${filename}`:`${label} missing`);
    return flag;
  }
  function fileStatusCell(row){
    const cell=document.createElement("td");cell.className="svp-files-col";
    const flags=document.createElement("span");flags.className="swl-svp-file-flags";
    flags.append(fileFlag(".000",row.source_000_file),fileFlag(".svp",row.source_svp_file));cell.append(flags);
    return cell;
  }
  function renderRows(){
    updateCoordinateHeaders();
    count.textContent=rows.length;
    if(pairStatus){
      const paired=rows.filter(r=>r.source_000_file&&r.source_svp_file).length;
      pairStatus.textContent=rows.length?`${paired} paired${rows.length>paired?" · "+(rows.length-paired)+" awaiting file":""}`:"";
      pairStatus.title="One profile may contain both a raw .000 and processed .svp file.";
    }
    if(!rows.length){body.innerHTML='<tr><td colspan="17" class="py-4 text-center text-muted">No SVP casts loaded.</td></tr>';refreshChecks();return;}
    const fragment=document.createDocumentFragment();
    for(const r of sortedRows()){
      const id=String(r.id), tr=document.createElement("tr");
      tr.dataset.id=id;tr.tabIndex=0;tr.setAttribute("aria-label",r.name||`SVP ${id}`);
      tr.title=[r.name,r.profile_source,r.crs_label,(!r.coord_epsg?"CRS not assigned; reimport with the correct EPSG":null)].filter(Boolean).join(" · ");
      if(id===selected)tr.classList.add("table-active");
      if(String(r.profile_source).toLowerCase()!=="processed")tr.classList.add("svp-raw-row");
      const td=document.createElement("td");td.className="text-center svp-check-col";
      const cb=document.createElement("input");cb.type="checkbox";cb.className="form-check-input svp-row-check";cb.checked=checked.has(id);cb.value=id;cb.setAttribute("aria-label","Select "+(r.name||id));
      cb.addEventListener("click",e=>e.stopPropagation());
      cb.addEventListener("change",()=>{if(cb.checked)checked.add(id);else checked.delete(id);refreshChecks();});
      td.append(cb);tr.append(td);
      for(const def of fields){
        const cell=document.createElement("td");cell.textContent=cellValue(r,def)||"—";
        if(def[2]!==undefined)cell.classList.add("text-end");
        if((def[0]==="coord_e"||def[0]==="coord_n")&&!r.coord_epsg)cell.title="Original coordinate — CRS not confirmed";
        tr.append(cell);
        if(def[0]==="dive")tr.append(fileStatusCell(r));
      }
      tr.addEventListener("click",()=>choose(r));
      tr.addEventListener("keydown",e=>{if(e.target===tr&&(e.key==="Enter"||e.key===" ")){e.preventDefault();choose(r);}});
      fragment.append(tr);
    }
    body.replaceChildren(fragment);refreshChecks();
    table.querySelectorAll("th[data-field]").forEach(th=>{
      if(th.dataset.field===sort.field)th.setAttribute("aria-sort",sort.desc?"descending":"ascending");else th.removeAttribute("aria-sort");
    });
  }
  function detailLine(row){
    if(!row){details.innerHTML='<div class="swl-svp-muted">Select an SVP profile from the left table.</div>';selectedLabel.textContent="Nothing selected";return;}
    selectedLabel.textContent=row.name||"SVP profile";
    const label=[row.name,row.timestamp,row.rov,row.dive!=null?`Dive ${row.dive}`:null,row.points_count!=null?`${row.points_count} points`:null,row.crs_label].filter(Boolean);
    details.replaceChildren();
    const line=document.createElement("div");line.textContent=label.join(" · ");line.className="fw-semibold text-break";details.append(line);
    const sources=document.createElement("div");sources.className="swl-svp-file-details";
    for(const [ext,filename] of [[".000",row.source_000_file],[".svp",row.source_svp_file]]){
      const rowEl=document.createElement("div");rowEl.className="swl-svp-file-line";
      const name=document.createElement("code");name.textContent=filename||"Awaiting companion file";
      rowEl.append(fileFlag(ext,filename),name);sources.append(rowEl);
    }
    details.append(sources);
    if(String(row.profile_source).toLowerCase()!=="processed"||!row.coord_epsg){
      const warning=document.createElement("div");warning.className="text-warning-emphasis small mt-1";
      warning.textContent=String(row.profile_source).toLowerCase()!=="processed"?"Raw/legacy cast: load the matching processed .svp for QC statistics.":"CRS not confirmed: reimport with the correct WGS84 UTM EPSG.";
      details.append(warning);
    }
  }
  function dataPlaceholder(msg){dataBody.innerHTML=`<tr><td colspan="7" class="py-4 text-center text-muted">${escapeHtml(msg)}</td></tr>`;}
  function renderData(points){
    if(!points.length){dataPlaceholder("No stored data points.");return;}
    const f=document.createDocumentFragment();
    points.forEach((p,i)=>{
      const r=document.createElement("tr");
      [i+1,format(p.depth_m,2),format(p.velocity_mps,3),format(p.salinity_psu,3),format(p.temperature_c,3),format(p.conductivity_mscm,3),format(p.density_kgm3,4)].forEach(v=>{const c=document.createElement("td");c.textContent=v===""?"—":String(v);r.append(c);});f.append(r);
    });dataBody.replaceChildren(f);
  }
  function activeTab(){return $("svpViewTabs").querySelector(".active")?.id||"svp-map-tab";}
  function resetPlots(){
    loaded={map:null,stats:null,plot:null};pending={map:null,stats:null,plot:null};globalGeneration++;
    showMessage(map,"Location map will load when opened.");showMessage(stats,"Average curves will load when opened.");showMessage(plot,"Select a profile to load individual curves.");
  }
  async function plotView(kind){
    const box={map,stats,plot}[kind];
    if(kind==="plot"&&!selected){showMessage(box,"Select a cast from the table.");return;}
    const key=`${globalGeneration}:${theme()}:${kind==="plot"?selected:"all"}`;
    if(loaded[kind]===key||pending[kind]===key)return;
    pending[kind]=key;showMessage(box,"Loading…");
    try{
      const url=kind==="map"?"/svp/api/map/":kind==="stats"?"/svp/api/statistics/":`/svp/api/plot/${selected}/`;
      const result=await getJson(url+"?theme="+theme());
      if(pending[kind]!==key)return;
      setIframe(box,result.html,kind==="map"?"SVP locations":kind==="stats"?"SVP average curves":"Individual SVP profiles");
      loaded[kind]=key;
    }catch(e){if(pending[kind]===key)showMessage(box,e.message,true);}
    finally{if(pending[kind]===key)pending[kind]=null;}
  }
  async function loadData(){
    if(!selected){dataPlaceholder("Select an SVP cast.");return;}
    if(currentDetails?.id===selected){renderData(currentDetails.points);return;}
    const id=selected,gen=++detailsGeneration;dataPlaceholder("Loading stored samples…");
    try{
      const d=await getJson(`/svp/api/details/${id}/`);
      if(gen!==detailsGeneration||selected!==id)return;
      currentDetails={id,points:d.points||[]};renderData(currentDetails.points);
    }catch(e){if(gen===detailsGeneration)dataPlaceholder(e.message);}
  }
  function loadActive(){
    const id=activeTab();
    details.hidden=id!=="svp-plot-tab"&&id!=="svp-data-tab";
    if(id==="svp-map-tab")plotView("map");
    else if(id==="svp-statistics-tab")plotView("stats");
    else if(id==="svp-plot-tab")plotView("plot");
    else if(id==="svp-data-tab")loadData();
  }
  function choose(row){
    const same=selected===String(row.id);
    selected=String(row.id);
    if(!same){detailsGeneration++;currentDetails=null;loaded.plot=null;pending.plot=null;}
    renderRows();detailLine(row);dataPlaceholder("Open Data Table to view stored samples.");
    root?.dispatchEvent(new CustomEvent("svp:show-profile"));
    if(window.bootstrap?.Tab)bootstrap.Tab.getOrCreateInstance($("svp-plot-tab")).show();
    details.hidden=false;plotView("plot");
    if(window.matchMedia("(max-width:1199px)").matches)$("svpRightPanel")?.scrollIntoView({block:"start",behavior:"smooth"});
  }
  async function refresh(){
    const gen=++generation;
    try{
      const d=await getJson("/svp/api/list/");
      if(gen!==generation)return;
      rows=Array.isArray(d.rows)?d.rows:[];
      const persisted=rows.find(r=>String(r.id)===selected);
      selected=persisted?String(persisted.id):null;currentDetails=null;detailsGeneration++;
      renderRows();detailLine(persisted);dataPlaceholder("Open Data Table to view stored samples.");
      resetPlots();loadActive();
    }catch(e){
      if(gen!==generation)return;
      body.innerHTML=`<tr><td colspan="17" class="text-danger p-3">${escapeHtml(e.message)}</td></tr>`;
    }
  }
  table.querySelectorAll("th[data-field]").forEach(th=>{
    th.tabIndex=0;th.title=(th.title?th.title+" · ":"")+"Click to sort";
    const sortClick=()=>{sort={field:th.dataset.field,desc:sort.field===th.dataset.field?!sort.desc:false};renderRows();};
    th.addEventListener("click",sortClick);th.addEventListener("keydown",e=>{if(e.key==="Enter"||e.key===" "){e.preventDefault();sortClick();}});
  });
  selectAll?.addEventListener("change",()=>{checked=selectAll.checked?new Set(rows.map(r=>String(r.id))):new Set();renderRows();});
  deleteBtn?.addEventListener("click",async()=>{
    if(!checked.size||!confirm(`Delete ${checked.size} selected SVP cast(s) and their stored measurements?`))return;
    const fd=new FormData();checked.forEach(id=>fd.append("ids[]",id));deleteBtn.disabled=true;
    try{
      await getJson("/svp/api/delete-selected/",{method:"POST",headers:{"X-CSRFToken":token()},body:fd});
      checked.clear();refresh();
    }catch(e){alert(e.message);refreshChecks();}
  });
  exportBtn?.addEventListener("click",()=>{
    // Escape potentially spreadsheet-active text and preserve the exact log columns.
    function csv(v){v=String(v??"");if(/^[=+@-]/.test(v)&&!/^[-+]?\d+(?:\.\d+)?$/.test(v))v="'"+v;return '"'+v.replaceAll('"','""')+'"';}
    const output=[fields.map(d=>csv(d[1])).join(","),...sortedRows().map(r=>fields.map(d=>csv(cellValue(r,d))).join(","))].join("\r\n");
    const url=URL.createObjectURL(new Blob(["\ufeff"+output],{type:"text/csv;charset=utf-8"}));
    const a=document.createElement("a");a.href=url;a.download="SVP_Log.csv";document.body.append(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);
  });
  $("svpViewTabs").addEventListener("shown.bs.tab",loadActive);
  window.addEventListener("svp:profiles-changed",()=>{checked.clear();refresh();});
  const observer=new MutationObserver(()=>{resetPlots();loadActive();});
  observer.observe(document.documentElement,{attributes:true,attributeFilter:["data-bs-theme"]});
  observer.observe(document.body,{attributes:true,attributeFilter:["data-bs-theme"]});
  refresh();
}
