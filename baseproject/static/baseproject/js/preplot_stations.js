import { getCSRFToken } from "./csrf.js";
import { showConfirmModal } from "./modalConfirm.js";
import { showAppToast } from "./toast.js";
import { renderBokehInto } from "./renderBokeh.js";

const byId = id => document.getElementById(id);
const positiveId = id => /^[1-9][0-9]*$/.test(String(id || ""));
const showTab = id => { const el = byId(id); if (el) bootstrap.Tab.getOrCreateInstance(el).show(); };
const number = n => Number(n).toLocaleString();

async function post(url, payload) {
  const response = await fetch(url, {
    method:"POST", credentials:"same-origin",
    headers:{"Content-Type":"application/json","X-CSRFToken":getCSRFToken(),"X-Requested-With":"XMLHttpRequest"},
    body:JSON.stringify(payload),
  });
  let data;
  try { data = await response.json(); } catch { throw new Error("Invalid server response (HTTP " + response.status + ")."); }
  if (!response.ok || !data.ok) throw new Error(data.error || "Request failed (HTTP " + response.status + ").");
  return data;
}

export function initPreplotStations() {
  const root = byId("swl-stations");
  if (!root || root.dataset.bound) return;
  root.dataset.bound = "1";
  let deleteBusy = false;
  const states = [
    { key:"rl", pt:"rp", label:"Receiver", table:byId("rlpreplotTable"), body:byId("rlBody"), main:"mainRPCheckBox" },
    { key:"sl", pt:"sp", label:"Source", table:byId("slpreplotTable"), body:byId("slBody"), main:"mainSPCheckBox" },
  ].map(s=>Object.assign(s,{ pane:byId(s.key+"-points-page"), slot:byId(s.key+"-points-div"), button:byId(s.pt+"DeleteBtn"), lineId:null, name:"", epoch:0, busy:false }));
  const checks = s => Array.from(s.slot.querySelectorAll("input."+s.pt+"_checkbox[data-point-id]")).filter(cb=>positiveId(cb.dataset.pointId));
  const selected = s => checks(s).filter(cb=>cb.checked);
  function status(s,message,variant="") {
    const el=s.pane.querySelector("[data-station-status]");
    el.textContent=message;
    el.dataset.variant=variant;
  }
  function sync(s) {
    const all=checks(s), chosen=selected(s);
    const unique=new Set(all.map(cb=>cb.closest("tr")?.cells[2]?.textContent.trim()).filter(Boolean));
    for (const [k,v] of Object.entries({line:s.name||"—",loaded:number(all.length),unique:number(unique.size),selected:number(chosen.length)})) {
      s.pane.querySelector('[data-station-stat="'+k+'"]').textContent=v;
    }
    const locked=s.busy||deleteBusy;
    for (const cb of all) {
      cb.disabled=locked;
      cb.closest("tr")?.classList.toggle("swl-station-selected",cb.checked);
    }
    const main=byId(s.main);
    if (main) {
      main.disabled=locked||!all.length;
      main.checked=!!all.length&&chosen.length===all.length;
      main.indeterminate=chosen.length>0&&chosen.length<all.length;
    }
    s.button.disabled=locked||!positiveId(s.lineId)||!chosen.length;
  }
  const syncAll=()=>states.forEach(sync);
  function open(s) { showTab("pills-stations-tab"); showTab(s.key+"-points-tab"); }
  function rowId(row,s) {return row.dataset.lineId || row.querySelector("."+s.key+"-preplot-checkbox")?.dataset.lineId;}
  function clear(s) {
    s.epoch++;
    s.lineId=null;s.name="";s.busy=false;
    s.slot.innerHTML="";
    status(s,"Select a "+s.label.toLowerCase()+" line in the left panel.");
    sync(s);
  }
  async function load(s,row) {
    const id=rowId(row,s);
    if (!positiveId(id)||deleteBusy) return;
    const epoch=++s.epoch;
    s.lineId=id;s.name=row.cells[1]?.textContent.trim()||id;s.busy=true;
    s.table.querySelectorAll("tr.pp-selected").forEach(r=>r.classList.remove("pp-selected"));
    row.classList.add("pp-selected");
    s.slot.innerHTML="";
    open(s);status(s,"Loading "+s.label.toLowerCase()+" stations…");sync(s);
    try {
      const data=await post(s.table.dataset.lineClickUrl,{line_id:id,tier_line:row.querySelector("."+s.key+"-preplot-checkbox")?.dataset.tierLine||null});
      if (s.epoch!==epoch) return;
      if (String(data.line_id)!==String(id)||typeof data.point_table!=="string") throw new Error("Unexpected line response.");
      s.slot.innerHTML=data.point_table;
      status(s,data.count ? "Select the points you want to delete." : "No points on this line.");
      if(data.html) {const panel=byId("lineDetailPanel");if(panel)panel.innerHTML=data.html;}
    } catch (err) {
      if(s.epoch!==epoch)return;
      s.lineId=null;
      status(s,err.message||"Could not load stations.","danger");
      showAppToast(err.message,{title:"Stations",variant:"danger"});
    } finally { if(s.epoch===epoch){s.busy=false;sync(s);} }
  }
  function updateLine(s,data) {
    const r=data.line_row;
    if(!r||!s.body)return;
    const row=Array.from(s.body.rows).find(row=>String(rowId(row,s))===String(r.ID));
    if(!row||row.cells.length<7)return;
    [r.Points,r.FirstPoint,r.LastPoint,Math.round(Number(r.LineLength)||0)].forEach((v,i)=>row.cells[i+2].textContent=v??"");
  }
  async function remove(s) {
    if(s.button.disabled||deleteBusy||s.busy) return;
    const chosen=selected(s);
    const ids=chosen.map(cb=>cb.dataset.pointId);
    if(!ids.length)return;
    const lineId=s.lineId,epoch=s.epoch,name=s.name;
    deleteBusy=true;syncAll();
    let committed=false, submitted=false;
    try {
      const confirmed=await showConfirmModal({
        title:"Delete "+s.label.toLowerCase()+" stations?",
        message:"Permanently delete "+number(ids.length)+" selected point record(s) from line "+name+"?",
        details:"This changes the project preplot and cannot be undone. Line statistics and geometry will be recalculated. Linked solution records will not be removed.",
        confirmText:"Delete "+number(ids.length)+" points",
        confirmClass:"btn-danger",iconClass:"fa-triangle-exclamation",
      });
      if(!confirmed)return;
      if(s.epoch!==epoch||s.lineId!==lineId)throw new Error("Selection changed. Select the stations again.");
      status(s,"Deleting selected stations…");
      submitted=true;
      const data=await post(s.button.dataset.deleteUrl,{project_id:root.dataset.projectId,line_id:lineId,point_ids:ids,confirmed:true});
      committed=true;
      if(s.epoch===epoch){
        if(typeof data.point_table==="string")s.slot.innerHTML=data.point_table;
        else {const gone=new Set(ids);for(const cb of checks(s))if(gone.has(cb.dataset.pointId))cb.closest("tr").remove();}
        for(const cb of checks(s))cb.checked=false;
        status(s,data.warning||number(data.deleted)+" point(s) deleted.","success");
      }
      updateLine(s,data);
      if(data.prep_stat&&byId("preplot-statcard"))byId("preplot-statcard").innerHTML=data.prep_stat;
      if(data.preplot_map)renderBokehInto("preplot-map-div",data.preplot_map);
      showAppToast(data.warning||number(data.deleted)+" point(s) deleted.",{title:"Preplot updated",variant:data.warning?"warning":"success"});
    } catch(err){
      // A lost HTTP response cannot establish whether the server committed.
      const message=committed?"Points deleted. Reload the page to refresh the map and statistics.":submitted?(err.message||"Request failed.")+" Reload the line before trying again.":err.message;
      if(submitted&&!committed){s.lineId=null;for(const cb of checks(s))cb.checked=false;}
      status(s,message,committed?"":"danger");
      showAppToast(message,{title:committed?"Preplot updated":"Station deletion",variant:committed?"warning":"danger"});
    } finally{deleteBusy=false;syncAll();}
  }
  for(const s of states){
    s.table?.addEventListener("click",ev=>{
      if(ev.target.closest("input,button,a,select,label,textarea"))return;
      const row=ev.target.closest("tbody tr");
      if(row&&s.table.contains(row))load(s,row);
    });
    s.slot.addEventListener("change",ev=>{
      if(s.busy||deleteBusy)return;
      if(ev.target.id===s.main)for(const cb of checks(s))cb.checked=ev.target.checked;
      else if(!ev.target.matches("."+s.pt+"_checkbox"))return;
      sync(s);
    });
    s.slot.addEventListener("click",ev=>{
      if(s.busy||deleteBusy||ev.target.closest("input,button,label,a,select"))return;
      const cb=ev.target.closest("tr[data-point-id]")?.querySelector("."+s.pt+"_checkbox");
      if(cb&&!cb.disabled&&positiveId(cb.dataset.pointId)){cb.checked=!cb.checked;sync(s);}
    });
    s.button.addEventListener("click",()=>remove(s));
    if(s.body)new MutationObserver(()=>clear(s)).observe(s.body,{childList:true});
    sync(s);
  }
  if(new URLSearchParams(location.search).get("tab")==="sequence-allocation")showTab("pills-sequence-allocation-tab");
}
