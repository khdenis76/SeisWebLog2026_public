// SWL_FILTER_SELECTION_V1
(function () {
  "use strict";
  const modal=document.getElementById("sourceSpsExportModal");
  if(!modal||modal.dataset.sseInit==="1")return;
  modal.dataset.sseInit="1";
  const $=id=>document.getElementById(id);
  const el=key=>$("sse_"+key);
  const form=$("sourceSpsExportForm");
  const keys=["version","output","line_mode","scope","prefix","suffix","combined_name","header","micros","legacy","tide_mode","increment","side","day_mode","start_year"];
  let data=null, priorVersion="1", selected=[], busy=false, openSerial=0;
  const lastByProject=new Map();

  function selection(){
    return [...new Set(Array.from(document.querySelectorAll("#sps-table-tbody tr:not(.d-none):not([hidden]) .row-check:checked")).map(x=>x.closest("tr")?.dataset.sailline).filter(Boolean))];
  }
  function syncExportButton(){
    const button=$("source-sps-export-button");
    if(!button)return;
    const count=selection().length;
    button.disabled=count===0;
    button.title=count===0?"Select at least one SPS sequence":("Export "+count+" selected sequence"+(count===1?"":"s"));
  }
  // Delegation survives table filtering and AJAX row replacement. The select-all
  // handler changes checkbox properties, so synchronize after that event too.
  document.addEventListener("change",e=>{
    if(e.target?.matches?.("#sps-table-tbody .row-check,#sps-check-all")){
      syncExportButton();queueMicrotask(syncExportButton);
    }
  });
  document.addEventListener("click",e=>{if(e.target?.closest?.("#sps-table"))queueMicrotask(syncExportButton);});
  document.addEventListener("sps:filtered",()=>queueMicrotask(syncExportButton),true);
  const selectionPanel=$("shots-pane")||$("sps-table")||$("sps-table-tbody");
  if(selectionPanel) new MutationObserver(syncExportButton).observe(selectionPanel,{childList:true,subtree:true,attributes:true,attributeFilter:["checked"]});
  syncExportButton();

  function message(value,type="info"){
    const box=$("sourceSpsMsg");
    box.className="alert alert-"+type+" py-2";
    box.textContent=value;
  }
  function configMessage(value,type="muted"){
    const box=el("config_status");
    box.className="form-text mt-2 text-"+type;
    box.textContent=value;
  }
  function codes(){return Array.from(el("codes").querySelectorAll("input:checked")).map(x=>x.value);}
  function setCodes(list){el("codes").querySelectorAll("input").forEach(x=>{x.checked=list.includes(x.value);});}
  function configRows(){return Array.isArray(data?.config?.configs)?data.config.configs:[];}
  function currentConfig(){return configRows().find(c=>c.id===el("config_select").value);}
  function showFilename(){
    el("filename").textContent=el("prefix").value+(el("output").value==="combined"?el("combined_name").value:(selected[0]||"SAIL_LINE"))+el("suffix").value;
  }
  function update(){
    const version=el("version").value;
    if(priorVersion!==version){
      if(version==="2")el("micros").checked=false;
      priorVersion=version;
    }
    const header=data?.project_headers?.[version]||"";
    el("header_text").value=header;
    el("header_status").className="small mb-2 "+(header?"text-success":"text-danger");
    el("header_status").textContent="Source SPS "+(version==="1"?"1.0":"2.1")+(header?" — project header loaded.":" — missing. Upload it in Base Project Settings.");
    el("start_year_box").hidden=el("day_mode").value!=="continuous";
    el("conversion").hidden=el("line_mode").value!=="source";
    el("combined_box").hidden=el("output").value!=="combined";
    el("header_box").hidden=!el("header").checked;
    el("legacy_box").hidden=el("version").value!=="2"||el("line_mode").value!=="sail";
    el("confirm_box").hidden=el("tide_mode").value!=="raw";
    if(el("tide_mode").value!=="raw")el("confirm").checked=false;
    el("tide_help").textContent=el("tide_mode").value==="raw"?"Raw depth − signed tide = MSL water depth. Signed tide is written to elevation. Never use on already-corrected depths.":el("tide_mode").value==="level"?"Keep existing water depth; write signed predicted tide into elevation.":"Depth and elevation unchanged. Gun depth remains unchanged in every mode.";
    el("tide_help").className="alert alert-"+(el("tide_mode").value==="raw"?"warning":"info")+" py-2 mt-3 mb-0";
    el("count").textContent=el("scope").value==="all"?((data?.count||0)+" sail lines in active project"):selected.length+" selected sail lines";
    showFilename();el("preview").hidden=true;
    syncControls();
  }
  function syncControls(){
    const unavailable=busy||!data, canEdit=!unavailable&&data.can_edit;
    const config=currentConfig(), name=el("config_name").value.trim();
    el("config_select").disabled=unavailable;
    el("config_name").disabled=!canEdit;
    el("config_save").disabled=!canEdit||!name;
    el("config_update").disabled=!canEdit||!config||!name;
    el("config_delete").disabled=!canEdit||!config;
    el("config_refresh").disabled=unavailable;
    el("config_download").disabled=unavailable||!configRows().length;
    el("config_import").disabled=!canEdit;
    const noLines=el("scope").value==="selected"&&selected.length===0;
    const missingHeader=el("header").checked&&!data?.project_headers?.[el("version").value];
    el("preview_btn").disabled=unavailable||noLines||missingHeader;
    el("export_btn").disabled=unavailable||noLines||missingHeader;
    for(const key of [...keys,"header_text","confirm"])el(key).disabled=unavailable;
    modal.querySelectorAll("[data-fire-preset], #sse_codes input").forEach(node=>{node.disabled=unavailable;});
  }
  function toggleBusy(on){busy=on;syncControls();}
  function collectSettings(){
    const settings={codes:codes()};
    keys.forEach(k=>{if(k!=="scope")settings[k]=el(k).type==="checkbox"?el(k).checked:el(k).value;});
    return settings;
  }
  function applySettings(config){
    const settings={...data.defaults,...(config?.settings||{})};
    for(const k of keys){
      if(settings[k]!==undefined){
        if(el(k).type==="checkbox")el(k).checked=Boolean(settings[k]);
        else el(k).value=settings[k];
      }
    }
    // Export-all is an explicit per-operation choice, never inherited from presets.
    el("scope").value="selected";
    el("confirm").checked=false;
    priorVersion=el("version").value;
    setCodes(Array.isArray(settings.codes)?settings.codes:String(data.production||"A").split(""));
    el("config_name").value=config?.name||"";
    update();
  }
  function renderConfigs(id=""){
    const select=el("config_select");select.replaceChildren();
    const manual=document.createElement("option");manual.value="";manual.textContent="Manual settings";select.append(manual);
    for(const row of configRows()){
      const o=document.createElement("option");o.value=row.id;o.textContent=row.name;select.append(o);
    }
    select.value=configRows().some(x=>x.id===id)?id:"";
    syncControls();
  }
  function renderCodes(info){
    el("codes").replaceChildren();
    for(const code of info.codes){
      const wrap=document.createElement("div");wrap.className="form-check";
      const inp=document.createElement("input");inp.className="form-check-input";inp.type="checkbox";inp.id="sse_fire_"+code;inp.value=code;
      const lab=document.createElement("label");lab.className="form-check-label";lab.htmlFor=inp.id;lab.textContent=code;
      wrap.append(inp,lab);el("codes").append(wrap);
    }
  }
  function baseRequest(action){
    return {action,project_id:data.project_id,revision:data.config.revision||0};
  }
  function exportRequest(action){
    return {...baseRequest(action),...collectSettings(),scope:el("scope").value,selected,confirm:el("confirm").checked};
  }
  function configRequest(action){
    return {...baseRequest(action),id:el("config_select").value||null,name:el("config_name").value.trim(),settings:collectSettings()};
  }
  async function send(body){
    return fetch(modal.dataset.exportUrl,{method:"POST",credentials:"same-origin",
      headers:{"Content-Type":"application/json","X-CSRFToken":form.querySelector("[name=csrfmiddlewaretoken]").value},body:JSON.stringify(body)});
  }
  async function readInfo(){
    const response=await fetch(modal.dataset.exportUrl,{credentials:"same-origin",cache:"no-store"});
    const info=await response.json();
    if(!response.ok||!info.ok)throw new Error(info.error||"Unable to load export options.");
    return info;
  }
  function downloadBlob(blob,name){
    const url=URL.createObjectURL(blob),a=document.createElement("a");
    a.href=url;a.download=name;document.body.append(a);a.click();a.remove();
    setTimeout(()=>URL.revokeObjectURL(url),60000);
  }
  async function submitExport(action){
    if(busy||!data)return;
    const body=exportRequest(action);toggleBusy(true);
    message("Validating source SPS data. Please wait…");
    try{
      const response=await send(body);
      const isJSON=(response.headers.get("content-type")||"").includes("application/json");
      if(isJSON){
        const result=await response.json();
        if(!response.ok||!result.ok)throw new Error(result.error||"Export request failed.");
        if(action==="preview"){
          el("preview").hidden=false;
          el("preview_summary").textContent=result.records.toLocaleString()+" records, "+result.line_count+" sail lines, "+result.files.length+" output file(s)."+(result.truncated?" First 100 sail lines shown.":"");
          const tbody=el("preview_rows");tbody.replaceChildren();
          for(const item of result.stats){
            const tr=document.createElement("tr");
            for(const value of [item.sail,item.rows,item.direction||"—",item.mapping?.["1"]??"—",item.mapping?.["2"]??"—",item.mapping?.["3"]??"—"]){
              const td=document.createElement("td");td.textContent=value;tr.append(td);
            }
            tbody.append(tr);
          }
          message("Validation passed. Review the line mapping, then export.","success");
        }
        return;
      }
      if(!response.ok)throw new Error("HTTP "+response.status+" — server could not export.");
      const disposition=response.headers.get("content-disposition")||"";
      const match=disposition.match(/filename\*\s*=\s*UTF-8''([^;]+)|filename\s*=\s*"([^"]+)"|filename\s*=\s*([^;]+)/i);
      const filename=match?(match[1]?decodeURIComponent(match[1]):(match[2]||match[3]).trim()):"Source_SPS.zip";
      downloadBlob(await response.blob(),filename);
      message("Export complete: "+filename,"success");
    }catch(err){message(err.message||String(err),"danger");}
    finally{toggleBusy(false);}
  }
  async function submitConfig(action,documentValue){
    if(busy||!data||!data.can_edit)return;
    const oldId=el("config_select").value;
    const body=action==="config_import"?{...baseRequest(action),document:documentValue}:configRequest(action);
    toggleBusy(true);configMessage("Saving configuration…");
    try{
      const response=await send(body);
      const result=await response.json();
      if(!response.ok||!result.ok)throw new Error(result.error||"Configuration request failed.");
      data.config=result.config;
      const ident=action==="config_import"?oldId:result.selected_id||"";
      renderConfigs(ident);
      lastByProject.set(data.project_id,ident);
      // The saved values are already displayed; don't reset scope or tide check
      // just because a config was saved. Loading a config does reset them.
      if(action==="config_delete")el("config_name").value="";
      else if(result.selected_id)el("config_name").value=currentConfig()?.name||"";
      configMessage(result.message,"success");
    }catch(err){configMessage(err.message||String(err),"danger");}
    finally{toggleBusy(false);}
  }
  modal.addEventListener("show.bs.modal",async e=>{
    selected=selection();syncExportButton();
    if(!selected.length){e.preventDefault();return;}
    const serial=++openSerial;
    data=null;toggleBusy(true);message("Loading current project and fire codes…");
    try{
      const info=await readInfo();
      if(serial!==openSerial)return;
      data=info;renderCodes(info);
      const remembered=lastByProject.get(info.project_id);
      const legacy=info.config.configs.find(c=>c.name==="Previous settings")?.id;
      renderConfigs(remembered??legacy??"");
      applySettings(currentConfig());
      configMessage(configRows().length?"Choose a saved configuration or edit the current settings.":"No saved configurations. Enter a name and use Save new.");
      message("Ready. Choose export options and validate.");
    }catch(err){
      if(serial===openSerial)message(err.message,"danger");
    }finally{if(serial===openSerial)toggleBusy(false);}
  });
  modal.addEventListener("hidden.bs.modal",()=>{++openSerial;syncExportButton();});
  form.addEventListener("change",e=>{if(!e.target.id.startsWith("sse_config_"))update();});
  form.addEventListener("input",e=>{if(e.target.id==="sse_config_name")syncControls();else if(!e.target.id.startsWith("sse_config_"))update();});
  el("config_select").addEventListener("change",()=>{
    if(!data||busy)return;
    const config=currentConfig();lastByProject.set(data.project_id,config?.id||"");
    if(config){applySettings(config);configMessage("Applied "+config.name+".","success");}
    else{el("config_name").value="";el("confirm").checked=false;el("scope").value="selected";update();configMessage("Manual settings. Save as a new configuration if needed.");}
  });
  el("config_refresh").addEventListener("click",async()=>{
    if(!data||busy)return;
    const oldId=el("config_select").value;toggleBusy(true);
    try{
      const info=await readInfo();
      if(info.project_id!==data.project_id)throw new Error("Active project changed. Close and reopen this dialog.");
      data.config=info.config;data.project_headers=info.project_headers;renderConfigs(oldId);
      if(currentConfig()) applySettings(currentConfig());
      else {el("config_name").value="";update();}
      configMessage("Saved configurations refreshed.","success");
    }catch(err){configMessage(err.message,"danger");}
    finally{toggleBusy(false);}
  });
  el("config_save").addEventListener("click",()=>submitConfig("config_create"));
  el("config_update").addEventListener("click",()=>{
    const config=currentConfig();
    if(config&&window.confirm('Update "'+config.name+'" with the current settings?'))submitConfig("config_update");
  });
  el("config_delete").addEventListener("click",()=>{
    const config=currentConfig();
    if(config&&window.confirm('Delete configuration "'+config.name+'"?'))submitConfig("config_delete");
  });
  el("config_download").addEventListener("click",()=>{
    if(data&&!busy&&configRows().length)downloadBlob(new Blob([JSON.stringify(data.config,null,2)+"\n"],{type:"application/json"}),"source_sps_export.json");
  });
  el("config_import").addEventListener("click",()=>el("config_file").click());
  el("config_file").addEventListener("change",async()=>{
    const file=el("config_file").files[0];if(!file)return;
    try{
      if(file.size>3*1024*1024)throw new Error("Configuration JSON is too large.");
      const incoming=JSON.parse(await file.text());
      if(!window.confirm("Import named Source SPS configurations? Matching names will be skipped."))return;
      await submitConfig("config_import",incoming);
    }catch(err){configMessage(err.message,"danger");}
    finally{el("config_file").value="";}
  });
  modal.querySelectorAll("[data-fire-preset]").forEach(btn=>btn.addEventListener("click",()=>{
    if(!data||busy)return;
    const k=btn.dataset.firePreset;setCodes(k==="all"?data.codes:String(data[k]||"").split(""));update();
  }));
  el("preview_btn").addEventListener("click",()=>submitExport("preview"));
  form.addEventListener("submit",e=>{e.preventDefault();submitExport("export");});
  syncControls();
})();
