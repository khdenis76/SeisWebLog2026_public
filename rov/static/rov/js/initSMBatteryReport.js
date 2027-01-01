// SM battery report and shared project-specific model definitions.
export function initSMBatteryReport() {
    const form = document.getElementById("sm-battery-report-form");
    if (!form || form.dataset.initialized === "true") return;
    form.dataset.initialized = "true";
    const status = document.getElementById("sm-battery-report-status");
    const rows = document.getElementById("sm-battery-model-rows");
    const template = document.getElementById("sm-battery-model-template");
    const saveButton = document.getElementById("sm-battery-save-config");
    const loadButton = document.getElementById("sm-battery-load-config");
    const addButton = document.getElementById("sm-battery-add-model");
    let revision = 0, canEdit = false, loaded = false, busy = false;
    const val = name => form.elements.namedItem(name).value;
    const say = (message, type) => { status.className = "mt-3 alert alert-" + type; status.textContent = message; };
    function refreshButtons() {
        for (const button of form.querySelectorAll("button")) button.disabled = busy;
        saveButton.disabled = busy || !loaded || !canEdit;
        addButton.disabled = busy || rows.children.length >= 8;
        for (const button of form.querySelectorAll('button[type="submit"]')) button.disabled = busy || !loaded;
    }
    function addModel(model={}) {
        if (rows.children.length >= 8) return;
        const card = template.content.firstElementChild.cloneNode(true);
        for (const field of card.querySelectorAll("[data-field]")) {
            if (Object.prototype.hasOwnProperty.call(model,field.dataset.field)) field.value=model[field.dataset.field];
        }
        card.querySelector(".sm-battery-remove-model").addEventListener("click",()=>{card.remove();refreshButtons();});
        const mode=card.querySelector('[data-field="start_mode"]'), buffer=card.querySelector('[data-field="buffer"]');
        const update=()=>{if(mode.value==="start_only"){buffer.value="0";buffer.readOnly=true;}else buffer.readOnly=false;};
        mode.addEventListener("change",update);update();rows.appendChild(card);refreshButtons();
    }
    addButton.addEventListener("click",()=>addModel({}));
    function applyConfig(c) {
        form.reset();
        const fields={
            cap_zxplr:c.caps.ZXPLR,cap_mass:c.caps.MASS,cap_z700:c.caps.Z700,cap_obx:c.caps["OBX2-125"],
            range_zxplr:c.ranges.ZXPLR,range_z700:c.ranges.Z700,range_obx:c.ranges["OBX2-125"],
            mass_buffer:c.mass_buffer,obx_buffer:c.obx_buffer,critical:c.critical,warning:c.warning,
        };
        for (const [k,v] of Object.entries(fields)) form.elements.namedItem(k).value=v;
        form.elements.namedItem("legacy_zxplr").checked=c.legacy_zxplr;
        rows.replaceChildren();for (const model of c.models || []) addModel(model);
    }
    function getConfig() {
        const num=name=>Number(val(name));
        const models=[...rows.children].map(card=>{
            const m={};for(const f of card.querySelectorAll("[data-field]")) m[f.dataset.field]=f.type==="number"?Number(f.value):f.value.trim();
            return m;
        });
        return {
            caps:{ZXPLR:num("cap_zxplr"),MASS:num("cap_mass"),Z700:num("cap_z700"),"OBX2-125":num("cap_obx")},
            ranges:{ZXPLR:val("range_zxplr"),Z700:val("range_z700"),"OBX2-125":val("range_obx")},
            mass_buffer:num("mass_buffer"),obx_buffer:num("obx_buffer"),critical:num("critical"),warning:num("warning"),
            legacy_zxplr:form.elements.namedItem("legacy_zxplr").checked,models,
        };
    }
    async function httpJson(response) {
        let json;try{json=await response.json();}catch(_){throw new Error("Unexpected server response. Sign in again and reload ROV.");}
        if(!response.ok||!json.ok)throw new Error(json.error||("HTTP "+response.status));
        return json;
    }
    function validate() {
        if (!form.reportValidity()) return null;
        const c=getConfig();
        if(c.critical>=c.warning){say("Warning must exceed the critical threshold.","warning");return null;}
        for(const m of c.models){
            if(!m.part_mask&&!m.remote_mask&&!m.au_mask){say(m.name+": enter at least one model mask.","warning");return null;}
        }
        return c;
    }
    async function loadConfig(showMessage=false) {
        busy=true;loaded=false;refreshButtons();
        try {
            const r=await httpJson(await fetch(form.dataset.configUrl,{credentials:"same-origin",cache:"no-store",headers:{"X-Requested-With":"XMLHttpRequest"}}));
            if(String(r.project_id)!==String(form.dataset.projectId))throw new Error("Active project changed. Refresh the ROV page.");
            revision=r.document.revision;canEdit=r.can_edit;applyConfig(r.document.config);loaded=true;
            if(showMessage)say("Project configuration loaded.","success");
        }catch(err){say("Cannot load the saved model configuration: "+err.message,"danger");}
        finally{busy=false;refreshButtons();}
    }
    loadButton.addEventListener("click",()=>loadConfig(true));
    document.getElementById("sm-battery-reset")?.addEventListener("click",()=>{
        form.reset();rows.replaceChildren();refreshButtons();
        say("Built-in V5 defaults restored for this form. Save project configuration to persist.","info");
    });
    saveButton.addEventListener("click",async()=>{
        if(!loaded||!canEdit)return;
        const c=validate();if(!c)return;
        busy=true;refreshButtons();
        try{
            const r=await httpJson(await fetch(form.dataset.configUrl,{method:"POST",credentials:"same-origin",
                headers:{"Content-Type":"application/json","X-CSRFToken":val("csrfmiddlewaretoken"),"X-Requested-With":"XMLHttpRequest"},
                body:JSON.stringify({project_id:form.dataset.projectId,revision,config:c})}));
            revision=r.document.revision;applyConfig(r.document.config);say("Project node model configuration saved.","success");
        }catch(err){say(err.message,"danger");}finally{busy=false;refreshButtons();}
    });
    form.addEventListener("submit", async event => {
        event.preventDefault();if(!loaded)return;
        const config=validate();if(!config)return;
        const fmt=event.submitter?.dataset.format||"pdf";
        busy=true;refreshButtons();say("Generating "+fmt.toUpperCase()+" report from Survey Manager data…","info");
        try {
            const response=await fetch(form.dataset.url,{method:"POST",credentials:"same-origin",
                headers:{"Content-Type":"application/json","X-CSRFToken":val("csrfmiddlewaretoken"),"X-Requested-With":"XMLHttpRequest"},
                body:JSON.stringify({format:fmt,project_id:form.dataset.projectId,config})});
            if(!response.ok){
                let message="Report failed (HTTP "+response.status+").";
                try{message=(await response.json()).error||message;}catch(_){}
                throw new Error(message);
            }
            const disp=response.headers.get("Content-Disposition")||"";
            if(!disp.toLowerCase().includes("attachment"))throw new Error("Unexpected response. Refresh the ROV page.");
            const blob=await response.blob(), name=disp.match(/filename="?([^";]+)"?/i)?.[1]||("SM_Battery_Life."+fmt);
            const url=URL.createObjectURL(blob),a=document.createElement("a");
            a.href=url;a.download=name;document.body.appendChild(a);a.click();a.remove();
            setTimeout(()=>URL.revokeObjectURL(url),1000);
            say("Report generated. Open the downloaded HTML in your browser, or PDF in a PDF viewer.","success");
        }catch(err){say(err.message||"Report generation failed.","danger");}
        finally{busy=false;refreshButtons();}
    });
    refreshButtons();loadConfig();
}
