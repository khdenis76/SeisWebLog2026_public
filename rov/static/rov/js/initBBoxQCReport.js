import { getCSRFToken } from "../../baseproject/js/csrf.js";

export function initBBoxQCReport() {
  const btn = document.getElementById("btn-bbox-qc-report");
  const modal = document.getElementById("bboxQCReportModal");
  const form = document.getElementById("bbox-qc-report-form");
  const body = document.getElementById("bbox-list-tbody");
  if (!btn || !modal || !form || !body || btn.dataset.bound) return;
  btn.dataset.bound = "1";
  const el = id => document.getElementById(id);
  const mode = el("bbox-report-mode");
  const run = el("bbox-report-run");
  const status = el("bbox-report-status");
  let selection = [], busy = false;
  function selected() {
    return [...body.querySelectorAll(".bbox-file-checkbox:checked")].map(cb => ({
      id: Number(cb.value),
      name: cb.closest("tr")?.dataset.fileName || cb.value
    })).filter(f => Number.isSafeInteger(f.id) && f.id > 0);
  }
  function update() {
    const n = selected().length;
    btn.disabled = busy || n === 0;
    btn.title = n ? `Generate QC report for ${n} file(s)` : "Select Black Box files first";
  }
  // Select-all handlers programmatically change row checks. Defer refresh to
  // after their listeners, and observe data refreshes (upload/filter/delete).
  document.addEventListener("change", e => {
    if (e.target.matches(".bbox-file-checkbox, #bbox-file-check-all, #mainBboxFileCheckBox")) queueMicrotask(update);
  });
  new MutationObserver(update).observe(body,{childList:true,subtree:true});
  el("bbox-report-depth-filter").addEventListener("change",e=>{
    el("bbox-report-min-depth").disabled = !e.target.checked;
  });
  btn.addEventListener("click", () => {
    selection=selected();
    if (!selection.length) return;
    el("bbox-report-selection").textContent = `${selection.length} selected file(s)`;
    el("bbox-report-file-list").textContent = selection.map(f=>`#${f.id} — ${f.name}`).join(" · ");
    mode.disabled = selection.length===1;
    if(mode.disabled)mode.value="combined";
    status.textContent="";
    bootstrap.Modal.getOrCreateInstance(modal).show();
  });
  modal.addEventListener("hide.bs.modal", e=>{if(busy)e.preventDefault();});
  form.addEventListener("submit",async e=>{
    e.preventDefault();
    if(busy || !selection.length) return;
    const sections=[...form.querySelectorAll(".bbox-report-section:checked")].map(c=>c.value);
    if (!sections.length) {status.className="mt-3 small text-danger";status.textContent="Select at least one QC section.";return;}
    if(selection.length>100){status.className="mt-3 small text-danger";status.textContent="Select at most 100 files per request.";return;}
    const payload={ids:selection.map(f=>f.id),project_id:btn.dataset.projectId,mode:mode.value,
      format:el("bbox-report-format").value,sections,
      depth_filter:el("bbox-report-depth-filter").checked,minimum_depth:Number(el("bbox-report-min-depth").value),
      depth_convention:el("bbox-report-convention").value,radial_limit:Number(el("bbox-report-radial").value),
      gap_seconds:Number(el("bbox-report-gap").value)};
    busy=true;update();run.disabled=true;
    const original=run.innerHTML;
    run.innerHTML='<span class="spinner-border spinner-border-sm me-2" aria-hidden="true"></span>Generating…';
    status.className="mt-3 small text-muted";status.textContent="Reading selected files and generating QC reports. Large PDF reports can take longer.";
    try {
      const response=await fetch(btn.dataset.url,{method:"POST",headers:{"Content-Type":"application/json",
        "X-CSRFToken":form.querySelector('[name="csrfmiddlewaretoken"]')?.value||getCSRFToken(),"X-Requested-With":"XMLHttpRequest"},body:JSON.stringify(payload)});
      const type=response.headers.get("Content-Type")||"";
      if (!response.ok || response.redirected || type.includes("application/json") || !response.headers.get("Content-Disposition")) {
        const data=type.includes("application/json")?await response.json():{};
        throw new Error(data.error||"Report request failed. Refresh the page or check the server log.");
      }
      const blob=await response.blob();
      const disposition=response.headers.get("Content-Disposition");
      const match=disposition.match(/filename="([^"]+)"/i)||disposition.match(/filename=([^;]+)/i);
      const name=match?match[1].trim():`BlackBox_QC.${payload.format==="both"||(payload.mode==="individual"&&selection.length>1)?"zip":payload.format}`;
      const url=URL.createObjectURL(blob), a=document.createElement("a");
      a.href=url;a.download=name;document.body.appendChild(a);a.click();a.remove();
      setTimeout(()=>URL.revokeObjectURL(url),30000);
      status.className="mt-3 small text-success";status.textContent="Report generated. Download started.";
    } catch(err) {status.className="mt-3 small text-danger";status.textContent=err.message||"Report generation failed.";}
    finally{busy=false;run.disabled=false;run.innerHTML=original;update();}
  });
  update();
}
