// Shared stable column sorting for SHOT summary and MFA file list.
// Move the existing DOM rows (rather than recreating them) to retain selection.
function textValue(cell) {
  return cell?.textContent.trim() || "";
}
const collator = new Intl.Collator(undefined, {numeric:true, sensitivity:"base"});
function compareValues(a,b,descending) {
  const missing = v => v === "" || v == null || v === "-" || v === "—" || v === "None";
  if (missing(a) || missing(b)) return missing(a) === missing(b) ? 0 : missing(a) ? 1 : -1;
  const n = v => /^[-+]?\d+(?:\.\d+)?$/.test(String(v).trim()) ? Number(v) : null;
  const na=n(a), nb=n(b);
  const value = na !== null && nb !== null ? na-nb : collator.compare(String(a),String(b));
  return descending ? -value : value;
}

export function initSourceTableHeaders() {
  const shot = document.getElementById("st-sailline-summary-table");
  const mfa = document.querySelector(".mfa-files-table");
  const shotFields = [null,"line-code","seq","attempt","in-sl","shotcount","prod","nonprod","kill","fsp","lsp","fgsp","lgsp",
    "diff_attempt","diff_seq","diff_point","diff_pointcode","diff_firecode","diff_waterdepth","diff_easting","diff_northing",
    "diff_elevation","diff_jday","diff_hour","diff_minute","diff_second","diff_microsecond","qc_allmatch","qc_anymatch"];
  function setup(table, selector, fieldForIndex) {
    if (!table) return null;
    const body = table.tBodies[0];
    const headers = [...table.tHead.rows[0].cells];
    let state = null;
    const seen = new WeakSet(body.querySelectorAll(selector));
    let original = [...body.querySelectorAll(selector)];
    function apply() {
      if (!state) return;
      const rows = [...body.querySelectorAll(selector)];
      const {index,desc,attribute} = state;
      const field = attribute || fieldForIndex(index);
      const value = row => {
        const raw = field ? row.getAttribute("data-"+field) : null;
        // Difference columns display icons; sort on the actual numeric QC delta.
        return raw !== null ? raw : textValue(row.cells[index]);
      };
      rows.sort((a,b) => compareValues(value(a),value(b),desc));
      const fragment=document.createDocumentFragment();
      rows.forEach(row => fragment.append(row));
      body.append(fragment);
      headers.forEach(th => th.removeAttribute("aria-sort"));
      if (headers[index]) headers[index].setAttribute("aria-sort",desc ? "descending":"ascending");
    }
    headers.slice(1).forEach((th,i) => {
      const index=i+1;
      th.classList.add("swl-sort-header");th.tabIndex=0;
      th.title=th.title || "Click to sort ascending/descending";
      const activate=() => {
        state={index,desc:state?.index===index ? !state.desc : false};
        apply();
      };
      th.addEventListener("click",activate);
      th.addEventListener("keydown",event => {if(event.key==="Enter" || event.key===" "){event.preventDefault();activate();}});
    });
    new MutationObserver(() => {
      const rows=[...body.querySelectorAll(selector)];
      if (rows.some(row=>!seen.has(row))) {
        rows.forEach(row=>seen.add(row));
        original=rows;
        apply();
      }
    }).observe(body,{childList:true});
    return {
      set(index,desc,attribute){state={index,desc,attribute};apply();},
      clear(){state=null;headers.forEach(th=>th.removeAttribute("aria-sort"));const present=new Set(body.querySelectorAll(selector));const fragment=document.createDocumentFragment();original.filter(r=>present.has(r)).forEach(r=>fragment.append(r));body.append(fragment);},
      get(){return state;}
    };
  }
  const controller = setup(shot,"tr[data-line-code]",i=>shotFields[i]);
  setup(mfa,"tr[data-mfa-file-id]",i=>({1:"mfa-file-id",2:"line",3:"seq",4:"attempt",9:"pages",10:"rows",11:"total-shots",12:"first-shot",13:"last-shot",14:"imported"})[i] || null);
  // Share SHOT's existing Sort modal with the column header state.
  if (controller) {
    const modal=document.getElementById("shotSortModal"), key=document.getElementById("shot-sort-key");
    const keys={line_code:[1,"line-code"],line:[1,"line"],attempt:[3,"attempt"],seq:[2,"seq"],shotcount:[5,"shotcount"],diffsum:[1,"diffsum-value"],in_sl:[4,"in-sl"],qc_all:[27,"qc_allmatch"],qc_any:[28,"qc_anymatch"]};
    modal?.addEventListener("show.bs.modal",()=>{
      const state=controller.get();
      if(!state)return;
      const match=Object.entries(keys).find(([k,[i,attr]])=>state.index===i && (state.attribute||shotFields[i])===attr);
      if(match)key.value=match[0];
      document.getElementById(state.desc?"shot-sort-desc":"shot-sort-asc").checked=true;
    });
    document.getElementById("shot-sort-apply")?.addEventListener("click",()=>{
      const [i,attr]=keys[key.value]||keys.line_code;
      controller.set(i,document.getElementById("shot-sort-desc").checked,attr);
      bootstrap.Modal.getInstance(modal)?.hide();
    });
    document.getElementById("shot-sort-reset")?.addEventListener("click",()=>controller.clear());
  }
}

export function initMfaDelete() {
  const button = document.getElementById("mfa-delete-selected-btn");
  const body = document.getElementById("mfa-files-tbody");
  const status = document.getElementById("mfa-delete-status");
  if (!button || !body) return;
  let busy = false;
  const checked = () => [...body.querySelectorAll(".mfa-file-checkbox:checked")];
  const refresh = () => {button.disabled = busy || checked().length === 0;};
  body.closest("table").addEventListener("change",refresh);
  new MutationObserver(refresh).observe(body,{childList:true});
  button.addEventListener("click", async () => {
    const chosen = checked();
    if (!chosen.length || busy) return;
    if (!window.confirm("Delete " + chosen.length + " selected MFA file(s) and their imported QC records? This cannot be undone.")) return;
    const ids = chosen.map(cb=>Number(cb.value));
    busy = true; refresh(); status.textContent="Deleting…";
    const token = document.querySelector("[name=csrfmiddlewaretoken]")?.value || "";
    try {
      const response=await fetch(button.dataset.url,{method:"POST",credentials:"same-origin",headers:{"Content-Type":"application/json","X-CSRFToken":token,"X-Requested-With":"XMLHttpRequest"},body:JSON.stringify({ids})});
      const data=await response.json();
      if(!response.ok || !data.ok)throw new Error(data.error || "Delete failed");
      body.querySelectorAll("tr[data-mfa-file-id]").forEach(row=>{if(ids.includes(Number(row.dataset.mfaFileId)))row.remove();});
      if(!body.querySelector("tr[data-mfa-file-id]")){
        const row=body.insertRow();const cell=row.insertCell();cell.colSpan=15;cell.className="text-center text-muted py-4";cell.textContent="No MFA files imported yet.";
      }
      const selectAll=document.getElementById("mfa-select-all");
      selectAll.checked=false;selectAll.dispatchEvent(new Event("change",{bubbles:true}));
      status.textContent="Deleted "+data.deleted+" MFA file(s).";
    } catch(error){status.textContent=error.message || "Delete failed.";}
    finally{busy=false;refresh();}
  });
  refresh();
}
