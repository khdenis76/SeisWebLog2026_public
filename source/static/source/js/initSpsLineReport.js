// Report actions follow the exact same visible SPS checkbox selection as Delete.
export function initSpsLineReport() {
    const button = document.getElementById("sps-report-button");
    const body = document.getElementById("sps-table-tbody");
    const status = document.getElementById("sps-report-status");
    if (!button || !body || !status || button.dataset.initialized) return;
    button.dataset.initialized = "1";
    const menu = button.parentElement;
    let busy = false;
    const selected = () => Array.from(new Set(Array.from(
        body.querySelectorAll("tr:not(.d-none) input.row-check:checked"),
        cb => Number(cb.closest("tr")?.dataset.id)).filter(id => Number.isSafeInteger(id) && id > 0)));
    function refresh() {
        button.disabled = busy || !selected().length;
        menu.querySelectorAll("[data-sps-report]").forEach(el => {el.disabled = button.disabled;});
    }
    document.getElementById("sps-table")?.addEventListener("change",refresh);
    body.addEventListener("sps:filtered",refresh);
    new MutationObserver(refresh).observe(body,{childList:true,subtree:true,attributes:true,attributeFilter:["class"]});
    function csrf() {
        const hidden = document.querySelector("[name=csrfmiddlewaretoken]")?.value;
        return hidden || decodeURIComponent(document.cookie.split(";").map(v=>v.trim())
            .find(v=>v.startsWith("csrftoken="))?.slice(10) || "");
    }
    menu.addEventListener("click",async event => {
        const action = event.target.closest("[data-sps-report]");
        if (!action || busy) return;
        const ids = selected();
        if (!ids.length) return;
        const format = action.dataset.spsReport;
        const original = button.innerHTML;
        busy = true;
        refresh();
        button.innerHTML = '<span class="spinner-border spinner-border-sm me-1"></span> Report';
        status.classList.remove("text-danger");
        const multiple = ids.length > 1;
        status.textContent = multiple
            ? "Generating "+ids.length+" separate "+format.toUpperCase()+" reports (ZIP)…"
            : "Generating "+format.toUpperCase()+" report…";
        try {
            const response = await fetch(button.dataset.url,{
                method:"POST", credentials:"same-origin",
                headers:{"Content-Type":"application/json","X-CSRFToken":csrf()},
                body:JSON.stringify({ids,format,project_id:Number(button.dataset.projectId),
                    theme:document.documentElement.getAttribute("data-bs-theme")==="dark"?"dark":"light",
                    apply_tide:document.getElementById("source-apply-tide")?.checked !== false})
            });
            const type = response.headers.get("content-type") || "";
            const expectedType = multiple ? "application/zip" : (format==="pdf"?"application/pdf":"text/html");
            if (!response.ok || !type.toLowerCase().includes(expectedType)) {
                let error = "Report generation failed ("+response.status+").";
                if (type.includes("application/json")) error = (await response.json()).error || error;
                throw new Error(error);
            }
            const name = response.headers.get("content-disposition")?.match(/filename="([^"]+)"/i)?.[1]
                      || "Source_QC_Report."+(multiple?"zip":format);
            const url = URL.createObjectURL(await response.blob());
            const link = document.createElement("a");
            link.href=url; link.download=name; document.body.append(link); link.click(); link.remove();
            setTimeout(()=>URL.revokeObjectURL(url),60000);
            status.textContent = multiple ? ids.length+" separate reports downloaded in ZIP." : "Report generated.";
        } catch (error) {
            status.classList.add("text-danger");
            status.textContent = error.message || String(error);
        } finally {
            busy=false;button.innerHTML=original;refresh();
        }
    });
    refresh();
}
