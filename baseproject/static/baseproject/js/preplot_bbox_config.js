import {initBBoxConfigDatalist} from "../../rov/js/bboxConfigPick.js";
import {initBBCsvHeaderFetch} from "../../rov/js/initBBCSVHeader.js";
import {initBBoxConfigSave} from "../../rov/js/initSaveBboxConfigBtn.js";

const tab = document.getElementById("pills-bbox-config-tab");
const host = document.getElementById("preplot-bbox-config-host");
if (tab && host) {
  let loaded = false, loading = false;
  const status = host.querySelector("[data-bbox-load-status]");
  const retry = host.querySelector("[data-bbox-retry]");
  const content = host.querySelector("[data-bbox-editor]");
  async function loadEditor() {
    if (loaded || loading) return;
    loading = true;
    retry.hidden = true;
    status.hidden = false;
    status.className = "text-muted small";
    status.textContent = "Loading Black Box configuration…";
    try {
      const response = await fetch(host.dataset.editorUrl, {
        credentials: "same-origin", cache: "no-store",
        headers: {"Accept": "application/json"}
      });
      const data = await response.json();
      if (!response.ok || !data.ok || typeof data.html !== "string")
        throw new Error(data.error || "Unable to open Black Box configuration.");
      content.innerHTML = data.html;
      const form = content.querySelector("#bbox-config-form");
      if (!form || !form.querySelector(".bbox-config-selector"))
        throw new Error("Black Box mapping fields are unavailable in the active project.");
      initBBoxConfigDatalist();
      initBBCsvHeaderFetch();
      initBBoxConfigSave();
      form.addEventListener("submit", event => {
        event.preventDefault();
        const save = content.querySelector("#btnSaveBBoxCfg");
        if (save && !save.disabled) save.click();
      });
      status.hidden = true;
      loaded = true;
    } catch (error) {
      content.replaceChildren();
      status.className = "alert alert-danger";
      status.textContent = error.message || "Unable to load Black Box configuration.";
      retry.hidden = false;
    } finally { loading = false; }
  }
  tab.addEventListener("shown.bs.tab", loadEditor);
  retry.addEventListener("click", loadEditor);
  if (tab.classList.contains("active")) loadEditor();
}
