import { getCSRFToken } from "../../baseproject/js/csrf.js";
import { showToast } from "./toast.js";
import { showConfirmModal } from "./confirmModal.js";

function buildUrlFromTemplate(templateUrl, id) {
  return templateUrl.replace(/\/0\/?$/, `/${id}/`);
}

function downloadJson(filename, obj) {
  const blob = new Blob([JSON.stringify(obj, null, 2)], {
    type: "application/json",
  });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

function normalizeKey(s) {
  return String(s ?? "")
    .replace(/\u00A0/g, " ")
    .replace(/\r/g, "")
    .replace(/\s+/g, " ")
    .trim();
}

function ensureSelectedOption(selectEl, value) {
  if (!selectEl) return;

  const v = String(value ?? "");

  if (!selectEl.querySelector('option[value=""]')) {
    const opt0 = document.createElement("option");
    opt0.value = "";
    opt0.textContent = "— Select column —";
    selectEl.appendChild(opt0);
  }

  if (!v) {
    selectEl.value = "";
    return;
  }

  const has = Array.from(selectEl.options).some(
    (o) => o.value === v
  );

  if (!has) {
    const opt = document.createElement("option");
    opt.value = v;
    opt.textContent = v;
    selectEl.appendChild(opt);
  }

  const found = Array.from(selectEl.options).find(
    (o) => o.value === v
  );
  selectEl.value = found ? found.value : v;
}

function applyMappingToSelectors(mapping = null) {
  const map = mapping || window.__bboxCurrentMapping || {};
  const fields = new Map(Object.entries(map).map(([k, v]) => [k.toLowerCase(), v]));
  document.querySelectorAll(".bbox-config-selector").forEach((sel) => {
    const field = sel.dataset.fieldname;
    if (!field) return;
    // Clear unmapped fields so switching configurations cannot retain old assignments.
    const key = field.toLowerCase();
    if (fields.has(key)) ensureSelectedOption(sel, fields.get(key) ?? "");
    else if (mapping !== null) ensureSelectedOption(sel, "");
  });
}

function setAlert(msgWrap, msgEl, type, text) {
  if (msgWrap && msgEl) {
    msgWrap.classList.remove("d-none");
    msgEl.className = `alert mb-0 alert-${type}`;
    msgEl.textContent = text;
    return;
  }

  const csvErr = (document.getElementById("bbox-config-error") || document.getElementById("bbox-config-modal")?.querySelector("#csvErr"));
  if (csvErr) {
    csvErr.className = `alert alert-${type} mt-3`;
    csvErr.textContent = text;
    csvErr.classList.remove("d-none");
  }
}

function clearAlert(msgWrap) {
  if (msgWrap) msgWrap.classList.add("d-none");

  const csvErr = (document.getElementById("bbox-config-error") || document.getElementById("bbox-config-modal")?.querySelector("#csvErr"));
  if (csvErr) {
    csvErr.textContent = "";
    csvErr.classList.add("d-none");
  }
}

function setSelectorsOptions(optionsHtml) {
  document.querySelectorAll(".bbox-config-selector").forEach((sel) => {
    const currentValue = sel.value || "";
    sel.innerHTML = optionsHtml;

    if (!sel.querySelector('option[value=""]')) {
      const opt0 = document.createElement("option");
      opt0.value = "";
      opt0.textContent = "— Select column —";
      sel.insertBefore(opt0, sel.firstChild);
    }

    if (currentValue) {
      ensureSelectedOption(sel, currentValue);
    }
  });
}

function collectMappingFromUI() {
  const mapping = {};
  document.querySelectorAll(".bbox-config-selector").forEach((sel) => {
    const field = sel.dataset.fieldname;
    if (!field) return;
    mapping[field] = sel.value || "";
  });
  return mapping;
}

window.__bboxCurrentMapping = {};
window.__bboxApplyMappingToSelectors = applyMappingToSelectors;
window.__bboxCollectMappingFromUI = collectMappingFromUI;
window.__bboxSetSelectorsOptions = setSelectorsOptions;

export function initBBoxConfigDatalist() {
  const nameInput = document.getElementById("bbox-layer-name") || document.getElementById("bbox-config-modal")?.querySelector("#layer-name");
  const datalist = document.getElementById("bbox-config-names");
  if (!nameInput || !datalist) return;
  if (nameInput.dataset.bboxJsonBound === "1") return;
  nameInput.dataset.bboxJsonBound = "1";

  const listUrl = nameInput.dataset.configsUrl;
  const detailTpl = nameInput.dataset.configDetailUrlTemplate;
  const deleteTpl = nameInput.dataset.configDeleteUrlTemplate;
  const importUrl = nameInput.dataset.configImportUrl;
  const exportAllUrl = nameInput.dataset.configExportAllUrl;

  if (!listUrl || !detailTpl) return;

  const msgWrap = document.getElementById("bbox-config-msg-wrap");
  const msgEl = document.getElementById("bbox-config-msg");

  const vesselEl = document.getElementById("vessel-name");
  const rov1El = document.getElementById("rov1-name");
  const rov2El = document.getElementById("rov2-name");
  const gnss1El = document.getElementById("gnss1-name");
  const gnss2El = document.getElementById("gnss2-name");
  const mru1El = document.getElementById("mru1-name");
  const mru2El = document.getElementById("mru2-name");
  const mru3El = document.getElementById("mru3-name");
  const dep1El = document.getElementById("Depth1-name");
  const dep2El = document.getElementById("Depth2-name");
  const fileInput = document.getElementById("bbox-file-input");

  const btnClear = document.getElementById("btnClearBBoxForm");
  const btnDelete = document.getElementById("btnDeleteBBoxCfg");
  const btnExport = document.getElementById("btnExportBBoxCfgJson");
  const btnImport = document.getElementById("btnImportBBoxCfgJson");
  const jsonInput = document.getElementById("bbox-json-input");

  let configsCache = [];
  let currentConfigId = null;

  function setIfExists(el, v) {
    if (el) el.value = v || "";
  }

  function setDeleteState() {
    if (btnDelete) btnDelete.disabled = !currentConfigId;
  }

  function clearForm() {
    clearAlert(msgWrap);

    [nameInput, vesselEl, rov1El, rov2El, gnss1El, gnss2El, mru1El, mru2El, mru3El, dep1El, dep2El].forEach((el) => {
      if (el) el.value = "";
    });

    if (fileInput) fileInput.value = "";

    document.querySelectorAll(".bbox-config-selector").forEach((sel) => {
      sel.value = "";
    });

    window.__bboxCurrentMapping = {};
    currentConfigId = null;
    setDeleteState();
  }

  async function loadConfigs() {
    const res = await fetch(listUrl, { method: "GET" });
    const data = await res.json().catch(() => ({}));

    if (!res.ok || !data.ok) {
      throw new Error(data.error || "Failed to load configs");
    }

    configsCache = Array.isArray(data.configs) ? data.configs : [];

    datalist.replaceChildren(...configsCache.map((c) => {
      const opt = document.createElement("option");
      opt.value = c.name;
      opt.textContent = c.is_default ? `${c.name} (default)` : c.name;
      return opt;
    }));
    const uploadSelect = document.getElementById("bblog-config-select");
    if (uploadSelect) {
      const previous = uploadSelect.value;
      uploadSelect.replaceChildren(...configsCache.map((c) => {
        const opt = document.createElement("option");
        opt.value = String(c.id);
        opt.textContent = c.is_default ? `⭐ ${c.name}` : c.name;
        return opt;
      }));
      const chosen = configsCache.find(c => String(c.id) === previous)
        || configsCache.find(c => c.is_default) || configsCache[0];
      if (chosen) uploadSelect.value = String(chosen.id);
    }
  }

  async function fetchDetailById(id) {
    const url = buildUrlFromTemplate(detailTpl, id);
    const res = await fetch(url, { method: "GET" });
    const data = await res.json().catch(() => ({}));

    if (!res.ok || !data.ok) {
      throw new Error(data.error || "Failed to load config detail");
    }

    return data;
  }

  function applyConfigToUI(configObj, mappingObj) {
    const c = configObj || {};

    setIfExists(nameInput, c.name);
    setIfExists(vesselEl, c.vessel_name || c.Vessel_name);
    setIfExists(rov1El, c.rov1_name);
    setIfExists(rov2El, c.rov2_name);
    setIfExists(gnss1El, c.gnss1_name);
    setIfExists(gnss2El, c.gnss2_name);
    setIfExists(mru1El, c.mru1_name);
    setIfExists(mru2El, c.mru2_name);
    setIfExists(mru3El, c.mru3_name);
    setIfExists(dep1El, c.depth1_name || c.Depth1_name);
    setIfExists(dep2El, c.depth2_name || c.Depth2_name);

    window.__bboxCurrentMapping = mappingObj || {};
    applyMappingToSelectors(window.__bboxCurrentMapping);
  }

  async function loadAndApplyConfigByName(name) {
    clearAlert(msgWrap);

    const cfg = configsCache.find(
      (c) => (c.name || "").toLowerCase() === (name || "").toLowerCase()
    );

    if (!cfg) {
      currentConfigId = null;
      window.__bboxCurrentMapping = {};
      setDeleteState();
      return;
    }

    currentConfigId = cfg.id;
    setDeleteState();

    const data = await fetchDetailById(cfg.id);
    applyConfigToUI(data.config, data.mapping);
  }

  async function deleteCurrentConfig() {
    if (!currentConfigId || !deleteTpl) return;

    const cfg = configsCache.find((c) => c.id === currentConfigId);
    const cfgName = cfg?.name || nameInput.value || `ID ${currentConfigId}`;

    if (!window.confirm(`Delete BBox config "${cfgName}"?\nThis cannot be undone.`)) {
      return;
    }

    const url = buildUrlFromTemplate(deleteTpl, currentConfigId);

    const res = await fetch(url, {
      method: "POST",
      headers: {
        "X-CSRFToken": getCSRFToken(),
        "Content-Type": "application/json",
      },
      body: JSON.stringify({}),
    });

    const data = await res.json().catch(() => ({}));

    if (!res.ok || !data.ok) {
      const msg = data.error || `Delete failed (${res.status})`;
      setAlert(msgWrap, msgEl, "danger", msg);
      showToast({ title: "Delete BBox config", message: msg, type: "danger" });
      return;
    }

    await loadConfigs();
    clearForm();
    setAlert(msgWrap, msgEl, "success", "Configuration deleted.");
    showToast({ title: "Delete BBox config", message: "Configuration deleted.", type: "success" });
  }

  async function exportAllConfigsJson() {
    if (!exportAllUrl) return;

    const res = await fetch(exportAllUrl, { method: "GET" });
    const data = await res.json().catch(() => ({}));

    if (!res.ok || !data.ok) {
      setAlert(
        msgWrap,
        msgEl,
        "danger",
        data.error || `Export failed (${res.status})`
      );
      return;
    }

    const fnDate = new Date().toISOString().slice(0, 10);
    if (!Array.isArray(data.BBox_Configs_List) || !Array.isArray(data.BBox_Config)) {
      throw new Error("Server did not return configuration data. Apply the BlackBox JSON server fix.");
    }
    downloadJson(`BBox_Configs_${fnDate}.json`, {
      BBox_Configs_List: data.BBox_Configs_List,
      BBox_Config: data.BBox_Config,
    });
    setAlert(msgWrap, msgEl, "success", "Exported all configs to JSON.");
  }

  async function importJsonFile(file) {
    clearAlert(msgWrap);
    if (!file) return;
    if (!importUrl) throw new Error("Import URL is not configured.");
    let obj;
    try {
      obj = JSON.parse((await file.text()).replace(/^\uFEFF/, ""));
    } catch {
      throw new Error("Invalid JSON file.");
    }
    if (!obj || typeof obj !== "object" || Array.isArray(obj)) {
      throw new Error("Expected a BlackBox configuration JSON object.");
    }
    // Send original data so names and mappings remain unmodified and validation is server-side.
    const full = Array.isArray(obj.BBox_Configs_List) && Array.isArray(obj.BBox_Config);
    if (!full && !(obj.config || obj.Config)) {
      throw new Error("No configuration data found. Old export files containing only counts cannot be imported. Use bbox_configs.json from the project export folder.");
    }
    const res = await fetch(importUrl, {
      method: "POST",
      headers: {"X-CSRFToken": getCSRFToken(), "Content-Type": "application/json"},
      body: JSON.stringify(obj),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok || !data.ok) {
      throw new Error(data.error || `Import failed (${res.status})`);
    }
    await loadConfigs();
    const id = data.config_id ?? data.imported_config_ids?.[0];
    if (id != null) {
      const detail = await fetchDetailById(id);
      currentConfigId = id;
      applyConfigToUI(detail.config, detail.mapping);
      setDeleteState();
    } else {
      clearForm();
    }
    setAlert(msgWrap, msgEl, "success", full
      ? `Imported ${data.imported_parents || 0} configs and ${data.imported_children || 0} fields. Select any imported configuration in Config Name.`
      : "Imported config from JSON.");
  }

  const modal = document.getElementById("bbox-config-modal");
  // SWL PREPLOT BBOX CONFIG V1 — refresh the list after successful save.
  modal?.addEventListener("swl:bbox-config-saved", (event) => {
    const savedName = event.detail?.name || nameInput.value;
    const message = event.detail?.message || "Black Box configuration saved.";
    loadConfigs().then(() => {
      const saved = configsCache.find(c => c.name === savedName);
      if (nameInput.value === savedName) {
        currentConfigId = saved?.id ?? null;
        setDeleteState();
        window.__bboxCurrentMapping = collectMappingFromUI();
      }
      setAlert(msgWrap, msgEl, "success", message);
    }).catch(error => {
      setAlert(msgWrap, msgEl, "warning", message + " List refresh failed: " + error.message);
    });
  });

  modal?.addEventListener("show.bs.modal", () => {
    loadConfigs().catch(e => setAlert(msgWrap, msgEl, "danger", e.message));
  });

  nameInput.addEventListener("change", () => {
    loadAndApplyConfigByName(nameInput.value).catch((e) => {
      console.error(e);
      setAlert(msgWrap, msgEl, "danger", e.message || "Failed to load config.");
    });
  });

  if (btnClear) {
    btnClear.addEventListener("click", clearForm);
  }

  if (btnDelete) {
    btnDelete.addEventListener("click", () => {
      deleteCurrentConfig().catch((e) => {
        console.error(e);
        setAlert(msgWrap, msgEl, "danger", e.message || "Delete failed.");
      });
    });
  }

  if (btnExport) {
    btnExport.addEventListener("click", () => {
      exportAllConfigsJson().catch((e) => {
        console.error(e);
        setAlert(msgWrap, msgEl, "danger", e.message || "Export failed.");
      });
    });
  }

  if (btnImport && jsonInput) {
    btnImport.addEventListener("click", () => {
      jsonInput.value = "";
      jsonInput.click();
    });

    jsonInput.addEventListener("change", () => {
      const file = jsonInput.files?.[0];
      importJsonFile(file).catch((e) => {
        console.error(e);
        setAlert(msgWrap, msgEl, "danger", e.message || "Import failed.");
      });
    });
  }

  loadConfigs()
    .then(() => {
      if (nameInput.value) {
        return loadAndApplyConfigByName(nameInput.value);
      }
    })
    .catch((e) => {
      console.error(e);
      setAlert(
        msgWrap,
        msgEl,
        "danger",
        e.message || "Failed to initialize BBox configs."
      );
    })
    .finally(() => {
      setDeleteState();
    });
}
// SWL_BBOX_JSON_FIX_v1
