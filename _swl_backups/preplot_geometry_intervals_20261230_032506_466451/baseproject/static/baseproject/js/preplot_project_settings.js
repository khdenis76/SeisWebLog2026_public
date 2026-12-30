/* Lazy-load the existing project settings URL only when its tab is opened. */
const tab = document.getElementById("pills-project-settings-tab");
const host = document.getElementById("swl-project-settings-host");
if (tab && host && !host.dataset.bound) {
  host.dataset.bound = "1";
  const loadStatus = host.querySelector("[data-settings-status]");
  const content = host.querySelector("[data-settings-content]");
  const reload = host.querySelector("[data-settings-reload]");
  const params = new URLSearchParams(location.search);
  const allowedSections = new Set(["main","geometry","qc","folders"]);
  let selectedSection = allowedSections.has(params.get("section")) ? params.get("section") : "main";
  let loaded = false, loading = false, saving = false, dirty = false, uncertain = false;
  let form = null, initial = "", feedback = null, save = null, discard = null;

  function formSnapshot() {
    if (!form) return "";
    return JSON.stringify(Array.from(new FormData(form)).filter(([key]) =>
      !["csrfmiddlewaretoken","swl_project_id","swl_revision","swl_section"].includes(key)
    ));
  }
  function report(el, message, variant = "") {
    el.textContent = message;
    el.dataset.variant = variant;
    el.hidden = !message;
  }
  function syncButtons() {
    if (form) dirty = formSnapshot() !== initial;
    reload.disabled = saving || loading;
    if (save) save.disabled = !dirty || saving || loading || uncertain;
    if (discard) discard.disabled = !dirty || saving || loading;
  }
  function refreshDirty() {
    syncButtons();
    if (!saving && !uncertain) report(feedback, dirty ? "Unsaved changes." : "No unsaved changes.");
  }
  function showSection(section) {
    if (!allowedSections.has(section)) section = "main";
    const target = content.querySelector('[data-section="' + section + '"]');
    if (target) {
      selectedSection = section;
      bootstrap.Tab.getOrCreateInstance(target).show();
      if (form) form.elements.namedItem("swl_section").value = section;
    }
  }
  function lockFields(locked) {
    if (!form) return;
    for (const el of form.querySelectorAll('input:not([type="hidden"]),select,textarea')) {
      el.disabled = locked;
    }
  }
  function checkForm() {
    const invalid = Array.from(form.elements).find(el => el.willValidate && !el.validity.valid);
    if (!invalid) return true;
    const pane = invalid.closest(".tab-pane");
    const section = pane?.id?.replace("swl-settings-", "");
    if (allowedSections.has(section)) showSection(section);
    // Let Bootstrap finish activating the pane before focusing the control.
    setTimeout(() => invalid.reportValidity(), 180);
    report(feedback, "Check the highlighted field before saving.", "error");
    return false;
  }

  async function submitSettings(event) {
    event.preventDefault();
    if (saving || loading || uncertain || !dirty || !checkForm()) return;
    form.elements.namedItem("swl_section").value = selectedSection;
    const payload = new FormData(form);
    saving = true;
    syncButtons();
    lockFields(true);
    report(feedback, "Saving project settings…");
    let committed = false;
    let replied = false;
    try {
      const response = await fetch(form.action, {
        method:"POST", credentials:"same-origin", cache:"no-store",
        headers:{"Accept":"application/json","X-Requested-With":"XMLHttpRequest"},
        body:payload,
      });
      const data = await response.json();
      if (typeof data.ok !== "boolean") throw new Error("Unexpected server response.");
      replied = true;
      if (!response.ok || !data.ok) {
        if (response.status === 409 || response.status >= 500) uncertain = true;
        throw new Error(data.error || "Could not save project settings.");
      }
      committed = true;
      dirty = false;
      uncertain = false;
      report(feedback, "Project settings saved. Refreshing the workspace…", "success");
      const destination = new URL(data.redirect, location.origin);
      if (destination.origin !== location.origin || destination.searchParams.get("tab") !== "project-settings")
        throw new Error("Unexpected workspace redirect.");
      // Refresh map, geometry and other dependent controls using persisted values.
      location.assign(destination.href);
    } catch (error) {
      if (committed) {
        uncertain = true;
        report(feedback, "Settings were saved. Reload the workspace to display the latest values.", "success");
      } else if (!replied) {
        uncertain = true;
        report(feedback, "Could not confirm whether settings were saved. Reload settings and verify the values before trying again.", "error");
      } else {
        report(feedback, error.message || "Could not save project settings.", "error");
      }
    } finally {
      if (!committed) {
        saving = false;
        lockFields(false);
        syncButtons();
      } else {
        // Keep inputs locked until the page reloads; permit a manual refresh if navigation fails.
        saving = false;
        lockFields(false);
        initial = formSnapshot();
        dirty = false;
        uncertain = true;
        syncButtons();
      }
    }
  }

  async function loadEditor(force = false) {
    if (loading || saving || (loaded && !force)) return;
    if (force && dirty && !window.confirm("Discard unsaved changes and reload the current project settings?")) return;
    loading = true;
    syncButtons();
    report(loadStatus, "Loading project settings…");
    try {
      const url = new URL(host.dataset.settingsUrl, location.origin);
      url.searchParams.set("embedded","1");
      url.searchParams.set("project_id",host.dataset.projectId);
      const response = await fetch(url, {
        credentials:"same-origin", cache:"no-store", headers:{"Accept":"application/json"}
      });
      const data = await response.json();
      if (!response.ok || !data.ok || typeof data.html !== "string" || String(data.project_id) !== host.dataset.projectId)
        throw new Error(data.error || "Could not load the current project settings.");
      // Validate the fragment before replacing a previously loaded form.
      const template = document.createElement("template");
      template.innerHTML = data.html;
      const next = template.content.querySelector("#swl-project-settings-form");
      if (!next || !next.elements.namedItem("swl_revision") || next.elements.namedItem("swl_project_id")?.value !== host.dataset.projectId ||
          !next.querySelector("[data-settings-feedback]") || !next.querySelector("[data-settings-save]") || !next.querySelector("[data-settings-discard]"))
        throw new Error("Invalid project settings form. Reload the workspace.");
      content.replaceChildren(template.content);
      form = content.querySelector("#swl-project-settings-form");
      feedback = form.querySelector("[data-settings-feedback]");
      save = form.querySelector("[data-settings-save]");
      discard = form.querySelector("[data-settings-discard]");
      if (!feedback || !save || !discard) throw new Error("Incomplete settings form.");
      initial = formSnapshot();
      dirty = false;
      uncertain = false;
      loaded = true;
      showSection(selectedSection);
      content.querySelectorAll("[data-section]").forEach(button => {
        button.addEventListener("shown.bs.tab", () => {
          selectedSection = button.dataset.section;
          form.elements.namedItem("swl_section").value = selectedSection;
        });
      });
      form.addEventListener("input", refreshDirty);
      form.addEventListener("change", refreshDirty);
      form.addEventListener("submit", submitSettings);
      discard.addEventListener("click", () => {
        if (!dirty || saving || loading) return;
        if (window.confirm("Discard unsaved changes?")) {
          form.reset();
          form.elements.namedItem("swl_section").value = selectedSection;
          refreshDirty();
        }
      });
      report(loadStatus, "");
      if (params.get("saved") === "1") {
        report(feedback, "Project settings saved.", "success");
        params.delete("saved");
        const url = new URL(location.href);
        url.searchParams.delete("saved");
        history.replaceState(history.state, "", url);
      } else {
        report(feedback, "No unsaved changes.");
      }
    } catch (error) {
      report(loadStatus, error.message || "Unable to load project settings.", "error");
      // A failed reload does not replace a valid existing form.
      if (!form) loaded = false;
    } finally {
      loading = false;
      syncButtons();
    }
  }
  window.addEventListener("beforeunload", event => {
    if (dirty && !saving) { event.preventDefault(); event.returnValue = ""; }
  });
  tab.addEventListener("shown.bs.tab", () => loadEditor());
  reload.addEventListener("click", () => loadEditor(true));
  if (params.get("tab") === "project-settings") {
    bootstrap.Tab.getOrCreateInstance(tab).show();
    loadEditor();
  } else if (tab.classList.contains("active")) {
    loadEditor();
  }
}
