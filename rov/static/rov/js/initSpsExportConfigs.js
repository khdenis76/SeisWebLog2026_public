// Named, project-local receiver SPS export settings. No export logic is changed.
const FIELDS = [
    "export_header", "use_seq", "use_line_fn", "use_line_seq",
    "seq", "pcode", "rov_export", "xy_unit", "z_unit",
    "timestamp_source", "sps_day_mode", "sps_start_year", "tide_scope", "tide_time_source",
    "sps_ver", "how_exp", "sps_point_depth_mode", "sps_point_depth",
];
const FIELD_SET = new Set(FIELDS);
const MAX_BYTES = 256 * 1024;

export function initSpsExportConfigs(modal, form, getCSRFToken) {
    const box = modal.querySelector("#sps-config-manager");
    if (!box || box.dataset.initialized === "1") return;
    box.dataset.initialized = "1";
    const $ = (id) => box.querySelector("#sps-config-" + id);
    const select = $("select"), name = $("name"), refresh = $("refresh");
    const save = $("save"), update = $("update"), remove = $("delete");
    const download = $("download"), upload = $("import"), file = $("file"), status = $("status");
    const url = box.dataset.url;
    let documentData = null, projectId = null, canEdit = false, busy = false, applying = false;
    let selectedId = "";

    function setStatus(message, error = false) {
        status.textContent = message;
        status.classList.toggle("text-danger", error);
    }

    function controls(key) {
        return Array.from(form.querySelectorAll('[name="' + key + '"]'));
    }

    function getValue(list) {
        if (list[0].type === "checkbox") return list[0].checked;
        if (list[0].type === "radio") return list.find(el => el.checked)?.value ?? "";
        return list[0].value;
    }

    function capture() {
        const settings = {};
        for (const key of FIELDS) {
            const list = controls(key);
            if (list.length) {
                let value = getValue(list);
                if (key === "sps_point_depth" && list[0].disabled && value === "") value = "0.0";
                settings[key] = value;
            }
        }
        return settings;
    }

    const defaults = capture();

    function current() {
        return documentData?.configs.find(c => c.id === selectedId);
    }

    function setDisabled() {
        const ready = !busy && !!documentData;
        select.disabled = !ready;
        refresh.disabled = busy;
        name.disabled = !ready || !canEdit;
        save.disabled = !ready || !canEdit;
        update.disabled = !ready || !canEdit || !current();
        remove.disabled = !ready || !canEdit || !current();
        download.disabled = !ready;
        upload.disabled = !ready || !canEdit;
    }

    function render() {
        select.replaceChildren(new Option("Manual settings", ""));
        for (const config of documentData?.configs || []) {
            select.add(new Option(config.name, config.id));
        }
        if (!current()) selectedId = "";
        select.value = selectedId;
        setDisabled();
    }

    function applyConfig(config) {
        const settings = config.settings;
        // Preflight everything before changing the form. Reject presets from
        // a newer installation if their saved fields/options do not exist.
        for (const key of Object.keys(settings)) {
            if (!FIELD_SET.has(key) || !controls(key).length) {
                throw new Error("This installation does not support the saved option: " + key + ".");
            }
        }
        const values = {...defaults, ...settings};
        // SWL_SPS_DAY_NUMBERING_V1: old presets used blank year for calendar mode.
        // Preserve that convention; an explicit saved mode always wins.
        if (!Object.prototype.hasOwnProperty.call(settings, "sps_day_mode") &&
            Object.prototype.hasOwnProperty.call(settings, "sps_start_year")) {
            values.sps_day_mode = settings.sps_start_year ? "continuous" : "calendar";
        }
        for (const [key, value] of Object.entries(values)) {
            const list = controls(key);
            if (!list.length) continue;
            if (list[0].type === "radio" && !list.some(el => el.value === value)) {
                throw new Error("Saved option is not available: " + key + ".");
            }
            if (list[0].tagName === "SELECT" && !Array.from(list[0].options).some(el => el.value === value)) {
                throw new Error("Saved option is not available: " + key + ".");
            }
            if (list[0].type === "checkbox" && typeof value !== "boolean") {
                throw new Error("Invalid checkbox value: " + key + ".");
            }
        }

        applying = true;
        try {
            // Set every field first, then dispatch events so the existing
            // SPS 2.1 and tide-dependent controls see a consistent form.
            const events = [];
            for (const [key, value] of Object.entries(values)) {
                const list = controls(key);
                if (!list.length) continue;
                if (list[0].type === "radio") {
                    list.forEach(el => { el.checked = el.value === value; });
                    const checked = list.find(el => el.checked);
                    if (checked) events.push(checked);
                } else if (list[0].type === "checkbox") {
                    list[0].checked = value;
                    events.push(list[0]);
                } else {
                    list[0].value = value;
                    events.push(list[0]);
                }
            }
            // A preset is not proof raw depth has not already been corrected.
            const confirmation = form.querySelector('[name="tide_confirm"]');
            if (confirmation) confirmation.checked = false;
            events.forEach(el => el.dispatchEvent(new Event("change", {bubbles: true})));
            if (confirmation) confirmation.checked = false;
        } finally {
            applying = false;
        }
        const missing = Object.keys(defaults).filter(key => !(key in settings));
        return missing.length ? " Older preset: missing options reset to form defaults." : "";
    }

    async function request(body = null) {
        const options = {credentials: "same-origin", cache: "no-store"};
        if (body) {
            options.method = "POST";
            options.headers = {"Content-Type": "application/json", "X-CSRFToken": getCSRFToken(),
                               "X-Requested-With": "XMLHttpRequest"};
            options.body = JSON.stringify(body);
        }
        const response = await fetch(url, options);
        let data;
        try { data = await response.json(); }
        catch (_) { throw new Error("Configuration service unavailable. Refresh the page or sign in again."); }
        if (!response.ok || !data.ok) {
            const error = new Error(data.message || "Configuration request failed.");
            error.status = response.status;
            throw error;
        }
        return data;
    }

    function accept(data, id = selectedId) {
        if (projectId !== null && projectId !== data.project_id) {
            id = "";
            name.value = "";
        }
        documentData = data.document;
        projectId = data.project_id;
        canEdit = data.can_edit;
        selectedId = id || "";
        render();
    }

    async function load(message = null) {
        if (busy) return;
        busy = true;
        setDisabled();
        try {
            const before = projectId;
            const data = await request();
            accept(data);
            const selection = current();
            if (!selection && selectedId === "") name.value = "";
            const count = documentData.configs.length;
            const changedProject = before !== null && before !== projectId;
            setStatus(message || (changedProject
                ? "Active project changed. Choose a configuration or review manual settings before export."
                : count ? count + " saved configuration(s). Select one to apply."
                        : "No configurations saved. Set your export options and click Save new."));
        } catch (err) {
            documentData = null;
            canEdit = false;
            selectedId = "";
            render();
            setStatus(err.message, true);
        } finally {
            busy = false;
            setDisabled();
        }
    }

    async function mutate(action, payload = {}) {
        if (!documentData || !canEdit || busy) return;
        busy = true;
        setDisabled();
        try {
            const body = {action, ...payload, revision: documentData.revision, project_id: projectId};
            const data = await request(body);
            const id = action === "import" ? selectedId : data.selected_id;
            accept(data, id);
            if (action !== "import") name.value = current()?.name || "";
            setStatus(data.message);
        } catch (err) {
            if (err.status === 409) {
                documentData = null;
                canEdit = false;
                selectedId = "";
                render();
                setStatus(err.message + " Click Refresh before retrying.", true);
            } else setStatus(err.message, true);
        } finally {
            busy = false;
            setDisabled();
        }
    }

    select.addEventListener("change", () => {
        const previous = selectedId;
        if (!select.value) {
            selectedId = "";
            name.value = "";
            setDisabled();
            setStatus("Manual settings retained. Adjust options or save as a new configuration.");
            return;
        }
        const chosen = documentData?.configs.find(c => c.id === select.value);
        if (!chosen) return;
        try {
            const note = applyConfig(chosen);
            selectedId = chosen.id;
            name.value = chosen.name;
            setDisabled();
            setStatus("Applied " + chosen.name + "." + note +
                (controls("tide_scope").length && getValue(controls("tide_scope")) !== "none"
                    ? " Confirm tide correction again before export." : ""));
        } catch (err) {
            select.value = previous;
            setStatus(err.message, true);
        }
    });

    function changed(event) {
        if (!applying && current() && FIELD_SET.has(event.target.name)) {
            setStatus("Settings modified. Update this configuration or save as new.");
        }
    }
    form.addEventListener("change", changed);
    form.addEventListener("input", changed);

    function nameValue() {
        const value = name.value.trim();
        if (!value) {
            name.focus();
            setStatus("Enter a configuration name.", true);
            return null;
        }
        return value;
    }

    save.addEventListener("click", () => {
        const value = nameValue();
        if (value) mutate("create", {name: value, settings: capture()});
    });
    name.addEventListener("keydown", event => {
        if (event.key === "Enter") { event.preventDefault(); if (!save.disabled) save.click(); }
    });
    update.addEventListener("click", () => {
        const config = current(), value = nameValue();
        if (config && value && window.confirm('Replace saved settings for "' + config.name + '"?')) {
            mutate("update", {id: config.id, name: value, settings: capture()});
        }
    });
    remove.addEventListener("click", () => {
        const config = current();
        if (config && window.confirm('Delete configuration "' + config.name + '"?')) {
            mutate("delete", {id: config.id});
        }
    });
    refresh.addEventListener("click", () => load());
    download.addEventListener("click", () => {
        if (!documentData) return;
        const blob = new Blob([JSON.stringify(documentData, null, 2) + "\n"], {type: "application/json"});
        const uri = URL.createObjectURL(blob);
        const link = document.createElement("a");
        link.href = uri;
        link.download = "sps_export_configs.json";
        document.body.appendChild(link);
        link.click();
        link.remove();
        setTimeout(() => URL.revokeObjectURL(uri), 1000);
    });
    upload.addEventListener("click", () => file.click());
    file.addEventListener("change", async () => {
        const selected = file.files?.[0];
        file.value = "";
        if (!selected || !documentData || !canEdit || busy) return;
        try {
            if (selected.size > MAX_BYTES) throw new Error("JSON file exceeds 256 KB.");
            const imported = JSON.parse(await selected.text());
            if (!window.confirm("Import configurations? Existing names will be skipped, not replaced.")) return;
            await mutate("import", {document: imported});
        } catch (err) {
            setStatus(err.message || "Invalid configuration file.", true);
        }
    });
    modal.addEventListener("show.bs.modal", () => load());
    setDisabled();
}
