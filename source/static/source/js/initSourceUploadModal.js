import { getCSRFToken } from "../../baseproject/js/csrf.js";

function setRequired(el, on) {
  if (!el) return;
  if (on) el.setAttribute("required", "required");
  else el.removeAttribute("required");
}

function showUploadMsg(text, kind = "success") {
  const wrap = document.getElementById("source-upload-msg-wrap");
  const box = document.getElementById("source-upload-msg");
  if (!wrap || !box) return;

  wrap.classList.remove("d-none");
  box.className = `alert mb-0 alert-${kind}`;
  box.textContent = text;
}

function clearUploadMsg() {
  const wrap = document.getElementById("source-upload-msg-wrap");
  const box = document.getElementById("source-upload-msg");
  if (!wrap || !box) return;

  wrap.classList.add("d-none");
  box.className = "alert mb-0";
  box.textContent = "";
}

function setBusy(form, submitBtn, busy) {
  form.querySelectorAll("input, select, button, textarea").forEach((el) => {
    if (busy) {
      el.dataset.uploadWasDisabled = el.disabled ? "1" : "0";
      el.disabled = true;
    } else {
      el.disabled = el.dataset.uploadWasDisabled === "1";
      delete el.dataset.uploadWasDisabled;
    }
  });

  const modalEl = document.getElementById("sourceUploadModal");
  if (modalEl) {
    modalEl.dataset.uploadBusy = busy ? "1" : "0";

    const closeBtns = modalEl.querySelectorAll(
      '[data-bs-dismiss="modal"], .btn-close'
    );
    closeBtns.forEach((btn) => {
      btn.disabled = !!busy;
    });
  }
}

// Use one Bootstrap modal with a dedicated confirmation view. This avoids
// stacked modal focus traps and preserves all selected files/options on Cancel.
function confirmSourceShotImport(form, mode) {
  const modal = document.getElementById("sourceUploadModal");
  const panel = document.getElementById("source-shot-confirm-panel");
  const title = document.getElementById("source-upload-modal-title-text");
  const heading = document.getElementById("source-shot-confirm-heading");
  const description = document.getElementById("source-shot-confirm-description");
  const fileCount = document.getElementById("source-shot-confirm-file-count");
  const fileList = document.getElementById("source-shot-confirm-files");
  const cancel = document.getElementById("source-shot-confirm-cancel");
  const accept = document.getElementById("source-shot-confirm-accept");
  const dialog = modal?.querySelector(".modal-dialog");
  const close = modal?.querySelector(".modal-header .btn-close");
  if (!modal || !panel || !title || !heading || !description || !fileCount ||
      !fileList || !cancel || !accept || !dialog || !close) {
    showUploadMsg("The SHOT confirmation dialog is unavailable. Reload the page and try again.", "danger");
    return Promise.resolve(false);
  }
  if (form.dataset.shotConfirmPending === "1") return Promise.resolve(false);
  form.dataset.shotConfirmPending = "1";

  const smart = mode === "smart";
  const savedTitle = title.textContent;
  const savedDialogClasses = dialog.className;
  const savedFocus = document.activeElement;
  const closeWasHidden = close.classList.contains("d-none");
  const scrollBody = form.querySelector(".modal-body");
  const scrollTop = scrollBody?.scrollTop || 0;

  title.textContent = "Confirm SHOT import";
  heading.textContent = smart ? "Smart incremental import" : "Replace existing sail lines";
  description.textContent = smart
    ? "New sail lines will be imported and only modified sail lines will be replaced. Unchanged and absent sail lines will be kept."
    : "All existing shots for the sail lines in the selected files will be replaced. Sail lines absent from the files will be kept.";
  const files = [...(document.getElementById("source-files")?.files || [])];
  fileCount.textContent = "Selected " + (files.length === 1 ? "file" : "files") + " (" + files.length + ")";
  fileList.textContent = files.length
    ? files.slice(0, 3).map(file => file.name).join("; ") +
      (files.length > 3 ? "  +" + (files.length - 3) + " more" : "")
    : "No files selected";

  dialog.classList.remove("modal-xl", "modal-lg", "modal-sm");
  dialog.classList.add("modal-dialog-centered");
  close.classList.add("d-none");
  form.classList.add("d-none");
  panel.classList.remove("d-none");
  modal.setAttribute("aria-describedby", "source-shot-confirm-description");

  return new Promise(resolve => {
    let finished = false;
    function finish(answer) {
      if (finished) return;
      finished = true;
      cancel.removeEventListener("click", reject);
      accept.removeEventListener("click", approve);
      modal.removeEventListener("keydown", escape, true);
      modal.removeEventListener("hide.bs.modal", reject);
      panel.classList.add("d-none");
      form.classList.remove("d-none");
      dialog.className = savedDialogClasses;
      title.textContent = savedTitle;
      if (!closeWasHidden) close.classList.remove("d-none");
      modal.removeAttribute("aria-describedby");
      delete form.dataset.shotConfirmPending;
      if (scrollBody) scrollBody.scrollTop = scrollTop;
      if (!answer) savedFocus?.focus?.();
      resolve(answer);
    }
    const reject = () => finish(false);
    const approve = () => finish(true);
    function escape(event) {
      if (event.key === "Escape") {
        event.preventDefault();
        event.stopImmediatePropagation();
        reject();
      }
    }
    cancel.addEventListener("click", reject);
    accept.addEventListener("click", approve);
    modal.addEventListener("keydown", escape, true);
    modal.addEventListener("hide.bs.modal", reject, {once: true});
    cancel.focus();
  });
}

export function initSourceUploadSubmit() {
  const form = document.getElementById("source-upload-form");
  const submitBtn = document.getElementById("source-upload-submit");
  const fileTypeSelect = document.getElementById("source-file-type");

  if (!form || !submitBtn || !fileTypeSelect) return;

  if (form.dataset.uploadBound === "1") return;
  form.dataset.uploadBound = "1";

  form.addEventListener("submit", async function (e) {
    e.preventDefault();
    if (form.dataset.shotConfirmPending === "1" || submitBtn.disabled) return;
    clearUploadMsg();

    if (!form.checkValidity()) {
      form.reportValidity();
      return;
    }

    const fd = new FormData(form);
    const type = (fileTypeSelect.value || "").trim().toUpperCase();
    if (type === "MFA" || type === "MFA_ZIP") {
      const suffix = type === "MFA" ? ".mfa" : ".zip";
      const wrong = [...(document.getElementById("source-files")?.files || [])]
        .find(file => !file.name.toLowerCase().endsWith(suffix));
      if (wrong) {
        showUploadMsg("Incorrect file type: " + wrong.name + ". Select " + suffix + " files.", "danger");
        return;
      }
      // Use only the fields required by the MFA branch on the server.
      for (const key of [...fd.keys()]) {
        if (!["file_type","files","csrfmiddlewaretoken"].includes(key)) fd.delete(key);
      }
    }

    if (type === "SHOT") {
      if (fd.has("shot_smart_import")) {
        fd.delete("shot_use_tail_import");
        fd.delete("shot_delete_missing_lines");
        fd.delete("shot_replace_existing_lines");
        if (!(await confirmSourceShotImport(form, "smart"))) return;
      } else if (fd.has("shot_replace_existing_lines")) {
        fd.delete("shot_use_tail_import");
        fd.delete("shot_delete_missing_lines");
        if (!(await confirmSourceShotImport(form, "replace"))) return;
      }
      fd.delete("source_vessel_id");
      fd.delete("detect_vessel_by_seq");
      fd.delete("seq_number");
      fd.delete("sps_revision_id");
      fd.delete("tier");
      fd.delete("year");
      fd.delete("auto_year_by_jday");
    }

    setBusy(form, submitBtn, true);

    const oldHTML = submitBtn.innerHTML;
    submitBtn.innerHTML =
      '<span class="spinner-border spinner-border-sm me-2"></span>Uploading...';

    try {
      const resp = await fetch(form.action, {
        method: "POST",
        body: fd,
        headers: {
          "X-CSRFToken": getCSRFToken(),
        },
      });

      let data = null;
      try {
        data = await resp.json();
      } catch {
        data = null;
      }

      if (!resp.ok || !data?.ok) {
        throw new Error(data?.error || `Upload failed (HTTP ${resp.status})`);
      }

      if (data.target_tbody && data.tbody_html) {
        const tbody = document.getElementById(data.target_tbody);
        if (tbody) {
          tbody.innerHTML = data.tbody_html;
        }
      } else {
        if (data.file_type === "SHOT" && data.shot_summary) {
          const tbody = document.getElementById("shot-summary-tbody");
          if (tbody) tbody.innerHTML = data.shot_summary;
        }

        if (data.file_type === "SPS" && data.sps_summary) {
          const tbody = document.getElementById("sps-table-tbody");
          if (tbody) tbody.innerHTML = data.sps_summary;
        }
      }

      if (data.file_type === "SHOT" && typeof data.st_file_name !== "undefined") {
        const fileNameEl = document.getElementById("shot-table-file-name");
        if (fileNameEl) {
          fileNameEl.textContent = `Last uploaded ST: ${data.st_file_name || "—"}`;
        }
      }

      if (type === "MFA" || type === "MFA_ZIP") {
        const imported = Number(data.imported_count || 0);
        const failures = (data.failed || []).map(item => item.file_name + ": " + item.error);
        showUploadMsg("Imported " + imported + " MFA file(s)." +
          (failures.length ? " Failed: " + failures.join("; ") : ""),
          failures.length ? "warning" : "success");
        const selectAll = document.getElementById("mfa-select-all");
        if (selectAll) {
          selectAll.checked = false;
          selectAll.dispatchEvent(new Event("change", {bubbles:true}));
        }
      } else if (type === "SHOT") {
        const inserted = Number(data.rows_inserted || 0);
        const duplicates = Number(data.duplicates || 0);
        const repaired = Number(data.metadata_repaired || 0);
        const unparsed = Number(data.unparsed_nav_rows || 0);
        const skipped = Number(data.skipped_deleted || 0);
        const noop = (data.files || []).some(f => f.import_mode === "noop");
        const messages = [`SHOT import finished. Rows inserted: ${inserted}.`];
        if (data.smart_import) {
          messages.push(
            "Smart import: " + Number(data.smart_new_lines || 0) + " new lines, " +
            Number(data.replaced_lines || 0) + " modified lines replaced, " +
            Number(data.smart_unchanged_lines || 0) + " unchanged lines skipped (" +
            Number(data.smart_unchanged_shots || 0).toLocaleString() + " shots)."
          );
          if (Number(data.smart_baseline_rows || 0)) {
            messages.push("Baseline: " + Number(data.smart_baseline_rows).toLocaleString() +
              " existing shots checked.");
          }
        } else if (data.replace_existing_lines) {
          const lines = Number(data.replaced_lines || 0);
          const removed = Number(data.replaced_shots || 0);
          messages.push(`Full replacement: ${lines} existing sail lines replaced, ${removed} old shots removed. Other sail lines kept.`);
        }
        if (Number(data.restored_deleted || 0)) messages.push(`Previously deleted lines restored: ${data.restored_deleted}.`);
        if (duplicates) messages.push(`Already in database: ${duplicates}.`);
        if (repaired) messages.push(`Existing navigation records corrected: ${repaired}.`);
        if (skipped) messages.push(`Manually deleted shots skipped: ${skipped}.`);
        if (noop) messages.push("Tail mode: no new bytes detected. For a re-import or a changed Sail Line Mask, turn off Read only new tail.");
        if (unparsed) messages.push(`Warning: ${unparsed} rows do not match the saved Sail Line Mask.`);
        if (!data.smart_import && !inserted && !repaired && !duplicates && !noop && !skipped) {
          messages.push("No new rows were found. Check the file format and import options.");
        }
        showUploadMsg(messages.join(" "), unparsed || (!data.smart_import && !inserted && !repaired) ? "warning" : "success");
      } else {
        showUploadMsg(
          `${data.file_type || type} uploaded successfully. Rows inserted: ${data.rows_inserted ?? 0}`,
          "success"
        );
      }

      const fileInput = document.getElementById("source-files");
      if (fileInput) fileInput.value = "";

    } catch (err) {
      showUploadMsg(err.message || "Upload failed.", "danger");
    } finally {
      setBusy(form, submitBtn, false);
      submitBtn.innerHTML = oldHTML;
    }
  });
}

export function initSourceUploadModal() {
  const modalEl = document.getElementById("sourceUploadModal");
  const fileType = document.getElementById("source-file-type");
  const spsBlock = document.getElementById("sps-options");
  const shotBlock = document.getElementById("shot-options");

  const spsVessel = document.getElementById("sps-vessel");
  const spsRev = document.getElementById("sps-revision");
  const spsTier = document.getElementById("sps-tier");
  const spsYear = document.getElementById("sps-year");

  const detectBySeq = document.getElementById("detect-vessel-by-seq");
  const spsSeq = document.getElementById("sps-seq-number");
  const autoYear = document.getElementById("auto-year-by-jday");

  if (!fileType) return;

  const smartLines = document.getElementById("shot-smart-import");
  const replaceLines = document.getElementById("shot-replace-existing-lines");
  const useTail = document.getElementById("shot-use-tail-import");
  const deleteMissing = document.getElementById("shot-delete-missing-lines");

  function updateShotReplaceUI() {
    const isShot = (fileType.value || "").toUpperCase() === "SHOT";
    const smart = isShot && !!smartLines?.checked;
    if (smart && replaceLines) replaceLines.checked = false;
    if (replaceLines) replaceLines.disabled = smart;
    const replacing = isShot && !!replaceLines?.checked;
    [useTail, deleteMissing].forEach(el => {
      if (!el) return;
      if (smart || replacing) el.checked = false;
      el.disabled = smart || replacing;
    });
  }

  function selectDefaultSpsRevision() {
    if (!spsRev) return;
    const opt =
      spsRev.querySelector("option[selected]") ||
      Array.from(spsRev.options).find(opt => opt.value);
    if (opt) spsRev.value = opt.value;
  }

  function selectCurrentYear() {
    if (!spsYear) return;
    const y = String(new Date().getFullYear());
    const opt = spsYear.querySelector(`option[value="${y}"]`);
    if (opt) spsYear.value = y;
  }

  function selectTierOne() {
    if (!spsTier) return;
    const opt = spsTier.querySelector('option[value="1"]');
    if (opt) spsTier.value = "1";
  }

  function updateDetectUI() {
    const on = !!(detectBySeq && detectBySeq.checked);
    const isSps = (fileType && (fileType.value || "").toUpperCase() === "SPS");

    if (detectBySeq) {
      detectBySeq.disabled = !isSps;
    }

    if (spsVessel) {
      spsVessel.disabled = !isSps || on;
      setRequired(spsVessel, isSps && !on);
      if (on) {
        spsVessel.value = "";
      }
    }

    if (spsSeq) {
      spsSeq.disabled = !(isSps && on);
      setRequired(spsSeq, false);
      if (!on) {
        spsSeq.value = "";
      }
    }
  }

  function updateAutoYearUI() {
    const isSps = (fileType && (fileType.value || "").toUpperCase() === "SPS");
    const on = !!(autoYear && autoYear.checked);

    if (autoYear) {
      autoYear.disabled = !isSps;
    }

    if (spsYear) {
      spsYear.disabled = !isSps || on;
      setRequired(spsYear, isSps && !on);
    }
  }

  function updateUI() {
    const v = (fileType.value || "").toUpperCase();
    clearUploadMsg();
    updateShotReplaceUI();
    const input = document.getElementById("source-files");
    const help = document.getElementById("source-file-help");
    const mfaOptions = document.getElementById("source-mfa-options");
    const isMfa = v === "MFA" || v === "MFA_ZIP";
    mfaOptions?.classList.toggle("d-none", !isMfa);
    if (input) {
      if (v === "MFA") input.accept = ".mfa";
      else if (v === "MFA_ZIP") input.accept = ".zip,application/zip,application/x-zip-compressed";
      else input.removeAttribute("accept");
    }
    if (help) help.textContent = v === "MFA" ? "Select one or more .mfa files."
      : v === "MFA_ZIP" ? "Select ZIP archives containing one or more MFA files. Non-MFA entries are ignored."
      : "You can select many files.";

    if (v === "SPS") {
      spsBlock && spsBlock.classList.remove("d-none");
      shotBlock && shotBlock.classList.add("d-none");

      if (spsRev) spsRev.disabled = false;
      if (spsTier) spsTier.disabled = false;
      setRequired(spsRev, true);
      setRequired(spsTier, true);

      updateAutoYearUI();
      selectDefaultSpsRevision();
      selectCurrentYear();
      selectTierOne();
      updateDetectUI();
      return;
    }

    if (v === "SHOT") {
      spsBlock && spsBlock.classList.add("d-none");
      shotBlock && shotBlock.classList.remove("d-none");
    } else {
      spsBlock && spsBlock.classList.add("d-none");
      shotBlock && shotBlock.classList.add("d-none");
    }

    setRequired(spsVessel, false);
    setRequired(spsRev, false);
    setRequired(spsTier, false);
    setRequired(spsYear, false);

    // Hidden SPS controls must not participate in browser validation or in
    // FormData when another file type is selected.
    if (spsRev) spsRev.disabled = true;
    if (spsTier) spsTier.disabled = true;

    // Restore the modal defaults while SPS controls are inactive. This also
    // ensures switching back to SPS starts with sequence detection enabled.
    if (detectBySeq) detectBySeq.checked = true;
    updateDetectUI();

    if (autoYear) autoYear.checked = false;
    updateAutoYearUI();
  }

  if (modalEl && modalEl.dataset.hideGuardBound !== "1") {
    modalEl.addEventListener("hide.bs.modal", function (e) {
      if (modalEl.dataset.uploadBusy === "1") {
        e.preventDefault();
        e.stopImmediatePropagation();
      }
    });

    modalEl.dataset.hideGuardBound = "1";
  }

  if (modalEl && modalEl.dataset.uploadDefaultsBound !== "1") {
    modalEl.addEventListener("show.bs.modal", function () {
      // Match the HTML defaults on every fresh opening of the upload modal.
      if (detectBySeq) detectBySeq.checked = true;
      if (autoYear) autoYear.checked = false;
      if (smartLines) smartLines.checked = true;
      if (replaceLines) replaceLines.checked = false;
      updateUI();
    });
    modalEl.dataset.uploadDefaultsBound = "1";
  }

  if (fileType.dataset.uiBound !== "1") {
    fileType.addEventListener("change", () => {
      const input = document.getElementById("source-files");
      if (input) input.value = "";
      updateUI();
    });
    detectBySeq && detectBySeq.addEventListener("change", updateDetectUI);
    autoYear && autoYear.addEventListener("change", updateAutoYearUI);
    smartLines && smartLines.addEventListener("change", updateShotReplaceUI);
    replaceLines && replaceLines.addEventListener("change", updateShotReplaceUI);
    fileType.dataset.uiBound = "1";
  }

  updateUI();
  initSourceUploadSubmit();
}

window.initSourceUploadModal = initSourceUploadModal;

if (document.readyState === "loading") {
  document.addEventListener("DOMContentLoaded", initSourceUploadModal);
} else {
  initSourceUploadModal();
}
