// SWL_FILTER_SELECTION_V1
import { replaceFilteredRows } from "../../baseproject/js/filterSelection.js?v=1";
export function initShotSummaryBackendFilters() {
  const form = document.getElementById("shot-summary-filter-form");
  const tbody = document.getElementById("shot-summary-tbody");
  const clearBtn = document.getElementById("shot-summary-clear-filters");
  const resetBtn = document.getElementById("shot-summary-reset-modal-filters");
  const statusEl = document.getElementById("shot-summary-filter-status");
  const modalEl = document.getElementById("shotSummaryFilterModal");

  if (!form || !tbody) return;

  const modal = modalEl ? bootstrap.Modal.getOrCreateInstance(modalEl) : null;
  const baseUrl = window.location.pathname;

  let filterSerial = 0;
  async function loadFiltered(url) {
    const serial = ++filterSerial;
    if (statusEl) statusEl.textContent = "Loading filtered lines…";

    try {
      const resp = await fetch(url, {
        headers: {
          "X-Requested-With": "XMLHttpRequest"
        }
      });

      const data = await resp.json();

      if (!data.ok) {
        throw new Error("Filter request failed");
      }

      if (serial !== filterSerial) return;
      replaceFilteredRows(tbody, data.tbody_html || "");
      tbody.dispatchEvent(new CustomEvent("source:rows-updated", {bubbles:true}));

      if (statusEl) {
        statusEl.textContent = `Showing ${data.count ?? 0} rows`;
      }

      modal?.hide();
    } catch (err) {
      if (serial === filterSerial && statusEl) statusEl.textContent = "Filter failed — previous rows retained.";
      console.error(err);
    }
  }

  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    const params = new URLSearchParams(new FormData(form));
    const url = `${baseUrl}?${params.toString()}`;
    await loadFiltered(url);
  });

  resetBtn?.addEventListener("click", () => {
    form.reset();
  });

  clearBtn?.addEventListener("click", async () => {
    form.reset();
    await loadFiltered(baseUrl);
  });
}