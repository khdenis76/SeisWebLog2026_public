// SWL_FILTER_SELECTION_V1
// Selection is separate from filter results. This is in-memory and scoped to
// the current tbody / page, never shared with another table or project.
const TABLES = {
  "sps-table-tbody": {
    selector: "input.row-check",
    key: cb => {
      const row = cb.closest("tr");
      return row?.dataset.id && row?.dataset.sailline
        ? row.dataset.id + "|" + row.dataset.sailline
        : row?.dataset.sailline || row?.dataset.id || cb.value;
    },
    count: "sps-selected-count"
  },
  "shot-summary-tbody": {
    selector: "input.shot-line-check",
    key: cb => cb.dataset.lineCode || cb.closest("tr")?.dataset.lineCode || cb.value,
    count: "shot-summary-selected-count"
  },
  "bbox-list-tbody": {
    selector: "input.bbox-file-checkbox",
    key: cb => cb.value
  }
};
const states = new WeakMap();

export function rowIsVisible(row) {
  return Boolean(row && !row.hidden && !row.classList.contains("d-none") && row.style.display !== "none");
}

function entries(tbody, spec) {
  return new Map(Array.from(tbody.querySelectorAll(spec.selector), cb => [
    String(spec.key(cb) ?? "").trim(), cb
  ]).filter(([key]) => key && key !== "on"));
}

function capture(tbody, spec, state) {
  const current = entries(tbody, spec);
  if (state.known) {
    // A non-filter upload/recalculation/table refresh must not resurrect
    // stale checks, even if the same row key is subsequently reused.
    if ([...current].some(([key, cb]) => state.known.get(key) !== cb)) {
      state.checked.clear();
    } else {
      for (const key of state.known.keys()) {
        if (!current.has(key)) state.checked.delete(key);
      }
      if (!current.size && state.known.size) state.checked.clear();
    }
  }
  // Every rendered box is authoritative, including an explicit uncheck.
  // Keys absent because of an earlier filter are deliberately retained.
  for (const [key, cb] of current) {
    if (cb.checked) state.checked.add(key);
    else state.checked.delete(key);
  }
  state.known = current;
}

// Call only for a successful filter response, not a data upload or deletion.
// Keep the outgoing row DOM until the request succeeds.
export function replaceFilteredRows(tbody, html) {
  const spec = TABLES[tbody.id];
  if (!spec) throw new Error("Unknown selectable filter table: " + tbody.id);
  let state = states.get(tbody);
  if (!state) {
    state = { checked: new Set(), known: null };
    states.set(tbody, state);
  }
  capture(tbody, spec, state);
  tbody.innerHTML = html || "";
  const current = entries(tbody, spec);
  for (const [key, cb] of current) cb.checked = state.checked.has(key);
  state.known = current;
  const count = spec.count && document.getElementById(spec.count);
  if (count) {
    const hidden = [...state.checked].filter(key => !current.has(key)).length;
    count.title = hidden
      ? hidden + " checked line(s) are outside this filter. Clear the filter to include them."
      : "";
  }
}

// Receiver tables retain their DOM when filtering. The actions and master
// checkbox must agree about which rows belong to the current view.
export function visibleDsrChecks(checkedOnly = false) {
  const body = document.getElementById("dsr-line-table-body");
  return body ? [...body.querySelectorAll(".dsr-line-checkbox" + (checkedOnly ? ":checked" : ""))]
    .filter(cb => rowIsVisible(cb.closest("tr"))) : [];
}
