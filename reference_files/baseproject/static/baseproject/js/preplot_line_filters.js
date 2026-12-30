/* Presentation-only filters. Selected rows always stay visible, and the
   original select-all control is disabled while a filter is active. */
(() => {
  "use strict";
  function start() {
    const page = document.getElementById("preplot-workspace");
    if (!page) return;
    const specs = [
      ["rlpreplotTable", "rlBody", "MainRLPreplotCheckbox", "btnDeleteRL", "rl-preplot-checkbox", "Receiver"],
      ["slpreplotTable", "slBody", "MainSLPreplotCheckbox", "btnDeleteSL", "sl-preplot-checkbox", "Source"]
    ];
    for (const [tableId, bodyId, mainId, deleteId, checkboxClass, name] of specs) {
      const table = document.getElementById(tableId), body = document.getElementById(bodyId);
      const main = document.getElementById(mainId), button = document.getElementById(deleteId);
      if (!table || !body || !main || !button || !page.contains(table) || !page.contains(button)) continue;
      if (!table.contains(body) || !table.contains(main) || !button.parentElement ||
          (table.tHead?.rows?.[0]?.cells?.[1]?.textContent || "").trim().toLowerCase() !== "line") continue;
      const toolbar = button.parentElement;
      if (toolbar.querySelector("[data-pp-line-filter]")) continue;
      const box = document.createElement("div"); box.className = "d-flex flex-column flex-grow-1";
      box.style.minWidth = "0";
      box.dataset.ppLineFilter = "1";
      const input = document.createElement("input");
      input.type = "search"; input.className = "form-control form-control-sm";
      input.placeholder = "Filter line…"; input.setAttribute("aria-label", "Filter " + name.toLowerCase() + " line number");
      const status = document.createElement("small");
      status.className = "text-muted mt-1"; status.setAttribute("aria-live", "polite");
      box.append(input, status);
      toolbar.classList.add("d-flex", "align-items-start", "gap-2");
      toolbar.insertBefore(box, button);
      let filtering = false, oldDisabled = false, oldTitle = null;
      function apply() {
        const term = input.value.trim().toLowerCase();
        const active = !!term;
        if (active && !filtering) {
          oldDisabled = main.disabled;
          oldTitle = main.getAttribute("title");
          main.disabled = true;
          main.setAttribute("title", "Clear the filter to select or unselect all lines.");
        } else if (!active && filtering) {
          main.disabled = oldDisabled;
          if (oldTitle === null) main.removeAttribute("title"); else main.setAttribute("title", oldTitle);
        }
        filtering = active;
        let total = 0, matched = 0, selected = 0, shownSelected = 0;
        for (const row of body.querySelectorAll("tr[data-line-id]")) {
          const checkbox = row.querySelector("input." + checkboxClass);
          if (!checkbox || !row.cells[1]) continue;
          ++total;
          const match = !active || row.cells[1].textContent.trim().toLowerCase().includes(term);
          const checked = checkbox.checked;
          if (match) ++matched;
          if (checked) { ++selected; if(!match) ++shownSelected; }
          // Keep checked rows visible. Never alter checked state or dispatch
          // a change event; existing delete handlers retain their semantics.
          if (!match && !checked) {
            if (!row.hidden) { row.hidden = true; row.dataset.ppFiltered = "1"; }
          } else if (row.dataset.ppFiltered === "1") {
            row.hidden = false; delete row.dataset.ppFiltered;
          }
        }
        status.textContent = active
          ? matched + " of " + total + " matches · " + selected + " selected" +
            (shownSelected ? " (" + shownSelected + " outside filter shown)" : "") +
            " · Clear to select all"
          : total + " lines · " + selected + " selected";
      }
      input.addEventListener("input", apply);
      input.addEventListener("search", apply);
      table.addEventListener("change", apply);
      new MutationObserver(apply).observe(body, {childList:true});
      apply();
    }
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start, {once:true});
  else start();
})();
