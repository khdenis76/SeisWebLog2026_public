// Production Monitor only: row/column outline without altering status fills.
(function () {
  function init(table) {
    if (table.dataset.swlCrosshair === "1") return;
    table.dataset.swlCrosshair = "1";
    let activeRow = null;
    let activeCol = -1;
    let highlightedCells = [];

    function setRow(row) {
      if (row === activeRow) return;
      if (activeRow) activeRow.classList.remove("vo-hover-row");
      activeRow = row;
      if (activeRow) activeRow.classList.add("vo-hover-row");
    }
    function setColumn(index) {
      if (index === activeCol) return;
      for (const cell of highlightedCells) cell.classList.remove("vo-hover-col");
      highlightedCells = [];
      activeCol = index;
      if (index < 2) return;
      // Visit only one cell per row; don't scan or repaint the entire matrix.
      for (const row of table.rows) {
        const cell = row.cells[index];
        if (!cell || cell.colSpan !== 1) continue;
        cell.classList.add("vo-hover-col");
        highlightedCells.push(cell);
      }
    }
    function clear() {
      setRow(null);
      setColumn(-1);
    }
    table.addEventListener("pointerover", event => {
      if (event.pointerType === "touch") return;
      const cell = event.target.closest?.("th, td");
      if (!cell || cell.closest("table") !== table || cell.colSpan !== 1) {
        clear();
        return;
      }
      const row = cell.parentElement;
      const receiverRow = row.parentElement.tagName === "TBODY" ? row : null;
      setRow(receiverRow);
      setColumn(cell.cellIndex >= 2 ? cell.cellIndex : -1);
    });
    table.addEventListener("pointerleave", clear);
    table.addEventListener("pointercancel", clear);
  }
  function start() {
    document.querySelectorAll(".vo-matrix-shell .visual-offset-table").forEach(init);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
