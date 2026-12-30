/* Keep the same Bokeh root and statistics refresh target. Only toggle layout. */
(() => {
  "use strict";
  function start() {
    const grid = document.getElementById("swl-map-combined-grid");
    const sidebar = document.getElementById("swl-map-statistics");
    const toggle = document.getElementById("swl-toggle-map-statistics");
    const label = toggle?.querySelector("[data-swl-stat-toggle-label]");
    if (!grid || !sidebar || !toggle || !label || toggle.dataset.swlBound === "1") return;
    toggle.dataset.swlBound = "1";
    function update() {
      const hidden = sidebar.hidden;
      grid.classList.toggle("swl-map-stats-hidden", hidden);
      toggle.setAttribute("aria-expanded", String(!hidden));
      label.textContent = hidden ? "Show statistics" : "Hide statistics";
    }
    update();
    toggle.addEventListener("click", () => {
      sidebar.hidden = !sidebar.hidden;
      update();
      // Bokeh's stretch_both layout observes the container; also notify any
      // existing resize listeners after the grid reflows. Do not rebuild data.
      requestAnimationFrame(() => window.dispatchEvent(new Event("resize")));
    });
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start, {once:true});
  else start();
})();
