(() => {
  "use strict";
  function init() {
    const root = document.getElementById("rov-dsr-summary");
    const stats = document.getElementById("rov-stat-card-body");
    if (!root || !stats || root.dataset.rovDsrCardsReady === "true") return;
    root.dataset.rovDsrCardsReady = "true";
    let lastTemplate = null;
    function sync() {
      const source = stats.querySelector("#rov-dsr-summary-template");
      if (!source?.content) {
        // Never replace a missing/unavailable result with invented zeroes.
        root.textContent = "DSR production totals unavailable.";
        lastTemplate = null;
        return;
      }
      if (source === lastTemplate) return;
      root.replaceChildren(source.content.cloneNode(true));
      lastTemplate = source;
    }
    // All existing imports return dsr_statistics_table; observe the same
    // HTML fragment so the cards update even without a complete page reload.
    const observer = new MutationObserver(sync);
    observer.observe(stats, { childList: true, subtree: true });
    sync();
  }
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init, {once: true});
  } else init();
})();
