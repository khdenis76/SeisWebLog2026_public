/* Resize existing responsive charts after any right-panel tab becomes visible.
   No new chart requests, data processing or replacement of existing handlers. */
(() => {
  "use strict";
  function init() {
    const panel = document.getElementById("right-rov-col");
    if (!panel || panel.dataset.rovOverviewResizeReady === "true") return;
    panel.dataset.rovOverviewResizeReady = "true";
    let timer = 0;
    panel.addEventListener("shown.bs.tab", event => {
      if (!event.target?.matches?.('[data-bs-toggle="pill"], [data-bs-toggle="tab"]')) return;
      window.clearTimeout(timer);
      timer = window.setTimeout(() => {
        window.dispatchEvent(new Event("resize"));
        if (!window.Plotly?.Plots?.resize) return;
        for (const plot of panel.querySelectorAll(".js-plotly-plot")) {
          if (!plot.getClientRects().length || !plot.clientWidth) continue;
          try {
            const result = window.Plotly.Plots.resize(plot);
            if (result?.catch) result.catch(() => {});
          } catch (_) {}
        }
      }, 120);
    });
  }
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init, {once: true});
  } else init();
})();
