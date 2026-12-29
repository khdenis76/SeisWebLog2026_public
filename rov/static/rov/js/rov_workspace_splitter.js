/* SeisWebLog ROV divider; no dependencies or server requests. */
(() => {
  "use strict";
  const DEFAULT = 1 / 3;
  const STORAGE_KEY = "seisweblog.rov.workspace.leftRatio.v1";
  const DESKTOP = "(min-width: 1200px)";
  const HANDLE_WIDTH = 12;
  const MIN_LEFT = 300;
  const MIN_RIGHT = 400;

  function start() {
    const workspace = document.getElementById("rov-workspace");
    const grid = workspace?.querySelector(".rov-workspace-grid");
    const left = document.getElementById("left-rov-col");
    const right = document.getElementById("right-rov-col");
    if (!grid || left?.parentElement !== grid || right?.parentElement !== grid ||
        grid.querySelector(".rov-panel-divider")) return;

    const divider = document.createElement("div");
    divider.className = "rov-panel-divider";
    divider.setAttribute("role", "separator");
    divider.setAttribute("aria-orientation", "vertical");
    divider.setAttribute("aria-label", "Resize left and right ROV panels");
    divider.setAttribute("aria-controls", "left-rov-col right-rov-col");
    divider.title = "Drag to resize panels. Double-click to reset to 1/3. Arrow keys also work.";
    divider.tabIndex = 0;
    divider.hidden = true;
    grid.insertBefore(divider, right);

    const media = window.matchMedia(DESKTOP);
    let wantedRatio = DEFAULT;
    try {
      const stored = localStorage.getItem(STORAGE_KEY);
      if (stored !== null && stored.trim() !== "") {
        const number = Number(stored);
        if (Number.isFinite(number) && number >= 0.15 && number <= 0.85) wantedRatio = number;
      }
    } catch (_) { /* Restricted storage is not a layout failure. */ }

    let active = false;
    let effectiveRatio = wantedRatio;
    let lastWidth = -1;
    let drag = null;
    let frame = 0;
    let resizeTimer = 0;

    const available = () => Math.max(1, grid.clientWidth - HANDLE_WIDTH);
    function bounds() {
      const w = available();
      // Keep reasonable minimum space for table controls and chart toolbars.
      // Safely fall back to equal widths if the container itself is too narrow.
      const min = Math.max(0.20, MIN_LEFT / w);
      const max = Math.min(0.75, 1 - MIN_RIGHT / w);
      return min <= max ? [min, max] : [0.5, 0.5];
    }
    function clamp(ratio) {
      const [min, max] = bounds();
      return Math.min(max, Math.max(min, ratio));
    }
    function setLayout() {
      effectiveRatio = clamp(wantedRatio);
      const px = Math.round(effectiveRatio * available());
      grid.style.setProperty("--rov-split-left-width", px + "px");
      const [min, max] = bounds();
      divider.setAttribute("aria-valuemin", String(Math.round(min * 100)));
      divider.setAttribute("aria-valuemax", String(Math.round(max * 100)));
      divider.setAttribute("aria-valuenow", String(Math.round(effectiveRatio * 100)));
      divider.setAttribute("aria-valuetext", Math.round(effectiveRatio * 100) + "% left panel");
    }
    function remember() {
      try { localStorage.setItem(STORAGE_KEY, wantedRatio.toFixed(6)); } catch (_) {}
    }
    function refreshPlots() {
      // Responsive Bokeh layouts observe container changes. Existing window
      // resize handlers and visible Plotly plots also need a final notification.
      window.clearTimeout(resizeTimer);
      resizeTimer = window.setTimeout(() => {
        window.dispatchEvent(new Event("resize"));
        if (window.Plotly?.Plots?.resize) {
          for (const plot of workspace.querySelectorAll(".js-plotly-plot")) {
            if (!plot.getClientRects().length || plot.clientWidth === 0) continue;
            try {
              const result = window.Plotly.Plots.resize(plot);
              if (result?.catch) result.catch(() => {});
            } catch (_) {}
          }
        }
      }, 100);
    }
    function splitAllowed() {
      return media.matches && grid.clientWidth >= MIN_LEFT + MIN_RIGHT + HANDLE_WIDTH &&
        !left.hidden && !right.hidden &&
        !left.classList.contains("col-12") && !right.classList.contains("col-12") &&
        !left.classList.contains("d-none") && !right.classList.contains("d-none") &&
        getComputedStyle(left).display !== "none" && getComputedStyle(right).display !== "none";
    }
    function update() {
      const width = grid.clientWidth;
      const next = splitAllowed();
      if (!next && drag) finish(false);
      const changed = next !== active;
      active = next;
      grid.classList.toggle("rov-split-active", active);
      divider.hidden = !active;
      divider.tabIndex = active ? 0 : -1;
      if (active && (changed || width !== lastWidth)) setLayout();
      if (changed || width !== lastWidth) refreshPlots();
      lastWidth = width;
    }
    function updatePointer(clientX) {
      if (!drag) return;
      // Relative to the actual starting width, preventing jumps even when
      // the pointer originally grabbed the edge of the handle.
      wantedRatio = clamp(drag.startRatio + (clientX - drag.startX) / available());
      setLayout();
    }
    function finish(commit, event) {
      if (!drag) return;
      const old = drag;
      if (event && event.pointerId !== old.id) return;
      if (frame) { cancelAnimationFrame(frame); frame = 0; }
      if (commit && event && Number.isFinite(event.clientX)) updatePointer(event.clientX);
      if (!commit) { wantedRatio = old.previousRatio; setLayout(); }
      drag = null;
      grid.classList.remove("rov-split-dragging");
      try { if (divider.hasPointerCapture(old.id)) divider.releasePointerCapture(old.id); } catch (_) {}
      if (commit) remember();
      refreshPlots();
    }

    divider.addEventListener("pointerdown", event => {
      if (!active || drag || event.button !== 0 || event.isPrimary === false) return;
      event.preventDefault();
      divider.focus({ preventScroll: true });
      drag = { id: event.pointerId, startX: event.clientX, startRatio: effectiveRatio,
        previousRatio: wantedRatio, lastX: event.clientX };
      grid.classList.add("rov-split-dragging");
      try { divider.setPointerCapture(event.pointerId); }
      catch (_) { finish(false); }
    });
    divider.addEventListener("pointermove", event => {
      if (!drag || drag.id !== event.pointerId) return;
      drag.lastX = event.clientX;
      if (!frame) frame = requestAnimationFrame(() => {
        frame = 0;
        if (drag) updatePointer(drag.lastX);
      });
    });
    divider.addEventListener("pointerup", event => finish(true, event));
    divider.addEventListener("pointercancel", event => finish(false, event));
    divider.addEventListener("lostpointercapture", event => finish(false, event));

    function reset() {
      if (!active) return;
      wantedRatio = DEFAULT;
      setLayout();
      remember();
      refreshPlots();
    }
    divider.addEventListener("dblclick", event => {
      event.preventDefault();
      reset();
    });
    divider.addEventListener("keydown", event => {
      if (!active) return;
      if (event.key === "Escape" && drag) {
        event.preventDefault(); finish(false); return;
      }
      if (drag) return;
      let next = effectiveRatio;
      const [min, max] = bounds();
      const increment = event.shiftKey ? 0.10 : 0.025;
      switch (event.key) {
        case "ArrowLeft": next -= increment; break;
        case "ArrowRight": next += increment; break;
        case "Home": next = min; break;
        case "End": next = max; break;
        case "Enter": event.preventDefault(); reset(); return;
        default: return;
      }
      event.preventDefault();
      wantedRatio = clamp(next);
      setLayout(); remember(); refreshPlots();
    });
    window.addEventListener("blur", () => { if (drag) finish(false); });
    // Watch the existing maximize/restore controls rather than replacing them.
    const observer = new MutationObserver(update);
    observer.observe(left, { attributes: true, attributeFilter: ["class", "hidden", "style"] });
    observer.observe(right, { attributes: true, attributeFilter: ["class", "hidden", "style"] });
    if (typeof ResizeObserver === "function") {
      const ro = new ResizeObserver(update);
      ro.observe(grid);
    }
    if (media.addEventListener) media.addEventListener("change", update);
    else if (media.addListener) media.addListener(update);
    window.addEventListener("resize", update, { passive: true });
    update();
  }
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", start, { once: true });
  } else start();
})();
