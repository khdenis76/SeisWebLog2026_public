/* Match the left card to the right map or QC panel; size the three offset slots
   from their actual top positions, including the optional depth filter. */
(() => {
  "use strict";
  function start() {
    const root = document.getElementById("rov-workspace");
    if (!root) return;
    const byId = id => document.getElementById(id);
    const card = byId("production-card");
    const right = byId("right-rov-col");
    const qc = byId("rov-qc-tab-content");
    const map = byId("rov-progress-map-wrap");
    const slots = ["gnss-delta-plot", "rov1-ins-usbl-plot", "rov2-ins-usbl-plot"].map(byId).filter(Boolean);
    if (!card || !right || !qc) return;

    const wide = window.matchMedia("(min-width: 1200px)");
    const px = v => Math.max(0, parseFloat(v) || 0);
    const visible = el => Boolean(el && el.getClientRects().length && el.getBoundingClientRect().width > 0);
    const top = el => el.getBoundingClientRect().top + (window.scrollY || 0);
    const bottom = el => el.getBoundingClientRect().bottom + (window.scrollY || 0);
    const viewport = () => document.documentElement.clientHeight || window.innerHeight;
    let pending = 0;

    function cssHeight(el, key, value) {
      const next = Math.floor(value) + "px";
      if (el.style.getPropertyValue(key) !== next) el.style.setProperty(key, next);
    }

    // Space occupied below the plot inside the right-hand card.
    function trailingSpace(el, boundary) {
      let space = 0;
      for (let child = el; child && child !== boundary; child = child.parentElement) {
        space += px(getComputedStyle(child).marginBottom);
        const parent = child.parentElement;
        if (!parent) break;
        const style = getComputedStyle(parent);
        space += px(style.paddingBottom) + px(style.borderBottomWidth);
      }
      return space;
    }

    function fit() {
      pending = 0;
      const end = viewport() - 8;
      const currentSlot = visible(right) ? slots.find(visible) : null;
      const mapVisible = visible(right) && visible(map);
      // Keep the original 80vh sizing when it fits, otherwise remove the
      // small overflow below the viewport. On short screens allow scrolling.
      if (wide.matches && mapVisible) {
        const available = end - top(map) - trailingSpace(map, qc);
        const mapHeight = Math.max(360, Math.min(viewport() * 0.8, available));
        cssHeight(root, "--swl-rov-map-height", mapHeight);
        root.classList.add("swl-rov-map-fit");
      } else {
        root.classList.remove("swl-rov-map-fit");
        root.style.removeProperty("--swl-rov-map-height");
      }

      if (currentSlot) {
        const available = end - top(currentSlot) - trailingSpace(currentSlot, qc);
        cssHeight(currentSlot, "--swl-rov-offset-height", Math.max(430, available));
      }

      if (!wide.matches || !visible(card)) {
        root.classList.remove("swl-rov-left-fit");
        root.style.removeProperty("--swl-rov-left-height");
        return;
      }

      const cardToggle = byId("prod-card-toggle-btn");
      if (cardToggle?.getAttribute("aria-expanded") === "false") {
        root.classList.remove("swl-rov-left-fit");
        root.style.removeProperty("--swl-rov-left-height");
        return;
      }

      // The map / offset card may be slightly shorter than the viewport.
      // Match its actual bottom instead of adding a dead gap beneath it.
      let endLeft = end;
      if (mapVisible || currentSlot) {
        const qcBottom = bottom(qc);
        if (qcBottom > top(card) + 300) endLeft = Math.min(end, qcBottom);
      }
      const leftHeight = Math.floor(endLeft - top(card));
      if (leftHeight < 390) {
        root.classList.remove("swl-rov-left-fit");
        root.style.removeProperty("--swl-rov-left-height");
        return;
      }
      cssHeight(root, "--swl-rov-left-height", leftHeight);
      root.classList.add("swl-rov-left-fit");
    }

    function schedule() {
      if (!pending) pending = requestAnimationFrame(fit);
    }

    window.addEventListener("resize", schedule, {passive:true});
    window.addEventListener("load", schedule, {once:true});
    window.visualViewport?.addEventListener("resize", schedule);
    wide.addEventListener("change", schedule);
    for (const event of ["shown.bs.tab", "shown.bs.collapse", "hidden.bs.collapse"]) {
      root.addEventListener(event, schedule);
    }
    root.addEventListener("click", e => {
      if (e.target.closest("#toggle-left-rov-btn,#toggle-right-rov-btn,#prod-card-toggle-btn")) {
        schedule();
      }
    });
    // Refit when tabs, cards, or the depth filter change size (including a
    // splitter drag or a lazy-loaded plot). Do not observe individual rows.
    if (typeof ResizeObserver !== "undefined") {
      const observer = new ResizeObserver(schedule);
      [right, qc, root.querySelector(".rov-page-header"),
       root.querySelector(".rov-workspace-grid"), byId("bboxPlotsTabs"),
       byId("bbox-ins-depth-form"), byId("pills-tab")].filter(Boolean).forEach(el => observer.observe(el));
    }
    document.fonts?.ready.then(schedule);
    schedule();
  }
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", start, {once:true});
  } else {
    start();
  }
})();
