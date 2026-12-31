/* Source QC compact desktop height, independent of the existing splitter. */
(() => {
  const root = document.getElementById("source-workspace");
  const grid = document.getElementById("source-workspace-grid");
  if (!root || !grid || !root.querySelector("#sourceTabContent")) return;
  const wide = window.matchMedia("(min-width: 1200px)");
  let pending = 0;
  const px = value => Math.max(0, parseFloat(value) || 0);

  function fit() {
    pending = 0;
    if (!wide.matches) {
      root.classList.remove("swl-source-compact");
      root.style.removeProperty("--source-compact-height");
      return;
    }
    // Reserve the actual bottom spacing of the Source container and its page
    // wrappers instead of relying on a fixed 12px allowance.
    let reserve = 4;
    let bottom = document.documentElement.clientHeight || window.innerHeight;
    let top = grid.getBoundingClientRect().top + (window.scrollY || 0);
    for (let el = root; el && el !== document.documentElement; el = el.parentElement) {
      const style = getComputedStyle(el);
      reserve += px(style.paddingBottom) + px(style.borderBottomWidth) + px(style.marginBottom);
      // Respect a bounded scrolling main container, if the base layout uses one.
      if (el !== root && el !== document.body &&
          /^(auto|scroll)$/.test(style.overflowY) && el.clientHeight > 0) {
        const rect = el.getBoundingClientRect();
        const bound = rect.top + el.clientTop + el.clientHeight;
        if (bound < bottom) {
          bottom = bound;
          top = grid.getBoundingClientRect().top + el.scrollTop;
          break;
        }
      }
    }
    const height = Math.floor(bottom - top - reserve);
    // On very short displays use the existing scrolling layout rather than
    // clipping controls or making tables unusably small.
    if (height < 400) {
      root.classList.remove("swl-source-compact");
      root.style.removeProperty("--source-compact-height");
      return;
    }
    const value = height + "px";
    if (root.style.getPropertyValue("--source-compact-height") !== value) {
      root.style.setProperty("--source-compact-height", value);
    }
    root.classList.add("swl-source-compact");
  }

  function schedule() {
    if (!pending) pending = requestAnimationFrame(fit);
  }
  window.addEventListener("resize", schedule);
  window.addEventListener("load", schedule, {once:true});
  window.visualViewport?.addEventListener("resize", schedule);
  wide.addEventListener("change", schedule);
  if (typeof ResizeObserver !== "undefined") {
    const observer = new ResizeObserver(schedule);
    const header = root.querySelector(".swl-source-header");
    if (header) observer.observe(header);
  }
  document.fonts?.ready.then(schedule);
  schedule();
})();
