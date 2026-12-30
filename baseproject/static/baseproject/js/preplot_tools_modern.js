/* Explicit Receiver/Source controls delegate to the original point type switch.
   No export requests are sent here; the original tool-btn handlers do that. */
(() => {
  "use strict";
  function start() {
    const root = document.getElementById("swl-preplot-tools");
    const legacy = document.getElementById("point-type-switch");
    if (!root || !legacy || !root.contains(legacy) || root.dataset.swlToolsReady === "1") return;
    const segments = root.querySelector(".swl-tools-segments");
    const status = root.querySelector(".swl-tools-status");
    const options = [...root.querySelectorAll("[data-swl-type]")];
    if (!segments || !status || options.length !== 2) return;
    const current = () => legacy.dataset.pointType === "S" ? "S" : "R";
    function consistent() {
      return [...root.querySelectorAll(".tool-btn")].every(button => button.dataset.pointType === current());
    }
    function sync() {
      const type = current();
      root.dataset.currentType = type;
      options.forEach(button => button.setAttribute("aria-pressed", String(button.dataset.swlType === type)));
      return type;
    }
    function message(text) {
      status.textContent = text;
      status.hidden = !text;
    }
    root.dataset.swlToolsReady = "1";
    options.forEach(button => button.addEventListener("click", () => {
      const desired = button.dataset.swlType;
      if (desired !== current()) legacy.click();
      const actual = sync();
      if (actual !== desired || !consistent()) {
        message("Data type could not be switched safely. Reload the page.");
      } else {
        message("");
      }
    }));
    // Prevent exporting an inconsistent data type if another script changes only part of the state.
    root.addEventListener("click", event => {
      const button = event.target.closest(".tool-btn");
      if (!button || !root.contains(button)) return;
      if (button.dataset.pointType !== current()) {
        event.preventDefault();
        event.stopImmediatePropagation();
        message("Export data type is inconsistent. Reload the page.");
      }
    }, true);
    new MutationObserver(sync).observe(legacy, {attributes:true,attributeFilter:["data-point-type"]});
    sync();
    segments.hidden = false;
    legacy.hidden = true;
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start, {once:true});
  else start();
})();
