/* Format the existing semicolon-separated file names, on load and after AJAX refresh. */
(() => {
  "use strict";
  function start() {
    const card = document.getElementById("preplot-statcard");
    if (!card || card.dataset.swlStatFilesReady === "1") return;
    card.dataset.swlStatFilesReady = "1";
    function format() {
      card.querySelectorAll("[data-swl-preplot-files]").forEach(list => {
        if (list.dataset.swlFormatted === "1") return;
        list.dataset.swlFormatted = "1";
        const original = list.textContent.trim();
        // FileNames is a display string. Leave a single filename untouched.
        const names = original.split(/;\s*|\r?\n/).map(s => s.trim()).filter(Boolean);
        if (names.length < 2) return;
        const items = document.createDocumentFragment();
        names.forEach(name => {
          const li = document.createElement("li");
          li.textContent = name;
          items.appendChild(li);
        });
        list.replaceChildren(items);
      });
    }
    format();
    // Upload and delete replace card.innerHTML; the card itself is retained.
    new MutationObserver(format).observe(card, {childList:true});
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start, {once:true});
  else start();
})();
