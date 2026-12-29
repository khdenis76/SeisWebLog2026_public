export function initColumnToggles(btn_id, div_id, icon_id, opts = {}) {
  const btn  = document.getElementById(btn_id);
  const div  = document.getElementById(div_id);
  const icon = document.getElementById(icon_id);

  if (!btn || !div || !icon) return;

  const {
    // classes to toggle on the DIV
    divOn = "col-12",
    divOff = "col-4",

    // icon classes
    iconOn = "fa-compress",
    iconOff = "fa-expand",

    // optional: another element to show/hide (right column etc.)
    toggleElId = null,

    // how to hide/show the optional element
    hideClass = "d-none",
  } = opts;

  const toggleEl = toggleElId ? document.getElementById(toggleElId) : null;
  const normalClass = [...div.classList].find(c => /^col-(?!12$)\d+$/.test(c)) || divOff;

  btn.addEventListener("click", () => {
    // Toggle div classes (e.g. col-12 <-> col-4)
    const expanded = !div.classList.contains(divOn);
    div.classList.toggle(divOn, expanded);
    div.classList.toggle(normalClass, !expanded);
    btn.setAttribute("aria-expanded", String(expanded));

    // Toggle icon classes (e.g. expand <-> compress)
    icon.classList.toggle(iconOn, expanded);
    icon.classList.toggle(iconOff, !expanded);

    // Optional: toggle another element visibility
    if (toggleEl) toggleEl.classList.toggle(hideClass, expanded);
  });
}
