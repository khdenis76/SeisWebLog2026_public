/* Independent navigation controller. No imports from tool/plot modules. */
(() => {
  "use strict";
  const root = document.documentElement;
  const navbar = document.getElementById("swl-navbar");
  if (!navbar || navbar.dataset.navigationBound) return;
  navbar.dataset.navigationBound = "1";

  // Use a new ID deliberately: the old initThemeToggle() sees no #themeToggle,
  // so even cached application JS cannot register a second listener.
  const toggle = document.getElementById("swl-theme-toggle");
  const form = document.getElementById("swl-theme-form");
  const feedback = document.getElementById("swl-theme-feedback");
  const guestKey = "seisweblog.guestTheme";
  const isTheme = v => v === "dark" || v === "light";
  const currentTheme = () => root.getAttribute("data-bs-theme") === "light" ? "light" : "dark";
  const showFeedback = message => {
    if (!feedback) return;
    feedback.textContent = message;
    feedback.hidden = !message;
  };
  function updateControl(theme) {
    if (!toggle) return;
    const target = theme === "dark" ? "Day" : "Night";
    toggle.dataset.theme = theme;
    toggle.title = "Switch to " + target.toLowerCase() + " mode";
    toggle.setAttribute("aria-label", toggle.title);
    const icon = toggle.querySelector(".theme-icon i");
    if (icon) {
      icon.classList.toggle("fa-sun", theme === "dark");
      icon.classList.toggle("fa-moon", theme === "light");
    }
    const label = toggle.querySelector(".swl-theme-label");
    if (label) label.textContent = target;
  }
  function applyTheme(theme) {
    if (!isTheme(theme)) return;
    // Existing Bokeh/Plotly theme observers watch this attribute.
    if (root.getAttribute("data-bs-theme") !== theme) root.setAttribute("data-bs-theme", theme);
    document.body.classList.toggle("bg-dark", theme === "dark");
    document.body.classList.toggle("bg-light", theme === "light");
    updateControl(theme);
  }

  if (toggle) {
    if (!form) {
      // Anonymous pages have no user settings record; store a separate local preference.
      try {
        const stored = localStorage.getItem(guestKey);
        if (isTheme(stored)) applyTheme(stored);
      } catch (_) {}
    }
    applyTheme(currentTheme());
    let busy = false;
    toggle.addEventListener("click", async () => {
      if (busy) return;
      showFeedback("");
      const previous = currentTheme();
      const next = previous === "dark" ? "light" : "dark";
      if (!form) {
        applyTheme(next);
        try { localStorage.setItem(guestKey, next); } catch (_) {}
        return;
      }
      const token = form.querySelector('input[name="csrfmiddlewaretoken"]')?.value;
      if (!token) {
        showFeedback("Cannot save theme: the security token is missing. Reload this page.");
        return;
      }
      busy = true;
      toggle.disabled = true;
      toggle.setAttribute("aria-busy", "true");
      applyTheme(next);
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 15000);
      try {
        const response = await fetch(form.action, {
          method:"POST", credentials:"same-origin", cache:"no-store",
          headers:{"X-CSRFToken":token, "Accept":"application/json"},
          body:new URLSearchParams({theme:next, csrfmiddlewaretoken:token}),
          signal:controller.signal
        });
        if (response.redirected || response.status === 401 || response.status === 403) {
          throw new Error("Theme could not be saved. Your session may have expired; reload or sign in.");
        }
        const data = await response.json();
        if (!response.ok || data.ok !== true || data.theme !== next) {
          throw new Error("Theme preference was not confirmed. Reload to verify the saved preference.");
        }
      } catch (error) {
        applyTheme(previous);
        showFeedback(error instanceof Error && /^(Theme )/.test(error.message) ? error.message :
          "Could not confirm the theme preference. Reload to verify it and try again.");
      } finally {
        clearTimeout(timer);
        busy = false;
        toggle.disabled = false;
        toggle.removeAttribute("aria-busy");
      }
    });
    // Keep the label and body class consistent even when another module changes the theme.
    new MutationObserver(() => applyTheme(currentTheme())).observe(root, {
      attributes:true, attributeFilter:["data-bs-theme"]
    });
  }

  const account = document.getElementById("swl-account");
  if (account) {
    const summary = account.querySelector("summary");
    document.addEventListener("click", event => {
      if (account.open && !account.contains(event.target)) account.open = false;
    });
    document.addEventListener("focusin", event => {
      if (account.open && !account.contains(event.target)) account.open = false;
    });
    document.addEventListener("keydown", event => {
      if (event.key === "Escape" && account.open) {
        account.open = false;
        if (summary) summary.focus();
        event.preventDefault();
      }
    });
  }

  // Mark a page in both menus; choose the most specific same-origin route.
  const links = Array.from(document.querySelectorAll(
    "#swl-navbar .swl-quick-link, #sidebarOffcanvas .nav-link"
  ));
  const normalized = path => path.replace(/\/+$/, "") || "/";
  const current = normalized(location.pathname);
  const candidates = links.map(link => {
    const raw = link.getAttribute("href");
    if (!raw || raw.startsWith("#")) return null;
    try {
      const url = new URL(raw, location.href);
      const path = normalized(url.pathname);
      if (url.origin !== location.origin || path === "/") return null;
      if (current === path || current.startsWith(path + "/")) return {link,path};
    } catch (_) {}
    return null;
  }).filter(Boolean);
  const matchLength = Math.max(0, ...candidates.map(item => item.path.length));
  for (const link of links) {
    const match = matchLength > 0 && candidates.some(item => item.link === link && item.path.length === matchLength);
    link.classList.toggle("active", match);
    if (match) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
})();
