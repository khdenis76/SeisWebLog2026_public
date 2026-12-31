#!/usr/bin/env python3
r"""SeisWebLog: fit Source QC to the desktop viewport; keep scrolling in its tables.

Run from the SeisWebLog project directory:
    myenv\Scripts\python.exe install_source_compact_height.py
Or supply the project directory as the first argument.

Only adds two Source-local static assets and their references in source_home.html.
No database, views, imports, data, sorting, QC logic or report code are changed.
"""
from __future__ import annotations

import argparse
import datetime
import os
import re
import shutil
import sys
from pathlib import Path

CSS = r"""/* Source QC viewport fit. Scoped to the desktop Source workspace. */
@media (min-width: 1200px) {
  #source-workspace.swl-source-compact .swl-source-grid {
    height: var(--source-compact-height, var(--source-pane-height));
    grid-template-rows: minmax(0, 1fr);
    box-sizing: border-box;
  }

  #source-workspace.swl-source-compact .swl-source-pane-tools,
  #source-workspace.swl-source-compact .swl-source-qc-toolbar {
    min-height: 28px;
  }
  #source-workspace.swl-source-compact .swl-source-production-panel {
    min-height: 0;
  }
  #source-workspace.swl-source-compact .swl-source-production-panel > .swl-source-panel-header {
    min-height: 33px;
    padding: 2px 8px;
  }

  /* The existing outer scroll area is only a fallback for exceptionally short
     screens / wrapped controls. On normal desktops it has no overflow. */
  #source-workspace.swl-source-compact #source-production-scroll:not([hidden]) {
    display: flex;
    flex-direction: column;
    min-height: 0;
    min-width: 0;
    overflow: auto;
  }
  #source-workspace.swl-source-compact #sourceTab,
  #source-workspace.swl-source-compact #source-production-scroll > .swl-source-totals {
    flex: 0 0 auto;
  }
  #source-workspace.swl-source-compact #sourceTab {
    padding: 3px 7px;
  }
  #source-workspace.swl-source-compact #sourceTab .nav-link {
    padding-block: 4px;
  }
  #source-workspace.swl-source-compact #source-production-scroll > .swl-source-totals {
    padding: 4px 8px 0;
  }
  #source-workspace.swl-source-compact .swl-source-totals-label {
    margin-bottom: 3px;
  }
  #source-workspace.swl-source-compact .swl-source-kpi {
    min-height: 61px;
    padding: 4px 6px;
    gap: 2px;
  }
  #source-workspace.swl-source-compact .swl-source-kpi strong {
    font-size: clamp(16px, 1.3vw, 23px);
  }

  /* Each active production tab consumes whatever height remains after the
     header, tabs, KPI cards and controls. Hidden Bootstrap tabs stay hidden. */
  #source-workspace.swl-source-compact #sourceTabContent,
  #source-workspace.swl-source-compact #sourceTabContent > .tab-pane.active,
  #source-workspace.swl-source-compact #shots-pane > .swl-source-table-frame,
  #source-workspace.swl-source-compact #shot-summary-container,
  #source-workspace.swl-source-compact #mfa-pane > .swl-source-mfa,
  #source-workspace.swl-source-compact #mfa-pane .swl-source-mfa-body {
    display: flex;
    flex-direction: column;
    flex: 1 1 0;
    min-width: 0;
    min-height: 0;
  }
  #source-workspace.swl-source-compact #sourceTabContent {
    padding: 5px 8px 6px;
  }
  #source-workspace.swl-source-compact #sourceTabContent .swl-source-toolbar,
  #source-workspace.swl-source-compact #sourceTabContent .swl-source-file,
  #source-workspace.swl-source-compact #sourceTabContent .swl-source-footer {
    flex: 0 0 auto;
  }
  #source-workspace.swl-source-compact #sourceTabContent .swl-source-toolbar {
    padding-bottom: 4px;
  }
  #source-workspace.swl-source-compact #sourceTabContent .swl-source-footer {
    padding-top: 4px;
  }
  #source-workspace.swl-source-compact #sourceTabContent .swl-source-file {
    margin-bottom: 4px;
  }
  #source-workspace.swl-source-compact #sourceTabContent :is(
    .table-scroll.swl-source-data-scroll,
    .shot-summary-wrap,
    .mfa-table-wrap
  ) {
    flex: 1 1 0;
    height: auto;
    max-height: none;
    min-height: 100px;
    min-width: 0;
    overflow: auto;
    overscroll-behavior: contain;
    scrollbar-width: thin;
  }
  #source-workspace.swl-source-compact #sourceTabContent
    :is(#sps-table, #st-sailline-summary-table, .mfa-files-table) :is(th,td) {
    padding-block: 3px;
  }

  /* ST Compare: avoid a second vertical scrollbar around the right table.
     Other QC pages keep their original independent scrolling for plots. */
  #source-workspace.swl-source-compact #source-qc-scroll:has(#line-summary.active #st-compare-pane.active) #sourceQcTabsContent,
  #source-workspace.swl-source-compact #source-qc-scroll:has(#line-summary.active #st-compare-pane.active) #line-summary.active,
  #source-workspace.swl-source-compact #source-qc-scroll:has(#line-summary.active #st-compare-pane.active) #lineTabsContent,
  #source-workspace.swl-source-compact #st-compare-pane.active,
  #source-workspace.swl-source-compact #st-compare-pane.active > .sps-shot-compare-wrap {
    display: flex;
    flex-direction: column;
    flex: 1 1 0;
    min-width: 0;
    min-height: 0;
  }
  #source-workspace.swl-source-compact #source-qc-scroll:has(#line-summary.active #st-compare-pane.active) {
    display: flex;
    flex-direction: column;
  }
  #source-workspace.swl-source-compact #source-qc-scroll:has(#line-summary.active #st-compare-pane.active) #lineTabs,
  #source-workspace.swl-source-compact #source-qc-scroll:has(#line-summary.active #st-compare-pane.active) #source-plot-scope,
  #source-workspace.swl-source-compact #st-compare-pane.active > :not(.sps-shot-compare-wrap) {
    flex: 0 0 auto;
  }
  #source-workspace.swl-source-compact #source-qc-scroll:has(#line-summary.active #st-compare-pane.active) #lineTabs {
    margin-bottom: 6px !important;
  }
  #source-workspace.swl-source-compact #st-compare-pane.active .sps-shot-compare-scroll {
    height: auto;
    max-height: none;
    min-height: 100px;
    flex: 1 1 0;
    overflow: auto;
    overscroll-behavior: contain;
    scrollbar-width: thin;
  }
}
"""

JS = r"""/* Source QC compact desktop height, independent of the existing splitter. */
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
"""

CSS_PATH = Path("source/static/source/css/source_compact_height.css")
JS_PATH = Path("source/static/source/js/sourceCompactHeight.js")
HOME_PATH = Path("source/templates/source/source_home.html")
CSS_LINK = """    <link rel="stylesheet" href="{% static 'source/css/source_compact_height.css' %}?v=1">"""
JS_LINK = """    <script type="module" src="{% static 'source/js/sourceCompactHeight.js' %}?v=1"></script>"""


def add_to_block(template: str, block: str, reference: str, asset: str) -> str:
    if asset in template:
        return template
    match = re.search(
        r"({%\s*block\s+" + re.escape(block) + r"\s*%})(.*?)({%\s*endblock(?:\s+" + re.escape(block) + r")?\s*%})",
        template,
        flags=re.S,
    )
    if not match:
        raise ValueError(f"Expected Django template block '{block}' not found.")
    return template[:match.start(3)] + reference + "\n" + template[match.start(3):]


def atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".source-compact.tmp")
    try:
        tmp.write_bytes(data)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", nargs="?", default=".", help="SeisWebLog project directory")
    parser.add_argument("--dry-run", action="store_true", help="Check compatibility without writing files")
    args = parser.parse_args()
    project = Path(args.project).resolve()
    home = project / HOME_PATH
    existing_css = project / "source/static/source/css/source_workspace.css"
    existing_card = project / "source/templates/source/cards/source_production_card.html"
    if not home.is_file() or not existing_css.is_file() or not existing_card.is_file():
        print("ERROR: modern Source QC files not found. Run from the SeisWebLog root.", file=sys.stderr)
        return 1
    original = home.read_bytes()
    try:
        template = original.decode("utf-8-sig")
        card = existing_card.read_text(encoding="utf-8-sig")
        for marker in ("source-workspace", "source-workspace-grid", "source-production-scroll"):
            if marker not in template:
                raise ValueError(f"Modern workspace marker missing: {marker}")
        for marker in ("sourceTabContent", "shots-pane", "summary-pane", "mfa-pane"):
            if marker not in card:
                raise ValueError(f"Production layout marker missing: {marker}")
        updated = add_to_block(template, "extra_head", CSS_LINK, "source/css/source_compact_height.css")
        updated = add_to_block(updated, "extra_js", JS_LINK, "source/js/sourceCompactHeight.js")
    except (UnicodeError, ValueError) as exc:
        print(f"ERROR: {exc}. No changes made.", file=sys.stderr)
        return 1
    # Preserve original BOM and line endings.
    if original.startswith(b"\xef\xbb\xbf"):
        updated_bytes = b"\xef\xbb\xbf" + updated.encode("utf-8")
    else:
        updated_bytes = updated.encode("utf-8")
    if b"\r\n" in original:
        updated_bytes = updated_bytes.replace(b"\r\n", b"\n").replace(b"\n", b"\r\n")
    files = {HOME_PATH: updated_bytes, CSS_PATH: CSS.encode("utf-8"), JS_PATH: JS.encode("utf-8")}
    changes = {rel: data for rel, data in files.items()
               if not (project / rel).exists() or (project / rel).read_bytes() != data}
    if not changes:
        print("Source QC compact height is already installed.")
        return 0
    for rel in changes:
        print("Would update:" if args.dry_run else "Updating:", rel)
    if args.dry_run:
        return 0
    stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    backup = project / "_swl_backups" / f"source_compact_height_{stamp}"
    previous = {}
    try:
        for rel in changes:
            path = project / rel
            previous[rel] = path.read_bytes() if path.exists() else None
            if path.exists():
                dest = backup / rel
                dest.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(path, dest)
        for rel, data in changes.items():
            atomic_write(project / rel, data)
    except OSError as exc:
        print(f"ERROR: {exc}. Attempting to restore previous files.", file=sys.stderr)
        for rel, data in previous.items():
            try:
                if data is None:
                    (project / rel).unlink(missing_ok=True)
                else:
                    atomic_write(project / rel, data)
            except OSError as restore_exc:
                print(f"Restore failed for {rel}: {restore_exc}", file=sys.stderr)
        return 1
    print(f"Backup: {backup}")
    print("Installed. Restart SeisWebLog and press Ctrl+F5 in the browser.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
