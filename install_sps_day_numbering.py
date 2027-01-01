#!/usr/bin/env python3
r"""Add a continuous/calendar-year day selector to ROV SPS Export.
Run from the SeisWebLog root: myenv\Scripts\python.exe install_sps_day_numbering.py
Use --dry-run to check compatibility without writing any files.
"""
from __future__ import annotations

import argparse
import ast
from datetime import datetime
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile

TOKEN = "SWL_SPS_DAY_NUMBERING_V1"
MODAL = Path("rov/templates/rov/modals/export_to_sps_modal.html")
EXPORT_JS = Path("rov/static/rov/js/initExportSpsModal.js")
CONFIG_JS = Path("rov/static/rov/js/initSpsExportConfigs.js")
CONFIG_PY = Path("rov/sps_export_configs.py")
TIMESTAMP = Path("rov/sps_timestamp.py")
DSR = Path("rov/dsrclass.py")
VIEWS = Path("rov/views.py")

OLD_MODAL = '''                        <label class="form-label fw-semibold mt-3" for="sps-start-year">
                            SPS survey start year (optional)
                        </label>
                        <input class="form-control" id="sps-start-year" name="sps_start_year"
                               type="number" min="1900" max="2200" step="1" placeholder="e.g. 2026">
                        <div class="form-text">
                            Enter the original survey start year for continuous SPS day counts across New Year.
                            Leave blank for ordinary calendar-year day numbers.
                        </div>'''
NEW_MODAL = '''                        <!-- SWL_SPS_DAY_NUMBERING_V1 -->
                        <label class="form-label fw-semibold mt-3" for="sps-day-mode">
                            SPS day numbering
                        </label>
                        <select class="form-select border-info" id="sps-day-mode" name="sps_day_mode">
                            <option value="continuous" selected>Continuous across New Year (SEG standard)</option>
                            <option value="calendar">Calendar year — restart at 001 on 1 January</option>
                        </select>
                        <div id="sps-day-year-group">
                            <label class="form-label fw-semibold mt-2" for="sps-start-year">Survey start year (override)</label>
                            <input class="form-control" id="sps-start-year" name="sps_start_year"
                                   type="number" min="1900" max="2200" step="1"
                                   placeholder="{% if sps_project_start_year %}Automatic: {{ sps_project_start_year }}{% else %}Enter original survey year{% endif %}"
                                   data-project-year="{{ sps_project_start_year|default:'' }}">
                            <div class="form-text">
                                {% if sps_project_start_year %}Leave blank to use project start year {{ sps_project_start_year }}.{% else %}Set the project start date or enter the original survey year.{% endif %}
                                The day count continues through 31 December without resetting.
                            </div>
                        </div>
                        <div id="sps-day-calendar-warning" class="alert alert-warning py-2 mt-2 mb-0 d-none" role="note">
                            Calendar mode restarts at 001 each January. This is a client-specific
                            convention, not the SEG continuous-day rule. SPS records do not contain
                            a separate year field; use year-specific delivery files where possible.
                        </div>'''

UI_CODE = '''    // SWL_SPS_DAY_NUMBERING_V1
    const dayMode = document.getElementById("sps-day-mode");
    const startYear = document.getElementById("sps-start-year");
    const yearGroup = document.getElementById("sps-day-year-group");
    const calendarWarning = document.getElementById("sps-day-calendar-warning");
    function syncSpsDayMode() {
        const calendar = dayMode?.value === "calendar";
        yearGroup?.classList.toggle("d-none", calendar);
        calendarWarning?.classList.toggle("d-none", !calendar);
        if (startYear) {
            startYear.disabled = calendar;
            startYear.required = !calendar && !startYear.dataset.projectYear;
        }
    }
    dayMode?.addEventListener("change", syncSpsDayMode);
    modalEl.addEventListener("show.bs.modal", syncSpsDayMode);
    syncSpsDayMode();

'''

TIMESTAMP_CODE = '''# SWL_SPS_DAY_NUMBERING_V1
def project_sps_start_year(start_project):
    """The stored survey start date, never the computer's current year."""
    try:
        # project_main.start_project is stored as ISO YYYY-MM-DD.
        value = str(start_project or "").strip()
        year = datetime.strptime(value, "%Y-%m-%d").year
        return str(year) if 1900 <= year <= 2200 else ""
    except (ValueError, TypeError):
        return ""


def resolve_sps_day_options(day_mode, start_year, start_project):
    """Resolve the explicit selection to a validated year (or None).

    No mode preserves existing API behavior, including the historical mixed-year
    safety check. Explicit calendar mode is the operator's chosen reset convention.
    """
    if day_mode is None:
        return None, start_year
    if day_mode not in ("continuous", "calendar"):
        raise SPSTimestampError("Invalid SPS day numbering mode.")
    if day_mode == "calendar":
        return day_mode, None

    year = str(start_year or "").strip() or project_sps_start_year(start_project)
    if len(year) != 4 or not year.isascii() or not year.isdigit() or not 1900 <= int(year) <= 2200:
        raise SPSTimestampError(
            "Continuous SPS numbering requires the original survey start year (1900–2200). "
            "Set the project start date or enter a year in SPS Export."
        )
    return day_mode, year


def sps_time_fields(timestamps, start_year=None, *, day_mode=None):
    """Format day and HHMMSS from the original UTC timestamps."""
    if day_mode not in (None, "continuous", "calendar"):
        raise SPSTimestampError("Invalid SPS day numbering mode.")
    if day_mode == "calendar":
        # Explicit non-SEG option; day 001 on every January 1, also in mixed-year selections.
        days = timestamps.dt.dayofyear
    elif start_year in (None, ""):
        if day_mode == "continuous":
            raise SPSTimestampError("Enter the original SPS survey start year.")
        # Legacy requests without an explicit mode must not silently reset across years.
        if timestamps.dt.year.nunique() > 1:
            raise SPSTimestampError(
                "Timestamps span calendar years. Enter SPS survey start year for continuous day count."
            )
        days = timestamps.dt.dayofyear
    else:
        try:
            year = int(start_year)
            if not 1900 <= year <= 2200:
                raise ValueError
            day0 = pd.Timestamp(datetime(year, 1, 1, tzinfo=timezone.utc))
        except (ValueError, TypeError, OverflowError) as exc:
            raise SPSTimestampError("Invalid SPS survey start year.") from exc
        days = (timestamps.dt.normalize() - day0).dt.days + 1
    if not days.between(1, 999).all():
        raise SPSTimestampError(
            "SPS day count is outside 001–999. Check the original survey start year."
        )
    return days.astype(int), timestamps.dt.hour.astype(int), timestamps.dt.minute.astype(int), timestamps.dt.second.astype(int)
'''

VIEW_RESOLVE = '''        # SWL_SPS_DAY_NUMBERING_V1
        from .sps_timestamp import SPSTimestampError, resolve_sps_day_options
        try:
            sps_day_mode, sps_start_year = resolve_sps_day_options(
                request.POST.get("sps_day_mode"),
                (request.POST.get("sps_start_year") or "").strip(),
                pdb.get_main().start_project,
            )
        except SPSTimestampError as exc:
            return JsonResponse({"ok": False, "message": str(exc), "files": []}, status=400)

'''

def replace_once(text, old, new, description):
    if text.count(old) != 1:
        raise ValueError(f"Expected one {description}, found {text.count(old)}.")
    return text.replace(old, new, 1)


def patch_modal(text):
    if TOKEN in text:
        if 'name="sps_day_mode"' in text and 'data-project-year=' in text:
            return text
        raise ValueError("Incomplete day numbering modal patch.")
    return replace_once(text, OLD_MODAL, NEW_MODAL, "SPS start-year form block")


def patch_export_js(text):
    if TOKEN in text:
        if 'syncSpsDayMode()' in text and 'startYear.reportValidity()' in text:
            return text
        raise ValueError("Incomplete export UI patch.")
    text = replace_once(text, '    exportBtn.addEventListener("click", async () => {',
                        UI_CODE + '    exportBtn.addEventListener("click", async () => {\n'
                        '        if (startYear && !startYear.disabled && !startYear.reportValidity()) return;',
                        "SPS export click handler")
    return text


def patch_config_js(text):
    if TOKEN in text:
        if '"sps_day_mode"' in text and 'values.sps_day_mode' in text:
            return text
        raise ValueError("Incomplete SPS JSON frontend patch.")
    text = replace_once(text, '"timestamp_source", "sps_start_year", "tide_scope",',
                        '"timestamp_source", "sps_day_mode", "sps_start_year", "tide_scope",',
                        "preset fields")
    return replace_once(text, '        const values = {...defaults, ...settings};',
        '''        const values = {...defaults, ...settings};
        // SWL_SPS_DAY_NUMBERING_V1: old presets used blank year for calendar mode.
        // Preserve that convention; an explicit saved mode always wins.
        if (!Object.prototype.hasOwnProperty.call(settings, "sps_day_mode") &&
            Object.prototype.hasOwnProperty.call(settings, "sps_start_year")) {
            values.sps_day_mode = settings.sps_start_year ? "continuous" : "calendar";
        }''', "preset defaults merger")


def patch_config_py(text):
    if TOKEN in text:
        if '"sps_day_mode": {"continuous", "calendar"}' in text:
            return text
        raise ValueError("Incomplete SPS JSON backend patch.")
    return replace_once(text, '    "timestamp_source": {"deployment", "recovery", "first_shot"},',
        '    "timestamp_source": {"deployment", "recovery", "first_shot"},\n'
        '    # SWL_SPS_DAY_NUMBERING_V1\n'
        '    "sps_day_mode": {"continuous", "calendar"},',
        "preset choice map")


def patch_timestamp(text):
    if TOKEN in text:
        if 'def resolve_sps_day_options(' in text and '*, day_mode=None' in text:
            return text
        raise ValueError("Incomplete timestamp patch.")
    tree = ast.parse(text)
    funcs = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "sps_time_fields"]
    if len(funcs) != 1:
        raise ValueError("Could not locate sps_time_fields.")
    func = funcs[0]
    lines = text.splitlines(keepends=True)
    old = "".join(lines[func.lineno-1:func.end_lineno])
    if 'def sps_time_fields(timestamps, start_year=None):' not in old or 'days = timestamps.dt.dayofyear' not in old or 'days.between(1, 999)' not in old:
        raise ValueError("Unexpected sps_time_fields implementation. No changes made.")
    return "".join(lines[:func.lineno-1]) + TIMESTAMP_CODE + "".join(lines[func.end_lineno:])


def patch_dsr(text):
    if TOKEN in text:
        if 'sps_day_mode=None,' in text and 'day_mode=sps_day_mode' in text:
            return text
        raise ValueError("Incomplete DSR SPS export patch.")
    text = replace_once(text, '            sps_start_year=None,',
        '            sps_start_year=None,\n            sps_day_mode=None,  # SWL_SPS_DAY_NUMBERING_V1',
        "DSR export year parameter")
    return replace_once(text, '                df["SPS_TS"], sps_start_year\n',
        '                df["SPS_TS"], sps_start_year, day_mode=sps_day_mode\n',
        "SPS field calculation")


def edit_function(text, name, fn):
    tree = ast.parse(text)
    found = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name]
    if len(found) != 1:
        raise ValueError(f"Could not uniquely locate {name}.")
    func = found[0]
    lines = text.splitlines(keepends=True)
    return "".join(lines[:func.lineno-1]) + fn("".join(lines[func.lineno-1:func.end_lineno])) + "".join(lines[func.end_lineno:])


def patch_views(text):
    def patch_main(content):
        if 'sps_project_start_year' in content:
            return content
        content = replace_once(content, '    return render(request,\n                  "rov/rovpage.html",',
            '    from .sps_timestamp import project_sps_start_year\n'
            '    return render(request,\n                  "rov/rovpage.html",',
            "ROV main render")
        return replace_once(content, '{"project": project,',
            '{"project": project,\n                   "sps_project_start_year": project_sps_start_year(pdb.get_main().start_project),',
            "ROV template context")
    def patch_export(content):
        if TOKEN in content:
            if 'sps_day_mode=sps_day_mode' in content and 'resolve_sps_day_options(' in content:
                return content
            raise ValueError("Incomplete SPS export view patch.")
        content = replace_once(content, '        result = dsrdb.export_dsr_lines_to_sps(',
            VIEW_RESOLVE + '        result = dsrdb.export_dsr_lines_to_sps(',
            "DSR SPS export call")
        content = replace_once(content,
            '            sps_start_year=(request.POST.get("sps_start_year") or "").strip(),',
            '            sps_start_year=sps_start_year,\n            sps_day_mode=sps_day_mode,',
            "SPS export start-year argument")
        # Surface the effective mode in both the existing success message and JSON metadata.
        content = replace_once(content,
            '            "message": (result.get("message", "SPS export completed.") +',
            '''            "message": (result.get("message", "SPS export completed.") +
                        (f" Day numbering: continuous (survey year {sps_start_year})."
                         if sps_day_mode == "continuous" else
                         " Day numbering: calendar-year reset (client convention)."
                         if sps_day_mode == "calendar" else "") +''', "success message")
        return replace_once(content, '                "unit_factor": result.get("unit_factor"),',
            '                "unit_factor": result.get("unit_factor"),\n'
            '                "sps_day_mode": sps_day_mode,\n'
            '                "sps_start_year": sps_start_year,',
            "SPS response metadata")
    return edit_function(edit_function(text, "rov_main_view", patch_main), "export_dsr_to_sps", patch_export)


PATCHERS = {MODAL: patch_modal, EXPORT_JS: patch_export_js, CONFIG_JS: patch_config_js,
            CONFIG_PY: patch_config_py, TIMESTAMP: patch_timestamp, DSR: patch_dsr, VIEWS: patch_views}


def decode(raw):
    return raw.decode("utf-8-sig").replace("\r\n", "\n")


def encode(raw, value):
    if b"\r\n" in raw:
        value = value.replace("\n", "\r\n")
    return (b"\xef\xbb\xbf" if raw.startswith(b"\xef\xbb\xbf") else b"") + value.encode("utf-8")


def atomic(path, data):
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".swl_sps_day_", delete=False) as f:
            tmp = Path(f.name)
            f.write(data)
        shutil.copymode(path, tmp)
        os.replace(tmp, path)
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", nargs="?", default=".")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    root = Path(args.project).resolve()
    old, changes = {}, {}
    try:
        for path, patch in PATCHERS.items():
            old[path] = (root / path).read_bytes()
            updated = patch(decode(old[path]))
            if path.suffix == ".py":
                compile(updated, str(path), "exec")
            raw = encode(old[path], updated)
            if raw != old[path]:
                changes[path] = raw
    except (OSError, ValueError, SyntaxError) as exc:
        print(f"Installation stopped: {exc}\nNo files changed.", file=sys.stderr)
        return 1
    if not changes:
        print("SPS day numbering selector is already installed.")
        return 0
    for rel in changes:
        print("Would update:" if args.dry_run else "Updating:", rel)
    if args.dry_run:
        return 0
    backup = root / "_swl_backups" / ("sps_day_numbering_" + datetime.now().strftime("%Y%m%d_%H%M%S_%f"))
    written = []
    try:
        for rel in changes:
            if (root / rel).read_bytes() != old[rel]:
                raise ValueError(f"{rel} changed during installation; rerun.")
        for rel in changes:
            dest = backup / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(root / rel, dest)
        for rel, raw in changes.items():
            atomic(root / rel, raw)
            written.append(rel)
    except (OSError, ValueError) as exc:
        print(f"Installation stopped: {exc}. Restoring changed files.", file=sys.stderr)
        for rel in reversed(written):
            try:
                atomic(root / rel, old[rel])
            except OSError as e:
                print(f"Could not restore {rel}: {e}", file=sys.stderr)
        return 1
    print("Installed. Backup:", backup)
    print("Restart SeisWebLog, then press Ctrl+F5.")
    print("Database data and tide calculations are unchanged.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
