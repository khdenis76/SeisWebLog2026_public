"""Install SPS timestamp options without replacing existing SeisWebLog modules."""
import argparse
import ast
from datetime import datetime
from pathlib import Path
import re
import shutil
import sys


HERE = Path(__file__).resolve().parent

UI = """
                    <!-- SPS RECEIVER TIMESTAMP -->
                    <div class="p-3 rounded mb-4"
                         style="background: var(--bs-secondary-bg);">
                        <h6 class="fw-semibold mb-3">Receiver Timestamp</h6>
                        <label class="form-label fw-semibold" for="sps-timestamp-source">
                            Date/time source
                        </label>
                        <select class="form-select border-info" id="sps-timestamp-source"
                                name="timestamp_source">
                            <option value="first_shot" selected>First production shot (shooting template, estimated)</option>
                            <option value="deployment">Deployment time</option>
                            <option value="recovery">Recovery time</option>
                        </select>
                        <div class="form-text">
                            First shot uses the earliest eligible source shot within each receiver's
                            deployment window and shooting-template sail lines. No substitute time is
                            exported when a shot cannot be found.
                        </div>
                        <label class="form-label fw-semibold mt-3" for="sps-start-year">
                            SPS survey start year (optional)
                        </label>
                        <input class="form-control" id="sps-start-year" name="sps_start_year"
                               type="number" min="1900" max="2200" step="1" placeholder="e.g. 2026">
                        <div class="form-text">
                            Enter the original survey start year for continuous SPS day counts across New Year.
                            Leave blank for ordinary calendar-year day numbers.
                        </div>
                    </div>

"""


def replace_once(s, old, new, name):
    if s.count(old) != 1:
        raise ValueError(f"Unexpected {name}: expected one matching code section. Nothing was installed.")
    return s.replace(old, new, 1)


def re_once(s, pattern, replacement, name):
    s, count = re.subn(pattern, replacement, s, flags=re.MULTILINE)
    if count != 1:
        raise ValueError(f"Unexpected {name}: expected one matching code section. Nothing was installed.")
    return s


def patch_function(src, name, fn):
    tree = ast.parse(src)
    matches = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name]
    if len(matches) != 1:
        raise ValueError(f"Cannot identify {name} uniquely. Nothing was installed.")
    node = matches[0]
    lines = src.splitlines(keepends=True)
    start, end = node.lineno - 1, node.end_lineno
    return "".join(lines[:start]) + fn("".join(lines[start:end])) + "".join(lines[end:])


def patch_fetch(src):
    if re.search(r"\bTimeStamp1\b", src):
        return src
    return re_once(src, r"(?m)^([ \t]*)TimeStamp,[ \t]*$",
                   r"\1TimeStamp,\n\1TimeStamp1,", "DSR fetch timestamp")


def patch_export(src):
    if "resolve_sps_timestamps" in src:
        return src
    # Add arguments without touching header-reader, filename, geometry, or record formatting.
    src = re_once(src, r"^([ \t]*)coord_unit=None,[ \t]*$",
                  r'\1coord_unit=None,\n\1timestamp_source="deployment",\n\1sps_start_year=None,',
                  "export signature")
    src = replace_once(src, '        if not selected_lines:\n',
                       '        from .sps_timestamp import (\n'
                       '            SPSTimestampError, parse_utc, resolve_sps_timestamps, sps_time_fields,\n'
                       '        )\n\n        if not selected_lines:\n', "export start")
    src = replace_once(src, 'pd.to_datetime(df["TimeStamp"], errors="coerce")',
                       'parse_utc(df["TimeStamp"])', "deployment timestamp parsing")
    src = replace_once(src, 'pd.to_datetime(df.get("TS"), errors="coerce")',
                       'parse_utc(df["TS"])', "merged timestamp parsing")
    original = (
        '        df["JDay"] = df["TS"].dt.strftime("%j").astype(int)\n'
        '        df["Hour"] = df["TS"].dt.hour.astype(int)\n'
        '        df["Minute"] = df["TS"].dt.minute.astype(int)\n'
        '        df["Second"] = df["TS"].dt.second.astype(int)\n'
    )
    src = replace_once(src, original, "", "original exported time fields")
    # All output rows have their final coordinates at this point; resolve all
    # times before any file is written, including split-by-line export.
    anchor = "        def format_z(val):\n"
    calculation = (
        '        try:\n'
        '            df["SPS_TS"] = resolve_sps_timestamps(self.db_path, df, timestamp_source)\n'
        '            df["JDay"], df["Hour"], df["Minute"], df["Second"] = sps_time_fields(\n'
        '                df["SPS_TS"], sps_start_year\n'
        '            )\n'
        '        except SPSTimestampError as exc:\n'
        '            return {"ok": False, "message": str(exc), "files": [], "errors": {}}\n\n'
    )
    src = replace_once(src, anchor, calculation + anchor, "export record construction")
    return src


def patch_view(src):
    if "timestamp_source=" in src:
        return src
    src = re_once(
        src, r"^([ \t]*)z_unit=z_unit,[ \t]*$",
        r'\1z_unit=z_unit,\n'
        r'\1timestamp_source=(request.POST.get("timestamp_source") or "deployment").strip(),\n'
        r'\1sps_start_year=(request.POST.get("sps_start_year") or "").strip(),',
        "SPS view call"
    )
    return src


def patch_modal(src):
    if 'name="timestamp_source"' in src:
        return src
    # Insert directly before the format block. Do not replace any existing UI.
    return re_once(
        src, r"^([ \t]*<!-- =+ -->\n[ \t]*<!-- FORMAT -->\n[ \t]*<!-- =+ -->)",
        lambda m: UI.lstrip("\n") + m.group(0), "SPS format UI"
    )


def read_text(path):
    raw = path.read_bytes()
    encoding = "utf-8-sig" if raw.startswith(b"\xef\xbb\xbf") else "utf-8"
    eol = "\r\n" if b"\r\n" in raw else "\n"
    return raw.decode(encoding).replace("\r\n", "\n"), encoding, eol


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path, help="SeisWebLog root, containing rov/")
    p.add_argument("--dry-run", action="store_true")
    opt = p.parse_args()
    root = opt.root.resolve()

    changes = {
        "rov/dsrclass.py": lambda s: patch_function(
            patch_function(s, "_fetch_dsr_for_lines", patch_fetch),
            "export_dsr_lines_to_sps", patch_export
        ),
        "rov/views.py": lambda s: patch_function(s, "export_dsr_to_sps", patch_view),
        "rov/templates/rov/modals/export_to_sps_modal.html": patch_modal,
    }
    generated = {}
    for rel, patch in changes.items():
        path = root / rel
        if not path.is_file():
            raise FileNotFoundError(f"Missing {path}. Nothing was installed.")
        old, enc, eol = read_text(path)
        new = patch(old)
        if rel.endswith(".py"):
            ast.parse(new, filename=rel)
        if old != new:
            generated[path] = new.replace("\n", eol).encode(enc)
    helper = root / "rov/sps_timestamp.py"
    helper_content = (HERE / "rov/sps_timestamp.py").read_bytes()
    ast.parse(helper_content, filename=str(helper))
    if not helper.is_file() or helper.read_bytes() != helper_content:
        if helper.is_file() and "Read-only SPS receiver timestamp calculation" not in helper.read_text(encoding="utf-8"):
            raise ValueError(f"Existing unrelated helper at {helper}. Nothing was installed.")
        generated[helper] = helper_content

    if not generated:
        print("SPS timestamp options are already installed.")
        return

    print("Files to update:")
    for path in generated:
        print("  " + str(path.relative_to(root)))
    if opt.dry_run:
        print("Dry run passed. No files modified.")
        return

    backup = root / ("sps_timestamp_backup_" + datetime.now().strftime("%Y%m%d_%H%M%S_%f"))
    for path in generated:
        if path.exists():
            dest = backup / path.relative_to(root)
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, dest)
    written = []
    try:
        for path, data in generated.items():
            written.append(path)
            path.write_bytes(data)
    except Exception:
        for path in written:
            saved = backup / path.relative_to(root)
            if saved.exists():
                shutil.copy2(saved, path)
            elif path.exists():
                path.unlink()
        raise

    print(f"Installed. Original files backed up in {backup}. Restart SeisWebLog.")
    print("No project database or SPS header file was modified.")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"Installation stopped: {e}", file=sys.stderr)
        sys.exit(1)
