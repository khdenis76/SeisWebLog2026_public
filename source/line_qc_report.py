"""Selected SPS sail-line reports; reuse Source QC data, colour palette and plot builders."""
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
import base64
import html
import json
import logging
import math
import sqlite3

logger = logging.getLogger(__name__)


class ReportError(ValueError):
    pass


@dataclass
class Section:
    title: str
    sail: str = ""
    note: str = ""
    item: dict | None = None
    headers: list = field(default_factory=list)
    rows: list = field(default_factory=list)
    code_index: int | None = None
    row_colors: list = field(default_factory=list)
    pdf_columns: list | None = None
    # More compact, field-by-field comparison for PDF while HTML retains detailed rows.
    pdf_summary: tuple | None = None
    map_aspect: bool = False


def _ro(db_path):
    conn = sqlite3.connect(Path(db_path).resolve().as_uri()+"?mode=ro", uri=True, timeout=60)
    conn.row_factory = sqlite3.Row
    return conn


def selected_lines(conn, ids):
    placeholders = ",".join("?" for _ in ids)
    rows = conn.execute(f"SELECT ID, SailLine, Line, Seq, Attempt, Vessel_FK FROM SLSolution "
                        f"WHERE ID IN ({placeholders}) ORDER BY Line, Seq, Attempt, ID", ids).fetchall()
    if len(rows) != len(ids):
        raise ReportError("Some selected SPS rows no longer exist. Refresh the Source list.")
    lines = [dict(row) for row in rows]
    for line in lines:
        if not line["SailLine"] or line["Line"] is None:
            raise ReportError("A selected SPS row has no valid line identifier.")
    try:
        fleet = dict(conn.execute("SELECT id, vessel_name FROM project_fleet").fetchall())
    except sqlite3.Error:
        fleet = {}
    for line in lines:
        line["Vessel"] = fleet.get(line["Vessel_FK"], "Not assigned")
    return lines


def find_logo(db_path):
    root = Path(__file__).resolve().parents[1]
    candidates = [root/"baseproject/static/baseproject/images/2024_TGS_logo_blue.png",
                  root/"logos/2024_TGS_logo_blue.png",
                  Path(db_path).parent.parent/"logos/2024_TGS_logo_blue.png"]
    try:
        from django.contrib.staticfiles import finders
        found = finders.find("baseproject/images/2024_TGS_logo_blue.png")
        if found:
            candidates.insert(0,Path(found))
    except Exception:
        pass
    return next((p for p in candidates if p.is_file()), None)


def fmt(value, decimals=None):
    if value is None:
        return "—"
    if isinstance(value, float):
        if not math.isfinite(value):
            return "—"
        return f"{value:.{decimals}f}" if decimals is not None else f"{value:g}"
    return str(value)



def report_sail_label(meta, sail=""):
    """Full active sail-line code; shared pages describe the selection."""
    if sail:
        return "Sail line " + str(sail)
    ids = [str(r["SailLine"]) for r in meta["lines"]]
    if len(ids) == 1:
        return "Sail line " + ids[0]
    if len(ids) <= 3:
        return "Sail lines " + ", ".join(ids)
    return f"{len(ids)} selected sail lines — see Contents"

def _duration(value):
    if value is None:
        return "—"
    seconds = round(value)
    return f"{seconds//3600:02d}:{seconds//60%60:02d}:{seconds%60:02d}"


def _statistics(db, scope, geometry, gun_qc, dark, tide):
    from .line_qc_details import line_statistics
    details, _ = line_statistics(db,scope,geometry,gun_qc,dark=dark,apply_tide=tide)
    sail_stats = details["sails"][0] if details["sails"] else {}
    note = (f"First recorded SP: {fmt(sail_stats.get('fsp'))} | Last recorded SP: {fmt(sail_stats.get('lsp'))}.\n"
            f"Records {details['total']:,} | Unique SP {details['unique_points']:,} | "
            f"Production {details['production']:,} | Non-production {details['nonprod']:,} | "
            f"Kill {details['kill']:,} | Other {details['other']:,}.\n"
            f"Start UTC: {fmt(details['start'])} | End UTC: {fmt(details['end'])} | Elapsed { _duration(details['elapsed']) }.\n"
            f"Production start UTC: {fmt(details['prod_start'])} | End UTC: {fmt(details['prod_end'])} | "
            f"Duration {_duration(details['prod_duration'])}. Invalid timestamps: {details['invalid_time']:,}.\n"
            + details["classification"] + "\n" + details["note"] + "\n" + details["tide"] + "\n" + details["offset"]
            + "\nPoint codes: " + ", ".join(f"{c['code'] or '(blank)'}: {c['count']}" for c in details["codes"]))
    rows = [[m["label"],m["unit"],m["n"],*[fmt(m[k],m["decimals"]) for k in ("min","max","avg","std")],
             fmt(m.get("in_spec"),1)] for m in details["metrics"]]
    return Section("Statistics",scope.sail_line,note,
                   headers=["Measurement","Unit","N","Min","Max","Avg","STD","In spec (%)"],rows=rows)


def _st_compare(db,scope):
    """Reuse the application's existing SPS/ST comparison, not a second tolerance rule."""
    try:
        with closing(_ro(db)) as conn:
            n = conn.execute("SELECT count(*) FROM SHOT_TABLE WHERE nav_line_code=?",(scope.sail_line,)).fetchone()[0]
        if not n:
            return Section("Shot Table vs SPS",scope.sail_line,"No SHOT TABLE records loaded for this sail line.")
        from .source_data import SourceData
        class ReadOnlySourceData(SourceData):
            def _connect(self):
                return _ro(self.db_path)
        rows = ReadOnlySourceData(db).get_sps_shot_compare_by_sailline(scope.sail_line)
        if not rows:
            return Section("Shot Table vs SPS",scope.sail_line,"No SPS records available for comparison.")
        fields = [key for key in rows[0] if key.startswith("diff_") and key != "diff_total"]
        mismatches = [(item, [key[5:] for key in fields if item.get(key)]) for item in rows]
        def result(count):
            return "FAIL" if count > 0 else "PASS"
        counts = []
        for key in fields:
            n_diff = sum(bool(r.get(key)) for r in rows)
            counts.append([key[5:], n_diff, result(n_diff)])
        failed = sum(bool(bad) for _,bad in mismatches)
        passed = len(rows)-failed
        total = sum(len(bad) for _,bad in mismatches)
        note = (f"SPS/ST comparison rows: {len(rows):,} | SHOT TABLE records: {n:,} | "
                f"PASS: {passed:,} | FAIL: {failed:,} | Total field differences: {total:,}. "
                "PASS = zero differences; FAIL = one or more differences. "
                "Missing matching SHOT records are flagged by the existing comparison rules. "
                "Counts are over comparison rows (not necessarily unique shot points).")
        return Section("Shot Table vs SPS",scope.sail_line,note,
            headers=["SPS SP","ST SP","SPS PointCode","ST PointCode","Number of differences","Status","Fields differing"],
            rows=[[fmt(r.get("sps_Point")),fmt(r.get("shot_nav_station")),fmt(r.get("sps_PointCode")),
                   fmt(r.get("shot_post_point_code")),len(bad),result(len(bad)),", ".join(bad) or "—"]
                  for r,bad in mismatches],
            pdf_summary=(["Field","Number of differences","Status"],counts))
    except (sqlite3.Error, KeyError, TypeError, ValueError):
        logger.exception("Source report ST comparison unavailable")
        return Section("Shot Table vs SPS",scope.sail_line,"Shot Table vs SPS comparison unavailable. Check the SHOT TABLE import and schema.")


def build_sections(db, lines, geometry, gun_qc, *, dark=False, tide=True, map_context=None):
    from .line_qc_plots import ShotScope, depth_plot, offsets_plot, timing_plot
    from .line_qc_report_map import load_survey_preplot, load_template_links, survey_line_map
    if map_context is None:
        map_context = (load_survey_preplot(db), load_template_links(db))
    survey_preplot, template_links = map_context
    out=[]
    for row in lines:
        scope=ShotScope(int(row["Line"]),"sail",str(row["SailLine"]))
        def add_plot(title, builder, map_aspect=False):
            try:
                item,note=builder()
                out.append(Section(title,scope.sail_line,note,item=item,map_aspect=map_aspect))
            except (ValueError,TypeError,AttributeError,sqlite3.Error,RuntimeError):
                logger.exception("Source report: %s unavailable for %s",title,scope.sail_line)
                out.append(Section(title,scope.sail_line,"Plot unavailable. Check required source data and project QC settings."))
        # Each sail-line chapter starts with the survey context.
        add_plot("Line Map",lambda:survey_line_map(db,scope,survey_preplot,dark=dark,template_links=template_links),True)
        try:
            out.append(_statistics(db,scope,geometry,gun_qc,dark,tide))
        except (ValueError,TypeError,AttributeError,sqlite3.Error):
            logger.exception("Source report line statistics unavailable")
            out.append(Section("Statistics",scope.sail_line,"Statistics unavailable; check SPS data and project settings."))
        add_plot("Gun & Water Depth / Tide",lambda:depth_plot(db,scope,gun_qc,dark=dark,apply_tide=tide))
        add_plot("Easting / Northing / Radial offsets",lambda:offsets_plot(db,scope,gun_qc,float(geometry.sl_heading),group="horizontal",dark=dark))
        add_plot("Inline / Xline offsets",lambda:offsets_plot(db,scope,gun_qc,float(geometry.sl_heading),group="inline",dark=dark))
        add_plot("Shot Timing / Shot interval",lambda:timing_plot(db,scope,dark=dark))
        out.append(_st_compare(db,scope))
    return out


def collect_reports(project, ids, user_name, *, dark=False, tide=True):
    """Yield one independent report at a time, sharing survey context across the batch."""
    from core.projectdb import ProjectDB
    from .line_qc_report_map import load_survey_preplot, load_template_links
    db = Path(project.db_path)
    if not db.is_file():
        raise ReportError("The active project database is unavailable.")
    with closing(_ro(db)) as conn:
        before=conn.execute("PRAGMA data_version").fetchone()[0]
        lines=selected_lines(conn,ids)
        pdb=ProjectDB(db)
        main=pdb.get_main()
        geometry=pdb.get_geometry()
        gun_qc=pdb.get_gun_qc()
        meta={"project":project.name,"client":getattr(main,"client",""),"contractor":getattr(main,"contractor",""),
              "location":getattr(main,"location",""),"epsg":getattr(main,"epsg",""),"prepared_by":user_name,
              "created":datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
              "logo":find_logo(db),"tide":tide}
        def check_version():
            if conn.execute("PRAGMA data_version").fetchone()[0]!=before:
                raise ReportError("Project data changed during report generation. Please try again when uploads finish.")
        map_context=(load_survey_preplot(db),load_template_links(db))
        check_version()
        for line in lines:
            check_version()
            sections=build_sections(db,[line],geometry,gun_qc,dark=dark,tide=tide,map_context=map_context)
            check_version()
            yield dict(meta,lines=[line]),sections
            # A change during PDF/HTML rendering also invalidates the whole batch.
            check_version()
            del sections


def collect(project, ids, user_name, *, dark=False, tide=True):
    """Compatibility helper for callers expecting one metadata/section pair."""
    meta, sections = None, []
    for line_meta, line_sections in collect_reports(project,ids,user_name,dark=dark,tide=tide):
        if meta is None:
            meta = dict(line_meta,lines=[])
        meta["lines"].extend(line_meta["lines"])
        sections.extend(line_sections)
    if meta is None:
        raise ReportError("Select at least one SPS row.")
    return meta,sections
