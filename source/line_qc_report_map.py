"""Survey-context map for the selected SPS sail line, without plotting source shot clouds."""
from contextlib import closing
import sqlite3
import math

import numpy as np
import pandas as pd

from .line_qc_report import _ro
from .line_qc_plots import _figure_theme, _legend_theme, _shot_times


def _pair(x, y):
    try:
        x, y = float(x), float(y)
        if math.isfinite(x) and math.isfinite(y) and x != 0 and y != 0:
            return x, y
    except (TypeError, ValueError, OverflowError):
        pass
    return None


def _endpoints(row):
    a = _pair(row[1], row[2])
    b = _pair(row[3], row[4])
    return (a, b) if a and b else None


def load_survey_preplot(db):
    """Use the existing summarized SOL/EOL geometry. Reuse it for all report chapters."""
    planned = []
    receivers = []
    notes = []
    with closing(_ro(db)) as conn:
        try:
            summary = conn.execute(
                "SELECT Line, StartX, StartY, EndX, EndY FROM SLPreplot ORDER BY Line"
            ).fetchall()
        except sqlite3.Error:
            summary = []
        for row in summary:
            ends = _endpoints(row)
            if ends:
                planned.append((str(row[0]), *ends))
        # Legacy or unpopulated line summary: derive only the two planned endpoints
        # per line, without sending any source-point arrays to the report.
        if not planned or len(planned) < len(summary):
            try:
                rows = conn.execute("""
                    WITH ordered AS (
                        SELECT Line, X, Y,
                            ROW_NUMBER() OVER (PARTITION BY Line ORDER BY Point, PointIndex) AS first_rank,
                            ROW_NUMBER() OVER (PARTITION BY Line ORDER BY Point DESC, PointIndex DESC) AS last_rank
                        FROM SPPreplot
                        WHERE X IS NOT NULL AND Y IS NOT NULL AND X != 0 AND Y != 0
                    )
                    SELECT Line,
                        MAX(CASE WHEN first_rank=1 THEN X END),
                        MAX(CASE WHEN first_rank=1 THEN Y END),
                        MAX(CASE WHEN last_rank=1 THEN X END),
                        MAX(CASE WHEN last_rank=1 THEN Y END)
                    FROM ordered
                    WHERE first_rank=1 OR last_rank=1
                    GROUP BY Line
                    ORDER BY Line
                """).fetchall()
                existing = {r[0] for r in planned}
                before = len(planned)
                for row in rows:
                    ends = _endpoints(row)
                    if ends and str(row[0]) not in existing:
                        planned.append((str(row[0]), *ends))
                if len(planned) > before:
                    notes.append(f"{len(planned)-before:,} missing line-summary endpoints derived from first/last planned stations.")
            except sqlite3.Error:
                pass
        if summary and len(planned)<len(summary):
            notes.append("Some source-line summary endpoints are invalid and could not be recovered.")
        try:
            for row in conn.execute(
                "SELECT Line, Point, X, Y FROM RPPreplot WHERE X IS NOT NULL AND Y IS NOT NULL AND X != 0 AND Y != 0"
            ):
                xy = _pair(row[2], row[3])
                if xy:
                    receivers.append((str(row[0]), str(row[1]), *xy))
        except sqlite3.Error:
            pass
    if not planned:
        notes.append("No valid source preplot line geometry.")
    if not receivers:
        notes.append("No valid receiver preplot stations.")
    return planned, receivers, notes



def load_template_links(db):
    """Read the same receiver dependencies as the Production Monitor matrix.

    Match planned source-line IDs, not sail-line strings. Its grouped range
    semantics are intentionally mirrored here without calling the matrix's
    schema/production-statistics routines (report generation is read-only).
    """
    from collections import defaultdict

    raw = set()
    with closing(_ro(db)) as conn:
        try:
            raw = {int(r[0]) for r in conn.execute(
                "SELECT DISTINCT Line FROM SLPreplot WHERE Line IS NOT NULL")}
            rows = conn.execute("""
                SELECT FirstSL, LastSL, RLine FROM project_template
                WHERE FirstSL IS NOT NULL AND LastSL IS NOT NULL AND RLine IS NOT NULL
                ORDER BY RLine
            """).fetchall()
            if not rows:
                return {}, raw, "Production Monitor template has no receiver dependencies."
            has_groups = conn.execute("""
                SELECT 1 FROM sqlite_master
                WHERE type='table' AND lower(name)='project_template_sl_groups'
            """).fetchone()
            group_rows = conn.execute("""
                SELECT group_no,start_line,end_line,direction
                FROM project_template_sl_groups WHERE is_active=1 ORDER BY group_no
            """).fetchall() if has_groups else []
        except (sqlite3.Error, ValueError, TypeError, OverflowError):
            return {}, raw, "Production Monitor template or source preplot unavailable; affected receiver lines cannot be determined."
    if not raw:
        return {}, raw, "Production Monitor source-line preplot is empty; affected receiver lines cannot be determined."

    # Same default, group ordering, descending direction, inclusive slices
    # and first matching group as production_monitor/utils/project_template_db.py.
    if not group_rows:
        group_rows = [(1, min(raw), max(raw), "asc")]
    groups = []
    try:
        for idx, g in enumerate(group_rows, start=1):
            no = int(g[0] or idx)
            lo, hi = sorted((int(g[1]), int(g[2])))
            ids = sorted((sl for sl in raw if lo <= sl <= hi),
                         reverse=(str(g[3] or "asc").lower() == "desc"))
            groups.append((no, ids))
        groups.sort(key=lambda g:g[0])
    except (ValueError, TypeError, OverflowError):
        return {}, raw, "Production Monitor source-line groups are invalid; affected receiver lines cannot be determined."

    def first_group(line):
        return next((g for g in groups if line in g[1]), None)

    linked = defaultdict(set)
    skipped = 0
    for row in rows:
        try:
            first, last, rline = map(int,row)
        except (ValueError, TypeError, OverflowError):
            skipped += 1
            continue
        fg, lg = first_group(first), first_group(last)
        if fg is None or lg is None or fg[0] > lg[0]:
            # Production Monitor does not mark cells in unresolved ranges.
            skipped += 1
            continue
        for group_no, ids in groups:
            if not fg[0] <= group_no <= lg[0]:
                continue
            selected = []
            if group_no == fg[0] == lg[0]:
                if first in ids and last in ids:
                    a,b = sorted((ids.index(first),ids.index(last)))
                    selected = ids[a:b+1]
            elif group_no == fg[0]:
                if first in ids:
                    selected = ids[ids.index(first):]
            elif group_no == lg[0]:
                if last in ids:
                    selected = ids[:ids.index(last)+1]
            else:
                selected = ids
            for sl in selected:
                linked[sl].add(rline)
    note = (f"{skipped:,} template range(s) could not be resolved using the Production Monitor grouping rules."
            if skipped else "")
    return dict(linked), raw, note


def _receiver_line_id(value):
    try:
        return int(value)
    except (ValueError, TypeError, OverflowError):
        return None

def _actual_endpoints(db, scope):
    """SOL/EOL are first and last recorded positions in UTC order, not ascending SP."""
    with closing(_ro(db)) as conn:
        df = pd.read_sql_query("""
            SELECT ID, Point, Easting, Northing, TimeStamp FROM SPSolution
            WHERE Line=? AND SailLine=?
        """, conn, params=(scope.line, scope.sail_line))
        for k in ("Easting", "Northing"):
            df[k] = pd.to_numeric(df[k], errors="coerce")
        df = df.loc[np.isfinite(df.Easting) & np.isfinite(df.Northing) &
                    df.Easting.ne(0) & df.Northing.ne(0)].copy()
        df["UTC"] = _shot_times(df.TimeStamp)
        valid = df.loc[df.UTC.notna()].sort_values(["UTC", "ID"], kind="stable")
        if len(valid) >= 2 and valid.UTC.iloc[0] != valid.UTC.iloc[-1]:
            first, last = valid.iloc[0], valid.iloc[-1]
            return [(float(r.Easting), float(r.Northing), str(r.Point), label)
                    for r, label in ((first, "SOL"), (last, "EOL"))], "Selected sail-line endpoints: first and last valid recorded SPS positions in UTC order."
        # Summary coords can be production FGSP/LGSP instead of all recorded shots.
        # Label that distinction rather than pretending chronological SOL/EOL exist.
        try:
            row = conn.execute(
                "SELECT Line, StartX, StartY, EndX, EndY FROM SLSolution WHERE Line=? AND SailLine=?",
                (scope.line, scope.sail_line),
            ).fetchone()
            ends = _endpoints(row) if row else None
            if ends:
                return [(*ends[0], "—", "Start"), (*ends[1], "—", "End")], "Valid UTC endpoints unavailable; using stored SLSolution start/end (production endpoints when available)."
        except sqlite3.Error:
            pass
        if len(df) and len(df[["Easting", "Northing"]].drop_duplicates()) == 1:
            r = df.iloc[0]
            return [(float(r.Easting), float(r.Northing), str(r.Point), "SP")], "Only one distinct valid SPS position; no line segment can be drawn."
    return [], "Selected sail line has no reliable SOL/EOL coordinate pair."


def survey_line_map(db, scope, preplot, *, dark=False, template_links=None):
    from bokeh.embed import json_item
    from bokeh.models import ColumnDataSource, HoverTool, Legend, LegendItem, NumeralTickFormatter
    from bokeh.plotting import figure

    planned, receivers, warnings = preplot
    dependencies, matrix_lines, template_note = template_links if template_links is not None else load_template_links(db)
    affected_ids = dependencies.get(int(scope.line), set())
    actual, actual_note = _actual_endpoints(db, scope)
    if not (planned or receivers or actual):
        return None, " ".join([actual_note, *warnings])

    colors = dict(source="#79889b" if dark else "#a5afb9",
                  receiver="#7cb7dc" if dark else "#4f83ad",
                  affected="#65e69a" if dark else "#098341",
                  selected="#ff8b56" if dark else "#c63324")
    p = figure(title=f"Survey preplot • selected sail line {scope.sail_line}",
               tools="pan,wheel_zoom,box_zoom,reset,save", active_scroll="wheel_zoom",
               toolbar_location="above", sizing_mode="stretch_both",
               match_aspect=True, output_backend="webgl")
    _figure_theme(p, dark)
    p.xaxis.axis_label = "Easting (project CRS)"
    p.yaxis.axis_label = "Northing (project CRS)"
    p.xaxis.formatter = NumeralTickFormatter(format="0,0")
    p.yaxis.formatter = NumeralTickFormatter(format="0,0")
    items = []
    if planned:
        src = ColumnDataSource(dict(Line=[r[0] for r in planned],
                                    xs=[[r[1][0], r[2][0]] for r in planned],
                                    ys=[[r[1][1], r[2][1]] for r in planned]))
        glyph = p.multi_line("xs", "ys", source=src, color=colors["source"],
                             line_width=1.1, line_alpha=.75, name="source_preplot")
        items.append(LegendItem(label=f"Source preplot ({len(planned):,} lines)", renderers=[glyph]))
        p.add_tools(HoverTool(renderers=[glyph], tooltips=[("Planned source line", "@Line")]))
    affected = [r for r in receivers if _receiver_line_id(r[0]) in affected_ids]
    other = [r for r in receivers if _receiver_line_id(r[0]) not in affected_ids]
    for stations, is_affected in ((other, False), (affected, True)):
        if not stations:
            continue
        src = ColumnDataSource(dict(Line=[r[0] for r in stations], Point=[r[1] for r in stations],
                                    x=[r[2] for r in stations], y=[r[3] for r in stations]))
        glyph = p.scatter("x", "y", source=src, marker="circle", size=5.4 if is_affected else 3.2,
                          fill_color=colors["affected" if is_affected else "receiver"],
                          fill_alpha=.90 if is_affected else .65,
                          line_alpha=0, name="affected_receiver_preplot" if is_affected else "receiver_preplot")
        label = (f"Affected receiver lines ({len({r[0] for r in stations}):,})"
                 if is_affected else f"Receiver preplot ({len(stations):,} points)")
        items.append(LegendItem(label=label, renderers=[glyph]))
        p.add_tools(HoverTool(renderers=[glyph], tooltips=[("Receiver line", "@Line"), ("Station", "@Point"),
                                                           ("Template link", "Affected" if is_affected else "Not highlighted"),
                                                           ("Easting", "@x{0.00}"), ("Northing", "@y{0.00}")]))
    if actual:
        src = ColumnDataSource(dict(x=[r[0] for r in actual], y=[r[1] for r in actual],
                                    Point=[r[2] for r in actual], label=[r[3] for r in actual]))
        highlight = []
        if len(actual) == 2:
            highlight.append(p.line("x", "y", source=src, line_width=4.2, color=colors["selected"],
                                    name="selected_sail_line"))
        marks = p.scatter("x", "y", source=src, marker="circle", size=8,
                          fill_color=colors["selected"], line_color="white" if not dark else "#202b35",
                          line_width=1.2, name="selected_sail_endpoints")
        text = p.text("x", "y", text="label", source=src, text_color=colors["selected"],
                      text_font_size="9pt", text_font_style="bold", x_offset=6, y_offset=6,
                      name="selected_sail_labels")
        items.append(LegendItem(label=f"Selected sail line {scope.sail_line}", renderers=[*highlight, marks, text]))
        p.add_tools(HoverTool(renderers=[marks], tooltips=[("Endpoint", "@label"), ("SP", "@Point"),
                                                           ("Easting", "@x{0.00}"), ("Northing", "@y{0.00}")]))
    legend = Legend(items=items, title="Survey geometry", click_policy="hide",
                    label_text_font_size="9pt", title_text_font_size="10pt")
    _legend_theme(legend, dark)
    p.add_layout(legend, "right")
    visible_ids = {_receiver_line_id(r[0]) for r in affected}
    if affected_ids:
        link_note = (f"Production Monitor template: {len(affected_ids):,} affected receiver lines for source line {scope.line}; "
                     f"{len(visible_ids):,} mapped ({len(affected):,} stations).")
        if affected_ids - visible_ids:
            link_note += f" {len(affected_ids-visible_ids):,} linked receiver line(s) have no valid preplot stations."
    elif template_note:
        link_note = "No affected receiver lines highlighted."
    elif int(scope.line) not in matrix_lines:
        link_note = f"Source line {scope.line} has no matching Production Monitor source-line column; no receiver lines highlighted."
    else:
        link_note = f"No receiver lines are linked to source line {scope.line} in the Production Monitor template."
    note = (f"{len(planned):,} planned source lines (SOL–EOL segments) | {len(receivers):,} receiver preplot points. "
            + link_note + " " + template_note + " " + actual_note + " " + " ".join(warnings))
    return json_item(p), note.strip()
