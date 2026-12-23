"""Read-only source line QC: selection, depth and acquired/preplot offsets."""
from dataclasses import dataclass
from contextlib import closing
from math import cos, sin, radians, isfinite
import sqlite3

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class ShotScope:
    line: int
    mode: str = "line"
    sail_line: str = ""
    from_sp: int | None = None
    to_sp: int | None = None

    @classmethod
    def from_query(cls, line, query):
        mode = query.get("scope", "line")
        if mode not in ("line", "sail", "range"):
            raise ValueError("Unknown plotting mode.")
        sail = (query.get("sail_line") or "").strip()
        if mode != "line" and not sail:
            raise ValueError("Select a sail line first.")
        if mode == "range":
            try:
                a, b = int(query.get("from_sp")), int(query.get("to_sp"))
                if not (-2147483648 <= a <= 2147483647 and -2147483648 <= b <= 2147483647):
                    raise ValueError
            except (ValueError, TypeError):
                raise ValueError("Enter two valid integer shot points.")
            return cls(line, mode, sail, min(a, b), max(a, b))
        return cls(line, mode, sail)

    def sql(self):
        clauses, params = ["Line = ?"], [self.line]
        if self.mode != "line":
            clauses.append("SailLine = ?")
            params.append(self.sail_line)
        if self.mode == "range":
            clauses.append("Point BETWEEN ? AND ?")
            params += [self.from_sp, self.to_sp]
        return " AND ".join(clauses), params

    @property
    def label(self):
        if self.mode == "line":
            return f"Line {self.line} — all sail lines"
        if self.mode == "sail":
            return f"Sail line {self.sail_line}"
        return f"Sail line {self.sail_line} | SP {self.from_sp}–{self.to_sp}"


def _numeric(df, columns):
    for name in columns:
        df[name] = pd.to_numeric(df[name], errors="coerce").replace([np.inf, -np.inf], np.nan)
    return df


def _read_shots(conn, scope, columns):
    where, params = scope.sql()
    # columns is an internal constant, never a request value.
    return pd.read_sql_query(
        f"SELECT {columns} FROM SPSolution WHERE {where} ORDER BY SailLine, Point, ID",
        conn, params=params,
    )


def load_depths(db_path, scope):
    with closing(sqlite3.connect(str(db_path), timeout=120)) as conn:
        df = _read_shots(conn, scope,
            "SailLine, Point, PointCode, FireCode, ArrayCode, PointDepth, WaterDepth")
    return _numeric(df, ["Point", "PointDepth", "WaterDepth"]).dropna(subset=["Point"])


def load_offsets(db_path, scope, heading):
    """Match the same Tier/Line/Point, disambiguating by point index if needed.

    Never use nearest-neighbour matching, stale cached dX/dY, or arbitrary duplicate
    preplot rows. All valid acquired attempts are kept as separate observations.
    """
    with closing(sqlite3.connect(str(db_path), timeout=120)) as conn:
        # One SQLite snapshot for the acquired and planned records.
        conn.execute("BEGIN")
        shots = _read_shots(conn, scope,
            "SailLine, Point, PointCode, FireCode, ArrayCode, Tier, PointIdx, Easting, Northing")
        tiers = sorted({int(t) for t in _numeric(shots, ["Tier"])["Tier"].dropna()
                        if float(t).is_integer()})
        frames = []
        # The project's unique SPPreplot index starts with Tier, Line, Point.
        for tier in tiers:
            args = [tier, scope.line]
            condition = "Tier = ? AND Line = ?"
            if scope.mode == "range":
                condition += " AND Point BETWEEN ? AND ?"
                args.extend([scope.from_sp, scope.to_sp])
            frames.append(pd.read_sql_query(
                "SELECT Tier, Point, PointIndex, X, Y FROM SPPreplot WHERE " + condition,
                conn, params=args))
        pp = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(
            columns=["Tier", "Point", "PointIndex", "X", "Y"])
    _numeric(shots, ["Point", "PointIdx", "Easting", "Northing"])
    _numeric(pp, ["Tier", "Point", "PointIndex", "X", "Y"])
    # Zero/missing coordinate components follow the existing Source Line Map convention.
    pp = pp.dropna(subset=["Tier", "Point", "X", "Y"])
    pp = pp[(pp.X != 0) & (pp.Y != 0)]
    groups = {key: group for key, group in pp.groupby(["Tier", "Point"], sort=False)}
    counts = dict(total=len(shots), matched=0, unmatched=0, ambiguous=0, invalid=0)
    output = []
    angle = radians(float(heading))
    for shot in shots.itertuples(index=False):
        if any(pd.isna(v) for v in (shot.Point, shot.Tier, shot.Easting, shot.Northing)) or shot.Easting == 0 or shot.Northing == 0:
            counts["invalid"] += 1
            continue
        group = groups.get((shot.Tier, shot.Point))
        if group is None:
            counts["unmatched"] += 1
            continue
        coords = group[["X", "Y"]].drop_duplicates()
        if len(coords) > 1 and pd.notna(shot.PointIdx):
            exact = group[group.PointIndex == shot.PointIdx]
            if not exact.empty:
                coords = exact[["X", "Y"]].drop_duplicates()
        if len(coords) != 1:
            counts["ambiguous"] += 1
            continue
        x, y = map(float, coords.iloc[0])
        dx, dy = float(shot.Easting) - x, float(shot.Northing) - y
        # Heading is clockwise from grid north; positive crossline is right of heading.
        output.append(dict(SailLine=shot.SailLine, Point=shot.Point,
            PointCode=shot.PointCode, FireCode=shot.FireCode, ArrayCode=shot.ArrayCode,
            Easting=shot.Easting, Northing=shot.Northing, PP_X=x, PP_Y=y,
            dE=dx, dN=dy, IL=dx*sin(angle)+dy*cos(angle),
            XL=dx*cos(angle)-dy*sin(angle), Radial=float(np.hypot(dx, dy))))
    counts["matched"] = len(output)
    return pd.DataFrame(output), counts


def _stats(series, decimals=2):
    values = pd.to_numeric(series, errors="coerce").dropna()
    if values.empty:
        return "No valid values"
    std = f"{values.std():.{decimals}f}" if len(values) > 1 else "N/A"
    return (f"MIN {values.min():.{decimals}f} | MAX {values.max():.{decimals}f} | "
            f"AVG {values.mean():.{decimals}f} | STD {std}")


def _limit(value):
    try:
        value = float(value)
        return value if isfinite(value) and value > 0 else None
    except (TypeError, ValueError):
        return None


def _plot_stack(df, specs, scope, extra_hover=()):
    """Bokeh synchronized shot axes; independent y-axes and per-panel statistics."""
    from bokeh.embed import json_item
    from bokeh.layouts import column, row, gridplot
    from bokeh.models import ColumnDataSource, HoverTool, CDSView, GroupFilter, Span, Slider, CustomJS, Legend, LegendItem
    from bokeh.palettes import Category20
    from bokeh.plotting import figure

    df = df.copy()
    for name in ("SailLine", "PointCode", "FireCode", "ArrayCode"):
        df[name] = df[name].fillna("").astype(str)
    codes = sorted(df.PointCode.unique())
    palette = Category20[20]
    source = ColumnDataSource(df)
    panels = []
    renderers = {code: [] for code in codes}
    x_range = None
    # Dynamic title text is plain Bokeh text, not HTML.
    for field, title, limit, center, connect in specs:
        values = df[field].dropna()
        stats = _stats(values)
        if limit is not None and not values.empty:
            passed = ((values >= center-limit) & (values <= center+limit)).sum() if center is not None else (values <= limit).sum()
            stats += f" | IN SPEC {100*passed/len(values):.1f}% | OUT {len(values)-passed}"
        kwargs = {"x_range": x_range} if x_range is not None else {}
        p = figure(title=f"{title} (m) | {stats}", x_axis_label="Shot point",
            y_axis_label=f"{title} (m)", height=260, sizing_mode="stretch_width",
            tools="pan,wheel_zoom,box_zoom,reset,save", active_scroll="wheel_zoom",
            toolbar_location=None, **kwargs)
        if x_range is None:
            x_range = p.x_range
        if center is not None:
            p.add_layout(Span(location=center, dimension="width", line_dash="dashed", line_color="green"))
        if limit is not None:
            limits = [limit] if center is None else [center-limit, center+limit]
            for loc in limits:
                p.add_layout(Span(location=loc, dimension="width", line_dash="dashed", line_color="red"))
            # Keep QC thresholds visible even if all shots are inside or outside the limit.
            bounds = limits + ([center] if center is not None else [0])
            if not values.empty:
                bounds += [float(values.min()), float(values.max())]
            lo, hi = min(bounds), max(bounds)
            pad = max((hi-lo)*.05, .05)
            p.y_range.start, p.y_range.end = lo-pad, hi+pad
        p.title.text_font_size = "10pt"
        if connect:
            # Separate traces for each sail line so different attempts are never connected.
            groups = [g.sort_values("Point") for _, g in df.groupby("SailLine")]
            p.multi_line(xs=[g.Point.tolist() for g in groups],
                         ys=[g[field].tolist() for g in groups],
                         color="#64748b", line_alpha=.65, line_width=1)
        for i, code in enumerate(codes):
            r = p.scatter("Point", field, source=source,
                view=CDSView(filter=GroupFilter(column_name="PointCode", group=code)),
                size="size", color=palette[i % len(palette)], alpha=.85)
            renderers[code].append(r)
            p.add_tools(HoverTool(renderers=[r], tooltips=[
                ("Sail line", "@SailLine"), ("SP", "@Point"), ("Point code", "@PointCode"),
                ("Fire code", "@FireCode"), ("Array", "@ArrayCode"),
                (title, "@"+field+"{0.00}"), *extra_hover]))
        panels.append(p)
    # Common legend controls both depth/offset panels, as on the existing QC page.
    legend = Legend(items=[LegendItem(label=code or "(blank)", renderers=rs)
                           for code, rs in renderers.items()],
                    orientation="horizontal", click_policy="hide", location="center")
    panels[0].add_layout(legend, "above")
    slider = Slider(title="Point size", start=2, end=15, step=1, value=5, sizing_mode="stretch_width")
    slider.js_on_change("value", CustomJS(args=dict(source=source, slider=slider), code="""
        source.data.size = Array(source.data.Point.length).fill(slider.value);
        source.change.emit();
    """))
    plot = gridplot([[p] for p in panels], toolbar_location="right", merge_tools=True,
                    sizing_mode="stretch_width")
    return json_item(column(row(slider, sizing_mode="stretch_width"), plot, sizing_mode="stretch_width"))


def depth_plot(db_path, scope, gun_qc):
    df = load_depths(db_path, scope)
    if df.empty or not df[["PointDepth", "WaterDepth"]].notna().any().any():
        return None, f"No valid depth data for {scope.label}."
    df["size"] = 5
    try:
        nominal = float(gun_qc.depth)
        if not isfinite(nominal):
            nominal = None
    except (AttributeError, TypeError, ValueError):
        nominal = None
    try:
        limit = abs(float(gun_qc.depth_tolerance)) if nominal is not None else None
        if limit is not None and not isfinite(limit):
            limit = None
    except (AttributeError, TypeError, ValueError):
        limit = None
    return _plot_stack(df, [
        ("PointDepth", "Gun depth", limit, nominal, False),
        ("WaterDepth", "Water depth", None, None, True),
    ], scope), f"{scope.label} | {len(df):,} shot records"


def offsets_plot(db_path, scope, gun_qc, heading):
    df, counts = load_offsets(db_path, scope, heading)
    summary = (f"{scope.label} | {counts['matched']:,}/{counts['total']:,} matched | "
               f"{counts['unmatched']:,} no match | {counts['ambiguous']:,} ambiguous | "
               f"{counts['invalid']:,} invalid | SL heading {heading:g}°")
    if df.empty:
        return None, summary
    df["size"] = 5
    return _plot_stack(df, [
        ("dE", "Easting offset", None, 0, False),
        ("dN", "Northing offset", None, 0, False),
        ("IL", "Inline offset", _limit(getattr(gun_qc,"max_il_offset",None)), 0, False),
        ("XL", "Crossline offset", _limit(getattr(gun_qc,"max_xl_offset",None)), 0, False),
        ("Radial", "Radial offset", _limit(getattr(gun_qc,"max_radial_offset",None)), None, False),
    ], scope, extra_hover=[
        ("Actual E/N", "@Easting{0.00}, @Northing{0.00}"),
        ("Preplot E/N", "@PP_X{0.00}, @PP_Y{0.00}"),
        ("dE / dN", "@dE{0.00}, @dN{0.00}"),
        ("IL / XL", "@IL{0.00}, @XL{0.00}"),
        ("Radial", "@Radial{0.00}"),
    ]), summary
