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
            "SailLine, Point, PointCode, FireCode, ArrayCode, PointDepth, WaterDepth, TimeStamp")
        df = _numeric(df, ["Point", "PointDepth", "WaterDepth"]).dropna(subset=["Point"])
        df["WaterDepth"] = df["WaterDepth"].where(df["WaterDepth"] > 0)
    return df


def _shot_times(values):
    """Parse stored SPS UTC timestamps (ISO or explicit day/month/year)."""
    from rov.sps_timestamp import parse_utc
    text = values.astype("string").str.strip()
    slash = text.str.match(r"^\d{1,2}/\d{1,2}/\d{4}(?:\s|T|$)", na=False)
    result = parse_utc(text.where(~slash))
    if slash.any():
        kwargs = dict(errors="coerce", utc=True, dayfirst=True)
        if int(pd.__version__.split(".")[0]) >= 2:
            kwargs["format"] = "mixed"
        result.loc[slash] = pd.to_datetime(text.loc[slash], **kwargs)
    return result


def _source_tides(db_path, stamps):
    """Return one signed MSL water level per shot; no extrapolation or gap bridging."""
    from rov.tides import TideStore
    values = np.full(len(stamps), np.nan, dtype=float)
    valid = stamps.notna().to_numpy()
    counts = {"invalid": int((~valid).sum()), "outside": 0, "gap": 0, "covered": 0}
    store = TideStore(db_path)
    with closing(store._connect(readonly=True)) as conn:
        conn.execute("BEGIN")
        info = store._info(conn)
        if not info:
            return values, counts, "No tide prediction loaded. Upload it in Preplot & Shapes > Tides."
        if info["vertical_datum"] != "MSL":
            return values, counts, "Tide prediction is not confirmed as MSL. Check Preplot & Shapes > Tides."
        try:
            samples = np.asarray(conn.execute(
                "SELECT epoch_seconds, water_level_m FROM TidePrediction ORDER BY epoch_seconds"
            ).fetchall(), dtype=float)
        except (sqlite3.Error, TypeError, ValueError):
            return values, counts, "Tide records unavailable. Reload in Preplot & Shapes > Tides."
    interval = info["interval_seconds"]
    if (len(samples) == 0 or len(samples) != info["sample_count"] or
            interval <= 0 or not np.isfinite(samples).all() or
            samples[0, 0] != info["first_epoch"] or samples[-1, 0] != info["last_epoch"] or
            not np.all(np.diff(samples[:, 0]) % interval == 0)):
        return values, counts, "Tide data inconsistent. Reload in Preplot & Shapes > Tides."
    times = samples[:, 0]
    indexes = np.flatnonzero(valid)
    query = np.asarray([stamps.iloc[i].value / 1e9 for i in indexes], dtype=float)
    outside = (query < times[0]) | (query > times[-1])
    right = np.minimum(np.searchsorted(times, query, side="left"), len(times)-1)
    left = np.maximum(right-1, 0)
    exact = times[right] == query
    gap = ~outside & ~exact & ((times[right]-times[left]) != interval)
    covered = ~outside & ~gap
    values[indexes[covered]] = np.interp(query[covered], times, samples[:, 1])
    counts.update(outside=int(outside.sum()), gap=int(gap.sum()), covered=int(covered.sum()))
    summary = (f"MSL tide coverage: {counts['covered']:,}/{len(stamps):,} shots | "
               f"{counts['invalid']:,} invalid timestamps | {counts['outside']:,} outside period | "
               f"{counts['gap']:,} in gaps.")
    if counts["outside"] or counts["gap"]:
        summary += " Upload missing tide data in Preplot & Shapes > Tides."
    return values, counts, summary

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


def _plot_stack(df, specs, scope, extra_hover=(), *, dark=False, fill=False, gun_range=None):
    """Bokeh synchronized shot axes; independent y-axes and per-panel statistics."""
    from bokeh.embed import json_item
    from bokeh.layouts import column, row, gridplot
    from bokeh.models import ColumnDataSource, HoverTool, CDSView, GroupFilter, Span, Slider, CustomJS, Legend, LegendItem, Range1d, Title, CheckboxGroup
    from .line_qc_details import code_color, _normalize_codes
    from bokeh.plotting import figure

    df = df.copy()
    for name in ("SailLine", "PointCode", "FireCode", "ArrayCode"):
        df[name] = df[name].fillna("").astype(str)
    _normalize_codes(df)
    codes = sorted(df.QCCode.unique())
    source = ColumnDataSource(df)
    panels = []
    renderers = {code: [] for code in codes}
    x_range = None
    reference_spans = []
    corrected_renderers = {code: [] for code in codes}
    corrected_lines = []
    # Dynamic title text is plain Bokeh text, not HTML.
    for field, title, limit, center, connect in specs:
        values = df[field].dropna()
        stats = _stats(values)
        qc_stats = ""
        if limit is not None and not values.empty:
            passed = ((values >= center-limit) & (values <= center+limit)).sum() if center is not None else (values <= limit).sum()
            qc_stats = f"IN SPEC {100*passed/len(values):.1f}% | OUT {len(values)-passed}"
        kwargs = {"x_range": x_range} if x_range is not None else {}
        p = figure(title=f"{title} (m)", x_axis_label="Shot point",
            y_axis_label=f"{title} (m)", height=260 if not fill else None, min_height=145,
            sizing_mode="stretch_both" if fill else "stretch_width",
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
        if field == "PointDepth" and gun_range is not None:
            p.y_range = Range1d(*gun_range)
            outside = int(((values < gun_range[0]) | (values > gun_range[1])).sum())
            if outside:
                qc_stats += f" | {outside} outside displayed range"
        _figure_theme(p, dark)
        p.title.text_font_size = "10pt"
        ink = "#e6edf6" if dark else "#243247"
        p.add_layout(Title(text=stats, text_color=ink, text_font_size="9pt"), "above")
        if qc_stats:
            p.add_layout(Title(text=qc_stats.strip(" |"), text_color=ink, text_font_size="8pt"), "above")
        # Extrema and mean of the selected data; gun y-range remains fixed.
        if not values.empty:
            for label, value, dash in (("Min", values.min(), "dashed"),
                                       ("Max", values.max(), "dashed"),
                                       ("Avg", values.mean(), "dotdash")):
                span = Span(location=float(value), dimension="width", line_dash=dash,
                            line_color="#a5b4c8" if dark else "#64748b",
                            line_alpha=.8, line_width=1.2, name=label)
                p.add_layout(span)
                reference_spans.append(span)
        if connect:
            # Separate traces for each sail line so different attempts are never connected.
            groups = [g.sort_values("Point") for _, g in df.groupby("SailLine")]
            p.multi_line(xs=[g.Point.tolist() for g in groups],
                         ys=[g[field].tolist() for g in groups],
                         color="#94a3b8" if dark else "#64748b", line_alpha=.65, line_width=1)
        for i, code in enumerate(codes):
            r = p.scatter("Point", field, source=source,
                view=CDSView(filter=GroupFilter(column_name="QCCode", group=code)),
                size="size", color=code_color(code, dark), alpha=.85)
            renderers[code].append(r)
            p.add_tools(HoverTool(renderers=[r], tooltips=[
                ("Sail line", "@SailLine"), ("SP", "@Point"), ("Point code", "@PointCode"),
                ("Fire code", "@FireCode"), ("Array", "@ArrayCode"),
                (title, "@"+field+"{0.00}"), *extra_hover]))
        if field == "WaterDepth" and "WaterDepthMSL" in df and df.WaterDepthMSL.notna().any():
            groups = [g.sort_values("Point") for _, g in df.groupby("SailLine")]
            color = "#fbbf24" if dark else "#b45309"
            r_line = p.multi_line(xs=[g.Point.tolist() for g in groups],
                         ys=[g.WaterDepthMSL.tolist() for g in groups],
                         color=color, line_width=2, line_dash="dashed")
            corrected_lines.append(r_line)
            for code in codes:
                r_points = p.scatter("Point", "WaterDepthMSL", source=source, marker="diamond",
                    view=CDSView(filter=GroupFilter(column_name="QCCode", group=code)),
                    size="size", color=code_color(code,dark), alpha=.9)
                corrected_renderers[code].append(r_points)
                p.add_tools(HoverTool(renderers=[r_points], tooltips=[
                    ("Sail line", "@SailLine"), ("SP", "@Point"), ("Point code", "@PointCode"), ("UTC", "@UTCText"),
                    ("Measured WD (m)", "@WaterDepth{0.00}"),
                    ("Tide (m MSL)", "@TideLevel{0.000}"),
                    ("MSL WD (m)", "@WaterDepthMSL{0.00}")]))
            p.add_layout(Title(text="MSL corrected | " + _stats(df.WaterDepthMSL),
                               text_color=color, text_font_size="9pt"), "above")
        panels.append(p)
    # All stacked plots share one range. Only the bottom panel displays SP
    # tick labels/title. Keep the same plot-frame borders for alignment.
    for p in panels:
        p.min_border_left = 85
        p.min_border_right = 12
    for p in panels[:-1]:
        p.xaxis.visible = False
    legend_panel = _point_code_legend(codes, renderers, dark,
                                     corrected_renderers, corrected_lines)
    slider = Slider(title="Point size", start=2, end=15, step=1, value=5, sizing_mode="stretch_width", styles={"color": "#e6edf6" if dark else "#243247"})
    slider.js_on_change("value", CustomJS(args=dict(source=source, slider=slider), code="""
        source.data.size = Array(source.data.Point.length).fill(slider.value);
        source.change.emit();
    """))
    reference_toggle = CheckboxGroup(labels=["Min / Max / Avg reference lines"], active=[0],
        styles={"color": "#e6edf6" if dark else "#243247"})
    reference_toggle.js_on_change("active", CustomJS(args=dict(spans=reference_spans, toggle=reference_toggle), code="""
        for (const s of spans) s.visible = toggle.active.includes(0);
    """))
    plot = gridplot([[p] for p in panels], toolbar_location="right", merge_tools=True,
                    sizing_mode="stretch_both" if fill else "stretch_width")
    plots_and_legend = row(plot, legend_panel,
                           sizing_mode="stretch_both" if fill else "stretch_width")
    return json_item(column(row(slider, reference_toggle, sizing_mode="stretch_width"), plots_and_legend,
                            sizing_mode="stretch_both" if fill else "stretch_width"))


def _point_code_legend(codes, renderers, dark, corrected_renderers=None, corrected_lines=None):
    """Standalone native clickable legend, spanning the whole stacked layout.

    The legend uses its own glyphs so BokehJS can reliably resolve their views.
    Clicking a swatch drives the visibility of that full PointCode on every
    chart; the optional MSL entry gates corrected markers and its dashed line.
    """
    from bokeh.plotting import figure
    from bokeh.models import CustomJS, Legend, LegendItem
    from .line_qc_details import code_color
    corrected_renderers = corrected_renderers or {}
    corrected_lines = corrected_lines or []
    # A minimum height prevents clipping tall legends in the scrollable QC pane.
    p = figure(width=155, min_height=max(120, 28*(len(codes)+bool(corrected_lines))+45),
               sizing_mode="stretch_height", x_range=(0,1), y_range=(0,1),
               tools="", toolbar_location=None, min_border=0)
    _figure_theme(p,dark)
    p.axis.visible=False
    p.grid.visible=False
    p.outline_line_color=None
    items=[]; swatches=[]
    for code in codes:
        # Off-frame dummy points show only as legend symbols.
        r=p.scatter(x=[-1],y=[-1],size=9,color=code_color(code,dark))
        swatches.append(r)
        items.append(LegendItem(label=code or "(blank)",renderers=[r]))
    corrected=None
    if corrected_lines:
        corrected=p.line(x=[-2,-1],y=[-1,-1],line_dash="dashed",line_width=2,
                         color="#fbbf24" if dark else "#b45309")
        items.append(LegendItem(label="MSL corrected",renderers=[corrected]))
    legend=Legend(title="PointCode",items=items,orientation="vertical",location="top_left",
                  click_policy="hide",spacing=4,margin=4,padding=7,glyph_width=19)
    _legend_theme(legend,dark)
    legend.title_text_color="#e6edf6" if dark else "#243247"
    legend.title_text_font_size="9pt"
    p.add_layout(legend)
    cb=CustomJS(args=dict(swatches=swatches, raw=[renderers[c] for c in codes],
                          corrected=[corrected_renderers.get(c,[]) for c in codes],
                          msl=corrected, lines=corrected_lines),code="""
        const showMSL=msl == null || msl.visible;
        for (let i=0; i<swatches.length; ++i) {
            for (const glyph of raw[i]) glyph.visible=swatches[i].visible;
            for (const glyph of corrected[i]) glyph.visible=swatches[i].visible && showMSL;
        }
        for (const line of lines) line.visible=showMSL;
    """)
    for r in swatches:
        r.js_on_change("visible",cb)
    if corrected is not None:
        corrected.js_on_change("visible",cb)
    return p


def depth_plot(db_path, scope, gun_qc, *, dark=False, apply_tide=True):
    df = load_depths(db_path, scope)
    if df.empty or not df[["PointDepth", "WaterDepth"]].notna().any().any():
        return None, f"No valid depth data for {scope.label}."
    df["size"] = 5
    stamps = _shot_times(df["TimeStamp"])
    df["UTCText"] = stamps.dt.strftime("%Y-%m-%d %H:%M:%S.%f").fillna("Unavailable")
    try:
        df["TideLevel"], _, tide_summary = _source_tides(db_path, stamps)
    except (sqlite3.Error, KeyError, TypeError, ValueError):
        df["TideLevel"] = np.nan
        tide_summary = "Cannot read tide prediction. Check or reload it in Preplot & Shapes > Tides."
    df["WaterDepthMSL"] = df["WaterDepth"] - df["TideLevel"] if apply_tide else np.nan
    try:
        nominal = float(gun_qc.depth)
        if not isfinite(nominal):
            nominal = None
    except (AttributeError, TypeError, ValueError):
        nominal = None
    limit = _limit(getattr(gun_qc, "depth_tolerance", None)) if nominal is not None else None
    gun_range = (nominal - 2*limit, nominal + 2*limit) if limit is not None else None
    summary = f"{scope.label} | {len(df):,} shot records. {tide_summary}"
    if gun_range is None:
        summary += " Configure a positive gun depth tolerance and nominal depth in Project Settings."
    if apply_tide:
        summary += (f" Corrected soundings: {df.WaterDepthMSL.notna().sum():,}. "
                    "MSL depth = measured depth − tide; do not apply if SPS depths are already reduced.")
    else:
        summary += " MSL correction disabled; signed tide still shown."
    return _plot_stack(df, [
        ("PointDepth", "Gun depth", limit, nominal, False),
        ("WaterDepth", "Measured water depth", None, None, True),
        ("TideLevel", "Tide level relative to MSL", None, 0, True),
    ], scope, extra_hover=[("UTC", "@UTCText"), ("Tide (m)", "@TideLevel{0.000}"),
                          ("MSL WD (m)", "@WaterDepthMSL{0.00}")],
        dark=dark, fill=True, gun_range=gun_range), summary

def offsets_plot(db_path, scope, gun_qc, heading, *, group="all", dark=False):
    df, counts = load_offsets(db_path, scope, heading)
    summary = (f"{scope.label} | {counts['matched']:,}/{counts['total']:,} matched | "
               f"{counts['unmatched']:,} no match | {counts['ambiguous']:,} ambiguous | "
               f"{counts['invalid']:,} invalid | SL heading {heading:g}°")
    if df.empty:
        return None, summary
    df["size"] = 5
    specs = [
        ("dE", "Easting offset", None, 0, False),
        ("dN", "Northing offset", None, 0, False),
        ("IL", "Inline offset", _limit(getattr(gun_qc,"max_il_offset",None)), 0, False),
        ("XL", "Crossline offset", _limit(getattr(gun_qc,"max_xl_offset",None)), 0, False),
        ("Radial", "Radial offset", _limit(getattr(gun_qc,"max_radial_offset",None)), None, False),
    ]
    if group == "horizontal":
        specs = [specs[i] for i in (0, 1, 4)]
    elif group == "inline":
        specs = [specs[i] for i in (2, 3)]
    return _plot_stack(df, specs, scope, extra_hover=[
        ("Actual E/N", "@Easting{0.00}, @Northing{0.00}"),
        ("Preplot E/N", "@PP_X{0.00}, @PP_Y{0.00}"),
        ("dE / dN", "@dE{0.00}, @dN{0.00}"),
        ("IL / XL", "@IL{0.00}, @XL{0.00}"),
        ("Radial", "@Radial{0.00}"),
    ], dark=dark, fill=True), summary


def _figure_theme(p, dark):
    bg, text, grid = ("#19232f", "#e6edf6", "#394858") if dark else ("#ffffff", "#243247", "#e0e6ef")
    p.background_fill_color = p.border_fill_color = bg
    p.outline_line_color = grid
    p.title.text_color = text
    for axis in p.axis:
        axis.axis_label_text_color = axis.major_label_text_color = text
        axis.axis_line_color = axis.major_tick_line_color = axis.minor_tick_line_color = grid
    for lines in p.grid:
        lines.grid_line_color = grid


def _legend_theme(legend, dark):
    legend.background_fill_color = "#202a37" if dark else "#ffffff"
    legend.label_text_color = "#e6edf6" if dark else "#243247"
    legend.border_line_color = "#394858" if dark else "#dbe3ed"
    legend.label_text_font_size = "9pt"


def _shot_intervals(df):
    """Positive differences between distinct recorded times within a sail line.

    Keep every SPS record at a simultaneous timestamp, but use one interval
    per distinct firing time for statistics. First events have no interval.
    """
    events = []
    for sail, group in df.groupby("SailLine", sort=False, dropna=False):
        times = (group.groupby("UTC", sort=True)["Point"]
                 .agg(lambda values: ", ".join(f"{v:g}" for v in sorted(set(values))))
                 .reset_index(name="CurrentSP"))
        times["PreviousSP"] = times.CurrentSP.shift()
        times["PreviousUTC"] = times.UTC.shift()
        times["Interval"] = times.UTC.diff().dt.total_seconds()
        times["SailLine"] = sail
        events.append(times)
    if not events:
        return df.assign(Interval=np.nan), pd.Series([], dtype=float)
    events = pd.concat(events, ignore_index=True)
    previous = events.PreviousUTC.dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    events["PreviousUTCText"] = previous.fillna("")
    values = events.Interval.dropna()
    result = df.merge(events[["SailLine", "UTC", "PreviousSP", "PreviousUTCText", "Interval"]],
                      on=["SailLine","UTC"], how="left", validate="many_to_one")
    return result, values


def timing_plot(db_path, scope, *, dark=False):
    """Shot timing and elapsed time from the preceding distinct recorded firing."""
    from bokeh.embed import json_item
    from bokeh.layouts import column, row
    from bokeh.models import ColumnDataSource, HoverTool, NumeralTickFormatter, Title
    from .line_qc_details import code_color, _normalize_codes
    from bokeh.plotting import figure
    with closing(sqlite3.connect(str(db_path), timeout=120)) as conn:
        df = _read_shots(conn, scope, "SailLine, Point, PointCode, FireCode, ArrayCode, TimeStamp")
    df = _numeric(df, ["Point"])
    df["UTC"] = _shot_times(df["TimeStamp"])
    total = len(df)
    df = df.dropna(subset=["Point", "UTC"]).sort_values("UTC", kind="stable").copy()
    if df.empty:
        return None, f"{scope.label} | No valid shot timestamps and SP numbers."
    for col in ("SailLine", "PointCode", "FireCode", "ArrayCode"):
        df[col] = df[col].fillna("").astype(str).str.strip()
    _normalize_codes(df)
    df, interval_values = _shot_intervals(df)
    df["UTCText"] = df.UTC.dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    df["EpochMS"] = np.array([stamp.value / 1e6 for stamp in df.UTC], dtype=float)
    ticks = np.unique(df.EpochMS.to_numpy())
    spacing = np.diff(ticks)
    if len(spacing):
        usual = min(30000.0, float(np.median(spacing))*0.8)
        widths = np.maximum(.001, np.minimum(usual,
            np.minimum(np.r_[np.inf, spacing], np.r_[spacing, np.inf])*0.8))
        df["BarWidth"] = widths[np.searchsorted(ticks, df.EpochMS.to_numpy())]
    else:
        df["BarWidth"] = 1000.0
    common = dict(sizing_mode="stretch_both", min_height=230,
                  tools="pan,wheel_zoom,box_zoom,reset,save", active_scroll="wheel_zoom")
    p = figure(title="Shot timing by SPS point code", x_axis_type="datetime",
               x_axis_label="Shot time (UTC)", y_axis_label="Shot point number", **common)
    q = figure(title="Consecutive shot interval", x_axis_label="Shot point number (SP)",
               y_axis_label="Time difference (s)", **common)
    for fig in (p,q):
        _figure_theme(fig, dark)
        fig.min_border_left = 85
        fig.min_border_right = 12
    p.yaxis.formatter = q.xaxis.formatter = NumeralTickFormatter(format="0")
    q.y_range.start = 0
    q.add_layout(Title(text=_stats(interval_values, decimals=3),
        text_color="#e6edf6" if dark else "#243247", text_font_size="9pt"), "above")
    codes = sorted(df.QCCode.unique())
    renderers = {code: [] for code in codes}
    for code in codes:
        color = code_color(code, dark)
        part = df.loc[df.QCCode == code].drop(columns=["UTC"])
        source = ColumnDataSource(part)
        r = p.vbar(x="EpochMS", top="Point", bottom=0, width="BarWidth", source=source,
                   color=color, line_color=None, alpha=.85)
        renderers[code].append(r)
        p.add_tools(HoverTool(renderers=[r], tooltips=[
            ("UTC", "@UTCText"), ("Sail line", "@SailLine"), ("SP", "@Point"),
            ("Fire code", "@FireCode"), ("Point code", "@PointCode"), ("Array", "@ArrayCode")]))
        paired = part.loc[part.Interval.notna()].copy()
        other = ColumnDataSource(paired)
        s = q.scatter("Point","Interval",source=other,size=6,color=color,alpha=.85)
        renderers[code].append(s)
        q.add_tools(HoverTool(renderers=[s], tooltips=[
            ("Sail line","@SailLine"), ("SP","@Point"), ("Point code","@PointCode"),
            ("Previous SP","@PreviousSP"), ("Previous UTC","@PreviousUTCText"),
            ("UTC","@UTCText"), ("Interval (s)","@Interval{0.000}")]))
    if interval_values.empty:
        q.add_layout(Title(text="At least two distinct timestamps in a sail line are required.",
                           text_color="#e6edf6" if dark else "#243247"), "above")
    legend = _point_code_legend(codes, renderers, dark)
    duplicates = len(df) - len(ticks)
    summary = (f"{scope.label} | {len(df):,}/{total:,} shots with valid UTC and SP | "
               f"{total-len(df):,} omitted | {len(interval_values):,} distinct firing intervals. "
               "Interval = current UTC minus previous distinct UTC within the selected sail line/range; "
               "first event omitted, simultaneous array rows share the interval.")
    if duplicates:
        summary += f" | {duplicates:,} additional shots share a timestamp (bars may overlap)"
    return json_item(row(column(p,q,sizing_mode="stretch_both"),legend,
                         sizing_mode="stretch_both")), summary
