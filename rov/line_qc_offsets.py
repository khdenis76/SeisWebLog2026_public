"""Selected-line deployment QC. Read-only; no corrections to stored coordinates."""
import math
import sqlite3
from contextlib import closing
from pathlib import Path
from html import escape
import numpy as np
import pandas as pd


def _number(frame, name):
    vals = frame[name] if name in frame else pd.Series(np.nan, index=frame.index)
    return pd.to_numeric(vals, errors="coerce").replace([np.inf, -np.inf], np.nan)


def _text(frame, name):
    vals = frame[name] if name in frame else pd.Series("", index=frame.index)
    return vals.fillna("").astype(str).str.strip()


def _preplot_z(df, db_path, line):
    """Match line/station and known tier/index; do not multiply rows or guess ambiguous Z."""
    result = pd.Series(np.nan, index=df.index, dtype=float)
    if not db_path or not len(df):
        return result, "No planned Z reference available."
    # Open only an existing database, read-only.
    try:
        uri = Path(db_path).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as conn:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(RPPreplot)")}
            required = {"Line", "Point", "Z"}
            if not required.issubset(cols):
                return result, "No planned Z reference available."
            fields = [n for n in ("Point", "Z", "Line_FK", "PointIndex", "Tier", "X", "Y") if n in cols]
            planned = pd.read_sql_query(
                'SELECT ' + ','.join('"' + n + '"' for n in fields) +
                ' FROM RPPreplot WHERE Line = ?', conn, params=(int(line),))
    except (sqlite3.Error, pd.errors.DatabaseError, OSError, ValueError) as exc:
        return result, "Planned Z reference unavailable (preplot lookup failed)."
    if planned.empty:
        return result, "No planned Z reference on this line."
    for name in fields:
        planned[name] = _number(planned, name)
    groups = {k: g for k, g in planned.groupby("Point")}
    stations = _number(df, "Station")
    for i, station in stations.items():
        candidates = groups.get(station)
        if candidates is None:
            continue
        for dsr_col, pp_col in (("RLPreplot_FK", "Line_FK"), ("TIER", "Tier"),
                                ("Tier", "Tier"), ("RecIdx", "PointIndex")):
            if dsr_col not in df or pp_col not in candidates:
                continue
            value = pd.to_numeric(df.at[i, dsr_col], errors="coerce")
            if pd.notna(value) and value > 0 and candidates[pp_col].notna().any():
                candidates = candidates[candidates[pp_col] == value]
        if len(candidates) > 1 and {"X", "Y"}.issubset(candidates):
            e = pd.to_numeric(df.at[i, "PreplotEasting"], errors="coerce") if "PreplotEasting" in df else np.nan
            n = pd.to_numeric(df.at[i, "PreplotNorthing"], errors="coerce") if "PreplotNorthing" in df else np.nan
            if pd.notna(e) and pd.notna(n) and e != 0 and n != 0:
                candidates = candidates[np.hypot(candidates.X - e, candidates.Y - n) <= 1.0]
        z = candidates.Z.dropna()
        # Zero is the missing-Z sentinel for this offshore preplot.
        z = z[z != 0].unique()
        if len(z) == 1:
            result.at[i] = z[0]
    count = int(result.notna().sum())
    return result, (f"Planned Z matched at {count}/{len(df)} DSR rows." if count else
                    "No nonzero, unambiguous planned Z reference on this line.")


def _bearing(heading, data):
    try:
        val = float(heading)
        if math.isfinite(val):
            return val % 360, "project receiver-line heading"
    except (TypeError, ValueError):
        pass
    points = data.dropna(subset=["pre_e", "pre_n"]).drop_duplicates("station").sort_values("station")
    if len(points) >= 2:
        de = points.pre_e.iloc[-1] - points.pre_e.iloc[0]
        dn = points.pre_n.iloc[-1] - points.pre_n.iloc[0]
        if math.hypot(de, dn) > 0:
            return math.degrees(math.atan2(de, dn)) % 360, "ascending-station preplot endpoints"
    return None, "unavailable"


def prepare_deployment_qc_data(df, db_path=None, line=None, line_bearing=None, include_z=True):
    """One output row per input station record. Independent INS and USBL validity."""
    df = df.copy().reset_index(drop=True)
    # Non-numeric station cannot be plotted.
    df = df.loc[_number(df, "Station").notna()].reset_index(drop=True)
    data = pd.DataFrame(index=df.index)
    data["station"] = _number(df, "Station")
    for dest, src in (("line", "Line"), ("node", "Node"), ("rov", "ROV"), ("timestamp", "TimeStamp")):
        data[dest] = _text(df, src)
    data["line"] = data.line.replace("", str(line or ""))
    # Unassigned ROV may still have a real timestamp; blank timestamp + ROV means no deployment.
    deployed = (data.rov != "") | (data.timestamp != "")
    data["rov"] = data.rov.replace("", "Unknown ROV")
    data["pre_e"] = _number(df, "PreplotEasting")
    data["pre_n"] = _number(df, "PreplotNorthing")
    valid_pp = data.pre_e.notna() & data.pre_n.notna() & (data.pre_e != 0) & (data.pre_n != 0)
    data.loc[~valid_pp, ["pre_e", "pre_n"]] = np.nan
    if include_z:
        data["pre_z"], z_note = _preplot_z(df, db_path, line)
        data.loc[~deployed, "pre_z"] = np.nan
    else:
        data["pre_z"], z_note = np.nan, ""
    heading, heading_source = _bearing(line_bearing, data)
    for prefix, kind in (("pri", "Primary"), ("sec", "Secondary")):
        data[prefix + "_e"] = _number(df, kind + "Easting")
        data[prefix + "_n"] = _number(df, kind + "Northing")
        data[prefix + "_z"] = _number(df, kind + "Elevation")
        e, n, z = (data[prefix + "_" + k] for k in ("e", "n", "z"))
        valid_xy = deployed & e.notna() & n.notna() & (e != 0) & (n != 0)
        data.loc[~valid_xy, [prefix + "_e", prefix + "_n"]] = np.nan
        data.loc[~(deployed & z.notna() & (z != 0)), prefix + "_z"] = np.nan
        de = data[prefix + "_e"] - data.pre_e
        dn = data[prefix + "_n"] - data.pre_n
        data[prefix + "_dx"] = de
        data[prefix + "_dy"] = dn
        data[prefix + "_radial"] = np.hypot(de, dn)
        if heading is not None:
            angle = math.radians(heading)
            data[prefix + "_inline"] = de * math.sin(angle) + dn * math.cos(angle)
            data[prefix + "_xline"] = de * math.cos(angle) - dn * math.sin(angle)
        else:
            data[prefix + "_inline"] = np.nan
            data[prefix + "_xline"] = np.nan
    # Retain raw signed deployment Z. Do not silently compare opposite conventions.
    refs = data.pre_z.dropna()
    elevations = pd.concat([data.pri_z, data.sec_z]).dropna()
    if len(refs) and len(elevations) and np.sign(refs.median()) != np.sign(elevations.median()):
        data["pre_z"] = np.nan
        z_note = "Planned Z hidden: its sign differs from deployment elevations. Verify vertical datum/sign."
    for prefix in ("pri", "sec"):
        data[prefix + "_dz"] = data[prefix + "_z"] - data.pre_z
    data["deployed"] = deployed
    return data.sort_values("station", kind="stable").reset_index(drop=True), heading, heading_source, z_note


def _limits(values, zero=False, radial=False):
    vals = np.asarray(values, dtype=float)
    vals = vals[np.isfinite(vals)]
    if len(vals) == 0:
        return (0, 1) if radial else (-1, 1)
    lo, hi = float(vals.min()), float(vals.max())
    if zero:
        lo, hi = min(0, lo), max(0, hi)
    pad = max((hi - lo) * .07, .2)
    return (0 if radial else lo - pad, hi + pad)


def build_deployment_qc_layout(df, line, db_path=None, mode="xyz", line_bearing=None,
                               color_scheme="light"):
    """Bokeh 3.x: three stacked metrics with INS/USBL overlaid, linked station range."""
    from bokeh.layouts import column, gridplot
    from bokeh.models import (ColumnDataSource, CustomJS, Div, HoverTool, Legend, LegendItem,
                              NumeralTickFormatter, Range1d, Span)
    from bokeh.plotting import figure
    if mode not in {"xyz", "offsets"}:
        raise ValueError("Unknown Line QC mode")
    d, heading, heading_source, z_note = prepare_deployment_qc_data(
        df, db_path, line, line_bearing, include_z=(mode == "xyz"))
    dark = str(color_scheme).lower() == "dark"
    bg, fg, grid_color, border = ("#202937", "#e3e9f2", "#394658", "#465467") if dark else (
        "#ffffff", "#25354b", "#e3e8ef", "#c4cfdb")
    colors = (["#60a5fa", "#ffad5a", "#42d6a4", "#e68bea", "#f5d76a", "#77d5e8",
               "#ff8395", "#c8a3fa", "#b6d778", "#d3b38a"] if dark else
              ["#2166bb", "#d46a13", "#118266", "#a33ca2", "#9b7600", "#087f9b",
               "#c53c58", "#6e48b5", "#578125", "#956735"])
    markers = ["circle", "triangle", "diamond", "square", "inverted_triangle", "hex",
               "cross", "star", "asterisk", "x"]
    metrics = (("dx", "ΔX · Easting offset", "ΔE (m)"),
               ("dy", "ΔY · Northing offset", "ΔN (m)"),
               ("z", "Actual elevation Z", "Elevation (m)")) if mode == "xyz" else (
               ("inline", "In-line offset", "In-line (m)"),
               ("xline", "Cross-line offset", "Cross-line (m)"),
               ("radial", "Radial offset", "Radial (m)"))
    coord_styles = {
        "pri": ("INS", "Primary (INS)", "solid", 7, .92, 1.0),
        "sec": ("USBL", "Secondary (USBL)", "dashed", 10, 0.0, 1.6),
    }
    metric_fields = [prefix+"_"+metric for prefix in coord_styles for metric, _, _ in metrics]
    # Stable ROV style across both tabs, even when one solution has no valid values.
    all_names = sorted(set(d.loc[d.deployed, "rov"]))
    style_indices = {name: i for i, name in enumerate(all_names)}
    groups = {}
    numeric_cols = [c for c in d if c.startswith(("pri_", "sec_", "pre_"))]
    repeated = d.station.duplicated(keep=False).to_numpy()
    for name in all_names:
        mask = d.deployed & (d.rov == name)
        present = [prefix for prefix in coord_styles
                   if d.loc[mask, [prefix+"_"+metric for metric, _, _ in metrics]].notna().any().any()]
        if not present:
            continue
        data = {"station": d.station.to_numpy(), "line": d.line.to_list(), "node": d.node.to_list(),
                "rov": d.rov.to_list(), "timestamp": d.timestamp.to_list()}
        for c in numeric_cols:
            values = d[c].where(mask).to_numpy(dtype=float)
            data[c] = values
            if c in metric_fields:
                # No misleading line across a missing fix, duplicate station or change of ROV.
                data[c+"_line"] = np.where(repeated, np.nan, values)
        groups[name] = (ColumnDataSource(data), present)
    connections = {(name,prefix): [] for name, (_, present) in groups.items() for prefix in present}
    xr = Range1d(*_limits(d.station))
    has_ref = mode == "xyz" and bool(d.pre_z.notna().any())
    ref_source = ColumnDataSource(dict(station=d.station.to_numpy(),
                                        z=d.pre_z.to_numpy(dtype=float),
                                        z_line=np.where(repeated, np.nan, d.pre_z.to_numpy(dtype=float))))
    ref_renderers = []
    figures = []

    def style(p):
        p.background_fill_color = p.border_fill_color = bg
        p.outline_line_color = border
        p.title.text_color = fg
        p.title.text_font_size = "13px"
        p.axis.axis_label_text_color = fg
        p.axis.major_label_text_color = fg
        p.axis.axis_line_color = p.axis.major_tick_line_color = border
        p.axis.minor_tick_line_color = border
        p.grid.grid_line_color = grid_color
        p.grid.grid_line_alpha = .8

    for metric, title, label in metrics:
        combined = np.concatenate([d["pri_"+metric], d["sec_"+metric]] +
                                  ([d.pre_z] if metric == "z" and has_ref else []))
        yr = Range1d(*_limits(combined, zero=metric != "z", radial=metric == "radial"))
        bottom = metric == metrics[-1][0]
        p = figure(title=title, height=250, min_width=260,
                   sizing_mode="stretch_width", x_range=xr, y_range=yr,
                   tools="pan,wheel_zoom,box_zoom,reset,save", active_scroll="wheel_zoom",
                   x_axis_label="Station" if bottom else "", y_axis_label=label)
        style(p)
        p.xaxis.formatter = NumeralTickFormatter(format="0")
        p.xaxis.visible = bottom
        p.yaxis.formatter = NumeralTickFormatter(format="0,0.0")
        if metric in {"dx", "dy", "inline", "xline"}:
            p.add_layout(Span(location=0, dimension="width", line_color=border,
                              line_dash="dashed", line_width=1))
        if metric == "z" and has_ref:
            refcolor = "#c4ccd7" if dark else "#526175"
            ref_renderers.append(p.line("station", "z_line", source=ref_source,
                                        line_color=refcolor, line_dash="dotted", line_width=1.8))
            rs = p.scatter("station", "z", source=ref_source, marker="circle", size=4,
                           fill_color=refcolor, line_color=refcolor, alpha=.75)
            ref_renderers.append(rs)
            p.add_tools(HoverTool(renderers=[rs], tooltips=[("Station","@station{0}"),
                                                             ("Planned Z (m)","@z{0.00}")]))
        # Render solid INS first, larger open USBL symbols second, so coincident fixes remain visible.
        for prefix, (_, source_name, dash, size, fill_alpha, outline) in coord_styles.items():
            field = prefix + "_" + metric
            hover_renderers = []
            for name, (src, present) in groups.items():
                if prefix not in present:
                    continue
                i = style_indices[name]
                color, marker = colors[i % len(colors)], markers[i % len(markers)]
                ln = p.line("station", field+"_line", source=src, color=color, line_width=1.5,
                            alpha=.88, line_dash=dash)
                sc = p.scatter("station", field, source=src, marker=marker, size=size,
                               fill_color=color, line_color=color, fill_alpha=fill_alpha,
                               line_width=outline)
                connections[name,prefix].extend([ln, sc])
                hover_renderers.append(sc)
            if hover_renderers:
                p.add_tools(HoverTool(renderers=hover_renderers, tooltips=[
                    ("ROV", "@rov"), ("Line / station", "@line / @station{0}"),
                    ("Node", "@node"), ("Deployment time", "@timestamp"), ("Source", source_name),
                    ("Easting (m)", "@"+prefix+"_e{0,0.00}"), ("Northing (m)", "@"+prefix+"_n{0,0.00}"),
                    ("Preplot E / N", "@pre_e{0,0.00} / @pre_n{0,0.00}"),
                    ("ΔE / ΔN (m)", "@"+prefix+"_dx{0.00} / @"+prefix+"_dy{0.00}"),
                    ("In-line / Cross-line (m)", "@"+prefix+"_inline{0.00} / @"+prefix+"_xline{0.00}"),
                    ("Radial offset (m)", "@"+prefix+"_radial{0.00}"),
                    ("Actual elevation (m)", "@"+prefix+"_z{0.00}")] +
                    ([("Planned Z / ΔZ (m)", "@pre_z{0.00} / @"+prefix+"_dz{0.00}")] if has_ref else [])))
        if not np.isfinite(combined).any():
            p.title.text += " · no valid data"
        figures.append([p])

    # One common clickable legend: each ROV/solution combination toggles all three plots.
    # Separate source entries allow selecting INS-only or USBL-only without recalculating data.
    legend_plot = figure(height=58, sizing_mode="stretch_width", toolbar_location=None,
                         tools="", x_range=(0, 1), y_range=(0, 1), min_border=0)
    style(legend_plot)
    legend_plot.axis.visible = False
    legend_plot.grid.visible = False
    legend_plot.outline_line_color = None
    items = []
    for name, (_, present) in groups.items():
        i = style_indices[name]
        color, marker = colors[i % len(colors)], markers[i % len(markers)]
        for prefix in present:
            short, _, dash, size, fill_alpha, outline = coord_styles[prefix]
            master = legend_plot.scatter([], [], marker=marker, size=size+2, fill_color=color,
                                         line_color=color, fill_alpha=fill_alpha, line_width=outline)
            master.js_on_change("visible", CustomJS(args={"series": connections[name,prefix]},
                code="for (const r of series) {r.visible = cb_obj.visible;}"))
            items.append(LegendItem(label=f"{name} · {short}", renderers=[master]))
    if ref_renderers:
        master = legend_plot.line([], [], line_color=("#c4ccd7" if dark else "#526175"),
                                  line_dash="dotted", line_width=2)
        master.js_on_change("visible", CustomJS(args={"series": ref_renderers},
            code="for (const r of series) {r.visible = cb_obj.visible;}"))
        items.append(LegendItem(label="Preplot Z", renderers=[master]))
    if items:
        legend_plot.add_layout(Legend(items=items, location="center", orientation="horizontal",
            click_policy="hide", label_text_color=fg, background_fill_alpha=0,
            border_line_alpha=0, inactive_fill_alpha=.25, spacing=12))
    parts = ["<b>Line " + escape(str(line)) + " — Deployment vs Preplot</b>",
             "Offsets = deployed − preplot. ROV = colour and shape; INS = filled / solid; USBL = open / dashed.",
             "Click a legend entry to show or hide that solution across all three panels."]
    if mode == "xyz":
        parts.append("Z is actual signed elevation (no tide or sign conversion). " + escape(z_note))
    elif heading is not None:
        parts.append(f"Receiver heading: {heading:.2f}° clockwise from North ({heading_source}); "
                     "positive in-line = along heading; positive cross-line = right of heading.")
    else:
        parts.append("Receiver heading unavailable: signed in-line / cross-line offsets cannot be calculated.")
    if not groups:
        parts.append("No valid deployment values for these metrics on the selected line.")
    info = Div(text="<br>".join(parts), sizing_mode="stretch_width",
               styles={"color": fg, "font-size": "13px", "line-height": "1.45"})
    plots = gridplot(figures, merge_tools=True, toolbar_location="above", sizing_mode="stretch_width")
    return column(info, legend_plot, plots, sizing_mode="stretch_width")
