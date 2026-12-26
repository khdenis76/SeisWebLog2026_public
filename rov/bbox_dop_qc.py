"""DOP validation, header tolerance and linked Bokeh plots for ROV BlackBox."""
from __future__ import annotations
import numpy as np
import pandas as pd
from html import escape

DOP_FIELDS = tuple(f"GNSS{i}_{metric}" for metric in ("HDOP", "PDOP") for i in (1, 2))

def resolve_csv_mapping(mapping, headers):
    """Keep exact matches; otherwise accept only a unique stripped match."""
    columns = list(headers)
    result = {}
    for field, requested in (mapping or {}).items():
        if requested is None or not str(requested).strip():
            continue
        requested = str(requested)
        if requested in columns:
            result[field] = requested
            continue
        wanted = requested.strip()
        matches = [c for c in columns if str(c).strip() == wanted]
        if len(matches) > 1:
            raise ValueError(f"Ambiguous CSV header {requested!r}: {matches!r}")
        if matches:
            result[field] = matches[0]
    return result

def prepare_dop(data):
    df = (data if data is not None else pd.DataFrame()).reset_index(drop=True)
    t = df["T"] if "T" in df else df.get("TimeStamp", pd.Series(pd.NaT, index=df.index))
    if not pd.api.types.is_datetime64_any_dtype(t):
        t = t.astype("string").str.strip().str.replace(
            r"^(\d{1,2})[/-](\d{1,2})[/-](\d{4})(?=\s|T|$)",
            lambda m: f"{m[3]}-{int(m[2]):02d}-{int(m[1]):02d}", regex=True)
    try:
        t = pd.to_datetime(t, errors="coerce", utc=True, format="mixed")
    except (TypeError, ValueError):
        t = pd.to_datetime(t, errors="coerce", utc=True)
    # pandas <2 can silently reject the mixed format.
    if t.isna().all() and len(df):
        original = df["T"] if "T" in df else df.get("TimeStamp", t)
        t = pd.to_datetime(original, errors="coerce", utc=True)
    out = pd.DataFrame({"T": t.dt.tz_convert(None)})
    names = {}
    for i in (1, 2):
        key = f"Gnss{i}Name"
        labels = df[key].dropna().astype(str).str.strip() if key in df else pd.Series(dtype=str)
        labels = labels[labels != ""]
        names[i] = labels.iloc[0] if len(labels) else f"GNSS{i}"
    for field in DOP_FIELDS:
        v = pd.to_numeric(df[field], errors="coerce") if field in df else pd.Series(np.nan, index=df.index)
        # DOP is positive and finite; missing/zero/sentinel values become gaps.
        out[field] = v.where(np.isfinite(v) & (v > 0) & (v < 1e20))
    for metric in ("HDOP", "PDOP"):
        out[f"Delta_{metric}"] = out[f"GNSS1_{metric}"] - out[f"GNSS2_{metric}"]
    return out.dropna(subset=["T"]).sort_values("T", kind="stable").reset_index(drop=True), names

def stats(series):
    s = series.dropna()
    if s.empty:
        return None
    return dict(n=int(s.size), min=float(s.min()), max=float(s.max()),
                mean=float(s.mean()), p95=float(s.quantile(.95)))

def build_dop_timeseries(data, *, bins_downsample=None, hdop_good_max=2.0, hdop_warn_max=4.0):
    from bokeh.layouts import column
    from bokeh.models import ColumnDataSource, Div, HoverTool, Range1d, Span, CrosshairTool
    from bokeh.plotting import figure
    df, names = prepare_dop(data)
    if df.empty:
        return column(Div(text="No valid timestamps in the selected BlackBox file."),
                      sizing_mode="stretch_width")
    lo, hi = df["T"].min(), df["T"].max()
    if lo == hi:
        lo -= pd.Timedelta(seconds=1)
        hi += pd.Timedelta(seconds=1)
    xr = Range1d(start=lo.to_pydatetime(), end=hi.to_pydatetime())
    # Full resolution keeps one-second spikes and missing samples visible.
    # Existing bins_downsample is accepted for call compatibility, not applied.
    source = ColumnDataSource(df)
    colors = {1:"#1f77b4", 2:"#e1812c"}
    diff_color = "#7653a6"
    info = []
    for metric in ("HDOP", "PDOP"):
        for i in (1, 2):
            s = stats(df[f"GNSS{i}_{metric}"])
            name = escape(str(names[i]))
            info.append(f"{name} {metric}: {s['n']:,}/{len(df):,} valid" if s else
                        f"<b>{name} {metric}: No valid data</b> (check mapping or re-import)")
    header = Div(text="<b>GNSS dilution of precision</b><br>" + " &nbsp; | &nbsp; ".join(info),
                 sizing_mode="stretch_width")
    panels = []
    for metric in ("HDOP", "PDOP", "Delta_HDOP", "Delta_PDOP"):
        delta = metric.startswith("Delta_")
        unit = metric.removeprefix("Delta_")
        title = (f"Δ{unit} — {names[1]} minus {names[2]}" if delta else f"GNSS {unit} vs Time")
        p = figure(title=title, x_axis_type="datetime", x_range=xr,
                   y_axis_label=f"Δ{unit}" if delta else unit, height=225,
                   sizing_mode="stretch_width", tools="pan,wheel_zoom,box_zoom,reset,save",
                   active_scroll="wheel_zoom", min_border_left=72, min_border_right=25)
        p.grid.grid_line_alpha = .25
        p.add_tools(CrosshairTool(dimensions="height"))
        renderers = []
        tooltips = [("Time (UTC)", "@T{%F %T}")]
        if delta:
            s = stats(df[metric])
            if s:
                pad = max(.02, (max(0,s["max"]) - min(0,s["min"])) * .08)
                p.y_range = Range1d(start=min(0,s["min"])-pad, end=max(0,s["max"])+pad)
                label = f"Min {s['min']:+.2f}  Max {s['max']:+.2f}  Mean {s['mean']:+.2f}  n={s['n']:,}"
                renderers.append(p.line("T", metric, source=source, color=diff_color,
                                        line_width=1.5, legend_label=label))
            else:
                p.title.text += " — no valid pairs"
                p.y_range = Range1d(start=-1, end=1)
            p.add_layout(Span(location=0, dimension="width", line_dash="dashed",
                              line_color="#777777", line_alpha=.75))
            tooltips.extend([(f"{names[1]} {unit}",f"@GNSS1_{unit}{{0.00}}"),
                             (f"{names[2]} {unit}",f"@GNSS2_{unit}{{0.00}}"),
                             (f"Δ{unit}", f"@{metric}{{0.00}}")])
        else:
            for i in (1, 2):
                field=f"GNSS{i}_{metric}"
                s=stats(df[field])
                if s:
                    label=f"{names[i]}  min:{s['min']:.2f} max:{s['max']:.2f} avg:{s['mean']:.2f} P95:{s['p95']:.2f}"
                    renderers.append(p.line("T", field, source=source, color=colors[i],
                                            line_width=1.5, legend_label=label))
                tooltips.append((str(names[i]), f"@{field}{{0.00}}"))
            if not renderers:
                p.title.text += " — no valid data"
                p.y_range=Range1d(start=0,end=1)
            if metric=="HDOP":
                for limit in (hdop_good_max, hdop_warn_max):
                    if limit is not None:
                        p.add_layout(Span(location=float(limit),dimension="width",
                                          line_dash="dashed",line_color="#999999",line_alpha=.5))
        if renderers:
            p.add_tools(HoverTool(renderers=renderers, tooltips=tooltips,
                                  formatters={"@T":"datetime"}, mode="vline"))
            p.legend.location="top_left"
            p.legend.click_policy="hide"
            p.legend.label_text_font_size="10px"
        p.xaxis.visible = metric == "Delta_PDOP"
        if metric == "Delta_PDOP":
            p.xaxis.axis_label="Time (UTC)"
        panels.append(p)
    return column(header, *panels, sizing_mode="stretch_width", spacing=6)
