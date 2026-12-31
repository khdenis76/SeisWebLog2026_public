"""GNSS receiver QC and INS/USBL time QC with common legends and time ranges.

This module reuses the previous linked QC presentation and the existing
INS/USBL coordinate/depth filter without changing either dataset or database.
"""
from __future__ import annotations
from html import escape
import numpy as np
import pandas as pd
from rov.bbox_linked_qc import (
    COLORS, _name, _time, _numeric, _stat_text, _range, _xrange, _plot,
    _heading, _legend, _layout, _empty, _lines, _hover, prepare_motion
)
from rov.bbox_ins_usbl_timeseries import prepare_rov_series
from rov.bbox_refstation_qc import station_values, station_summary, add_reference_station_plot

def _frame(data):
    return (data if data is not None else pd.DataFrame()).loc[:,lambda x:~x.columns.duplicated()].reset_index(drop=True)

def prepare_gnss_qc(data, *, gnss1_label=None, gnss2_label=None):
    """Validate each recorded value independently; no receiver pairing is required."""
    frame=_frame(data)
    d=pd.DataFrame({"T":_time(frame)})
    names={1:str(gnss1_label or _name(frame,"Gnss1Name","GNSS1")),
           2:str(gnss2_label or _name(frame,"Gnss2Name","GNSS2"))}
    for i in (1,2):
        for metric in ("NOS","DiffAge","FixQuality"):
            col=f"GNSS{i}_{metric}"
            v=_numeric(frame,col)
            if metric=="NOS":
                # Non-negative integer satellite count, rejecting logger sentinels.
                v=v.where(v.between(0,999) & v.mod(1).eq(0))
            elif metric=="DiffAge":
                # Keep original recorded age, including real excursions above QC limits.
                v=v.where(v.between(0,9999))
            else:
                # Existing SeisWebLog/NMEA fix-quality code range.
                v=v.where(v.between(0,9) & v.mod(1).eq(0))
            d[col]=v
        field=f"GNSS{i}_RefStation"
        d[field]=station_values(frame,field)
    return d.dropna(subset=["T"]).sort_values("T",kind="stable").reset_index(drop=True),names

def _scope_text(s):
    if not s.notna().any():
        return '<b style="color:#9f2727;">No valid data</b>'
    values=s.dropna().astype(int)
    modes=values.mode()
    mode="/".join(str(x) for x in modes)
    return f"{values.min()} / {values.max()} / most common {mode} <span style='color:#738191;'>(n={len(values):,})</span>"

# SWL_BBOX_GNSS_BLANK_FIX_v1
def _fix_quality_step_samples(data, field):
    """Expand only valid changes to a vertical edge at the new timestamp."""
    series=data[["T",field]].rename(columns={field:"Value"}).copy()
    previous=series.Value.shift(1)
    changed=previous.notna() & series.Value.notna() & previous.ne(series.Value)
    if not changed.any():
        return series
    series["order"]=np.arange(len(series))*2+1
    edge=series.loc[changed,["T","order"]].copy()
    edge["order"]-=1
    edge["Value"]=previous.loc[changed].to_numpy()
    return (pd.concat([series,edge],ignore_index=True)
            .sort_values("order",kind="stable").drop(columns="order"))


# SWL_BBOX_GNSS_STACK_FIX_v1
_GNSS_MAX_GLYPH_POINTS = 2048


def _gnss_line_chunks(series, max_points=_GNSS_MAX_GLYPH_POINTS):
    """Partition a time-sorted line with one repeated boundary vertex.

    All samples, including NaN gaps and duplicate timestamps at categorical
    transitions, remain in their original order. Overlapping one vertex
    preserves the exact polyline across the Bokeh renderer boundaries.
    """
    max_points = int(max_points)
    if max_points < 2:
        raise ValueError("max_points must be at least two")
    n = len(series)
    if n <= max_points:
        if n:
            yield series
        return
    for start in range(0, n - 1, max_points - 1):
        yield series.iloc[start:start + max_points]


def _gnss_chunked_lines(plot, series, *, color, name,
                        line_width=1.3, line_dash="solid", alpha=.90):
    """Render every sample using small, independently indexed Bokeh glyphs."""
    from bokeh.models import ColumnDataSource
    renderers = []
    for chunk in _gnss_line_chunks(series):
        values = chunk["Value"].to_numpy(dtype=np.float64, na_value=np.nan)
        if not np.isfinite(values).any():
            # This part contains only an invalid-data gap; no line to paint.
            continue
        # Numeric milliseconds and float64 values avoid pandas object/index
        # serialization. A shared x_range still maps T to UTC datetimes.
        times = chunk["T"].to_numpy(dtype="datetime64[ms]").astype("int64").astype("float64")
        source = ColumnDataSource(data={"T": times, "Value": values})
        renderer = plot.line("T", "Value", source=source, name=str(name),
                             line_color=color, line_alpha=alpha,
                             line_width=line_width, line_dash=line_dash)
        renderers.append(renderer)
        # A lone valid reading surrounded by missing data has no line segment.
        # Keep it visible and hoverable without filling missing values.
        if np.isfinite(values).sum() == 1:
            renderers.append(plot.scatter("T", "Value", source=source,
                                          name=str(name), size=3,
                                          color=color, alpha=alpha))
    return renderers


def build_gnss_qc_layout(data, *, file_name=None, gnss1_label=None, gnss2_label=None,
                         diff_good_max=19.9, diff_warn_max=29.9):
    """Four linked receiver plots: satellites, age, fix quality and reference station."""
    from bokeh.models import Range1d, Span, FixedTicker
    d,names=prepare_gnss_qc(data,gnss1_label=gnss1_label,gnss2_label=gnss2_label)
    header=_heading(data,d,"GNSS QC",file_name)
    if d.empty:
        return _empty(header)
    xr=_xrange(d)
    shared=Span(location=None,dimension="height",line_color="#64748b",line_width=1,line_dash="dashed")
    groups={1:[],2:[]};plots=[]
    for metric,title,ylabel,unit in [
        ("NOS","Number of satellites (NOS)","Satellites",""),
        ("DiffAge",f"Differential age — good ≤ {diff_good_max:g} s, warning ≤ {diff_warn_max:g} s","Age (s)","s"),
        ("FixQuality","GNSS Fix Quality","Fix code","")]:
        fields=[f"GNSS{i}_{metric}" for i in (1,2)]
        if metric=="FixQuality":
            yr=Range1d(-.4,9.4)
        elif metric=="DiffAge":
            valid=d[fields].stack()
            maximum=float(valid.max()) if len(valid) else 0.0
            yr=Range1d(0,max(float(diff_warn_max),maximum,1)*1.08)
        else:
            yr=_range(d,fields,kind="dop")
        p=_plot(title,ylabel,xr,yr,shared,height=245,bottom=False)
        if metric=="FixQuality":
            p.yaxis.ticker=FixedTicker(ticks=list(range(10)))
        if metric=="DiffAge":
            for limit,color in ((diff_good_max,"#5d9659"),(diff_warn_max,"#c56b32")):
                p.add_layout(Span(location=float(limit),dimension="width",line_dash="dashed",line_color=color,line_width=1.5))
        valid_any=False
        for i,field in zip((1,2),fields):
            if not d[field].notna().any():
                continue
            valid_any=True
            if metric=="FixQuality":
                series=_fix_quality_step_samples(d,field)
                rs=_gnss_chunked_lines(
                    p,series,color=COLORS[f"gnss{i}"],name=names[i],
                    line_width=2.5 if i==1 else 1.5,
                    line_dash="solid" if i==1 else "dashed",alpha=.92)
            else:
                series=d[["T",field]].rename(columns={field:"Value"}).copy()
                rs=_gnss_chunked_lines(
                    p,series,color=COLORS[f"gnss{i}"],name=names[i])
            # One common legend checkbox controls every chunk of this receiver.
            groups[i].extend(rs)
        if not valid_any:p.title.text+=" — no valid data"
        _hover(p,unit);plots.append(p)
    plots.append(add_reference_station_plot(d,names,xr,shared,groups))
    legend=[]
    for i in (1,2):
        text=(f"<b>NOS:</b> {_stat_text(d[f'GNSS{i}_NOS'])}"
              f'<div style="padding-left:27px;"><b>Age (s):</b> {_stat_text(d[f"GNSS{i}_DiffAge"])}</div>'
              f'<div style="padding-left:27px;"><b>Fix quality:</b> {_scope_text(d[f"GNSS{i}_FixQuality"])}</div>'
              f'<div style="padding-left:27px;"><b>Reference station:</b> {station_summary(d[f"GNSS{i}_RefStation"])}</div>')
        legend.append((names[i],COLORS[f"gnss{i}"],text,groups[i]))
    return _layout(header,_legend(legend,"Min / Max / Avg; fix quality and station IDs use most common values"),plots)

def _scatter(plot, samples, field, color, name, *, has_depth=False):
    from bokeh.models import ColumnDataSource
    if samples.empty or field not in samples or not samples[field].notna().any():
        return None
    cols=["T",field]
    if has_depth and "Depth" in samples and field!="Depth":
        cols.append("Depth")
    source=ColumnDataSource(samples[cols].rename(columns={field:"Value"}))
    return plot.scatter("T","Value",source=source,size=2.6,line_color=None,
                        fill_color=color,fill_alpha=.70,name=name)

# SWL_BBOX_LINKED_STACK_FIX_v1
def _scatters(plot, samples, field, color, name, *, has_depth=False):
    from rov.bbox_safe_glyphs import safe_scatter
    if samples.empty or field not in samples or not samples[field].notna().any():
        return []
    cols=["T",field]
    extras=[]
    if has_depth and "Depth" in samples and field!="Depth":
        cols.append("Depth")
        extras.append("Depth")
    series=samples[cols].rename(columns={field:"Value"})
    return safe_scatter(plot,series,color=color,name=name,extras=extras)

def _delta_stat(s):
    valid=s.dropna()
    if not len(valid):
        return _stat_text(s,signed=True)
    rms=float(np.sqrt(np.mean(valid.to_numpy(dtype=float)**2)))
    return _stat_text(valid,signed=True)+f" · RMS {rms:.2f} m"

def build_ins_usbl_layout(data, *, file_name=None, min_depth_m=None, depth_convention="elevation",
                          reject_invalid_utm=False, utm_filter_requested=False):
    """Preserve the previous coordinate/depth filter and four delta plots;
    combine depth context on one plot and add independent vessel heading."""
    from bokeh.layouts import column
    from bokeh.models import Div, Span, Range1d, HoverTool
    df=_frame(data);times=_time(df)
    base=pd.DataFrame({"T":times}).dropna(subset=["T"]).sort_values("T",kind="stable")
    header=_heading(data,base,"INS/USBL vs Time",file_name)
    if base.empty:
        return _empty(header)
    xr=_xrange(base)
    shared=Span(location=None,dimension="height",line_color="#64748b",line_width=1,line_dash="dashed")
    plots=[];prepared={};group_r={"rov1":[],"rov2":[],"vessel":[]};summaries=[]
    for pair in ("rov1","rov2"):
        name,samples,depths,counts,missing=prepare_rov_series(
            df,pair,times=times,min_depth_m=min_depth_m,depth_convention=depth_convention,
            reject_invalid_utm=reject_invalid_utm,utm_filter_requested=utm_filter_requested)
        prepared[pair]=(name,samples,depths,counts)
        summaries.append(f"<b>{escape(name)}</b>: {counts['used']:,}/{counts['total']:,} valid offset samples; "
                         f"invalid coordinates {counts['coordinates']:,}, UTM {counts['utm']:,}, "
                         f"shallow {counts['shallow']:,}, invalid depth {counts['missing_depth']:,}, "
                         f"invalid time {counts['missing_time']:,}; depth samples {counts['depth_used']:,}."
                         +(" Missing coordinate columns." if missing else ""))
        for field,label in (("DE","ΔE"),("DN","ΔN")):
            yr=_range(samples,[field],kind="delta") if len(samples) else Range1d(-1,1)
            plot=_plot(f"{name} {label} (USBL − INS)",f"{label} (m)",xr,yr,shared,height=190)
            plot.add_layout(Span(location=0,dimension="width",line_dash="dashed",line_color="#9ca3af"))
            rs=_scatters(plot,samples,field,COLORS[pair],name,has_depth=True)
            if rs:
                group_r[pair].extend(rs)
                plot.add_tools(HoverTool(renderers=rs,mode="vline",tooltips=[
                    ("Time (UTC)","@T{%F %T}"),(label,"@Value{0.00} m"),("Depth","@Depth{0.00} m")],
                    formatters={"@T":"datetime"}))
            else:
                plot.title.text+=" — no valid comparison samples"
            plots.append(plot)
    # Depth context intentionally includes all valid depth readings, not only
    # the coordinate pairs retained by the QC filters.
    depth_values=pd.concat([v[2][["Depth"]] for v in prepared.values()],ignore_index=True)
    depth=_plot("ROV depth — all valid readings","Depth (m)",xr,
                _range(depth_values,["Depth"],kind="depth"),shared,height=265)
    for pair,(name,samples,depths,counts) in prepared.items():
        group_r[pair].extend(_scatters(depth,depths,"Depth",COLORS[pair],name))
    if not any(len(v[2]) for v in prepared.values()):
        depth.title.text+=" — no valid depth samples"
    if min_depth_m is not None:
        depth.add_layout(Span(location=float(min_depth_m),dimension="width",line_dash="dashed",
                              line_color="#dc2626",line_width=1.5))
    _hover(depth,"m");plots.append(depth)
    # Heading uses all valid vessel measurements; preserve the angle wrapping
    # and circular-mean rules from the other linked navigation tabs.
    hdg,names=prepare_motion(df,"HDG")
    heading=_plot(f"{names['vessel']} HDG","HDG (deg)",xr,_range(hdg,["vessel"],kind="angle"),
                  shared,height=215,bottom=True,angle=True)
    rs=_lines(heading,hdg,"vessel",COLORS["vessel"],names["vessel"],unit="deg",circular=True)
    if rs:group_r["vessel"].extend(rs)
    else:heading.title.text+=" — no valid heading"
    _hover(heading,"deg");plots.append(heading)
    groups=[]
    for pair,(name,samples,depths,counts) in prepared.items():
        text=(f"<b>ΔE (m):</b> {_delta_stat(samples.DE)}"
              f'<div style="padding-left:27px;"><b>ΔN (m):</b> {_delta_stat(samples.DN)}</div>'
              f'<div style="padding-left:27px;"><b>Depth (m):</b> {_stat_text(depths.Depth,decimal=1)}</div>')
        groups.append((name,COLORS[pair],text,group_r[pair]))
    groups.append((names["vessel"],COLORS["vessel"],
                   f"<b>HDG (deg):</b> {_stat_text(hdg.vessel,circ=True)}",group_r["vessel"]))
    scope="All depths" if min_depth_m is None else f"Depth ≥ {float(min_depth_m):g} m"
    sign="negative MSL elevation" if depth_convention=="elevation" else "positive-down depth"
    utm="Applied" if reject_invalid_utm else "Skipped (not WGS84 UTM)" if utm_filter_requested else "Off"
    summary=Div(text=f"<b>Offset filter:</b> {escape(scope)} ({sign}) · WGS84 UTM: {utm}<br>"
                     + "<br>".join(summaries)
                     + "<br>Depth and heading show all valid readings independently of offset filters."
                     + (" Red dashed line = selected minimum depth." if min_depth_m is not None else ""),
                sizing_mode="stretch_width",styles={"font-size":"12px","line-height":"1.45"})
    return _layout(column(header,summary,sizing_mode="stretch_width",spacing=3),
                   _legend(groups,"Min / Max / Avg · circular avg for heading"),plots)
