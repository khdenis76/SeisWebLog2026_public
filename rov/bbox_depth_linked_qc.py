"""Independent dual-sensor depth scatter and paired differences, all linked in UTC."""
from __future__ import annotations
from html import escape
import math
import numpy as np
import pandas as pd
from rov.bbox_linked_qc import (
    COLORS, _name, _numeric, _time, _heading, _empty, _legend, _layout, _plot,
    _xrange, _range, _stat_text,
)
from rov.bbox_safe_glyphs import safe_scatter

DEPTH_COLORS = {1:COLORS["gnss1"],2:COLORS["gnss2"],"delta":COLORS["delta"],"exceedance":"#d63239"}

def prepare_depth_qc(data):
    frame=(data if data is not None else pd.DataFrame()).loc[:,lambda x:~x.columns.duplicated()].reset_index(drop=True)
    d=pd.DataFrame({"T":_time(frame)})
    names={i:_name(frame,f"Rov{i}Name",f"ROV{i}") for i in (1,2)}
    sensors={i:_name(frame,f"Depth{i}Name",f"Depth{i}") for i in (1,2)}
    for rov in (1,2):
        for sensor in (1,2):
            field=f"ROV{rov}_Depth{sensor}"
            # As-recorded signed values; zero is valid near the surface.
            # Existing time QC uses a broad physically plausible +/-12000 m envelope.
            d[field]=_numeric(frame,field).where(lambda x:x.abs().le(12000))
        d[f"ROV{rov}_Delta"]=d[f"ROV{rov}_Depth1"]-d[f"ROV{rov}_Depth2"]
    return d.dropna(subset=["T"]).sort_values("T",kind="stable").reset_index(drop=True),names,sensors

def depth_range(d,fields):
    # Keep recorded sign; choose conventional axis orientation for positive-down
    # values, and a normal elevation axis for negative or mixed-sign values.
    from bokeh.models import Range1d
    valid=d[fields].stack()
    if valid.empty:
        return Range1d(1,0)
    lo=float(valid.min());hi=float(valid.max())
    pad=max(2.0,(hi-lo)*.03)
    if lo>=0:
        return Range1d(hi+pad,lo-pad)
    return Range1d(lo-pad,hi+pad)

def _raw_scatter(plot,d,field,*,name,color,size):
    samples=d.loc[d[field].notna(),["T",field]].rename(columns={field:"Value"})
    return safe_scatter(plot,samples,color=color,name=name,size=size,alpha=.85)

def _paired_scatter(plot,d,rov,threshold,name):
    fields=[f"ROV{rov}_Depth1", f"ROV{rov}_Depth2", f"ROV{rov}_Delta"]
    paired=d.loc[d[fields[2]].notna(),["T",*fields]].rename(
        columns={fields[0]:"Depth1",fields[1]:"Depth2",fields[2]:"Value"})
    if threshold is None:
        return safe_scatter(plot,paired,color=DEPTH_COLORS["delta"],name=name,extras=("Depth1","Depth2"))
    exceed=paired.Value.abs()>threshold
    ok=safe_scatter(plot,paired.loc[~exceed],color=DEPTH_COLORS["delta"],
                    name=name,extras=("Depth1","Depth2"),size=3.4)
    errors=safe_scatter(plot,paired.loc[exceed],color=DEPTH_COLORS["exceedance"],
                        name=f"{name} |Δ| > {threshold:g} m",extras=("Depth1","Depth2"),size=5,alpha=.95)
    return ok+errors

def _delta_stats(s,threshold):
    valid=s.dropna()
    text=_stat_text(valid,signed=True)
    if len(valid) and threshold is not None:
        n=int(valid.abs().gt(threshold).sum())
        text+=f" · |Δ| > {threshold:g} m: {n:,} ({100*n/len(valid):.1f}%)"
    return text

def build_depth_layout(data, *, file_name=None, diff_threshold=10):
    from bokeh.layouts import column
    from bokeh.models import Div, Span, HoverTool
    if diff_threshold is not None:
        diff_threshold=float(diff_threshold)
        if not math.isfinite(diff_threshold) or diff_threshold<=0:
            raise ValueError("Depth difference threshold must be positive")
    d,names,sensors=prepare_depth_qc(data)
    header=_heading(data,d,"ROV Depth QC",file_name)
    if d.empty:
        return _empty(header)
    xr=_xrange(d)
    shared=Span(location=None,dimension="height",line_color="#64748b",line_width=1,line_dash="dashed")
    plots=[];groups={1:[],2:[],"delta":[]}
    # Use the display names attached to the selected file's Black Box configuration.
    # Keep the two channels distinguishable when the same name is entered twice.
    label=dict(sensors)
    if label[1].casefold()==label[2].casefold():
        label={i:f"{label[i]} ({i})" for i in (1,2)}
    difference=f"{label[1]} − {label[2]}"
    for rov in (1,2):
        fields=[f"ROV{rov}_Depth{i}" for i in (1,2)]
        raw=_plot(f"{names[rov]} — {label[1]} / {label[2]}","Depth / elevation (m)",xr,
                    depth_range(d,fields),shared,height=268)
        for i,field in enumerate(fields,1):
            renderers=_raw_scatter(raw,d,field,name=f"{names[rov]} · {label[i]}",
                                   color=DEPTH_COLORS[i],size=4.0 if i==1 else 2.7)
            groups[i].extend(renderers)
        if raw.renderers:
            raw.add_tools(HoverTool(renderers=raw.renderers,mode="mouse",
                         tooltips=[("Time (UTC)","@T{%F %T}"),("Series","$name"),("Depth / elevation","@Value{0.00} m")],
                         formatters={"@T":"datetime"}))
        else:
            raw.title.text+=" — no valid measurements"
        plots.append(raw)
        field=f"ROV{rov}_Delta"
        diff=_plot(f"{names[rov]} — {difference}","ΔDepth (m)",xr,
                    _range(d,[field],kind="delta"),shared,height=222,bottom=rov==2)
        diff.add_layout(Span(location=0,dimension="width",line_color="#858585",line_dash="dashed"))
        if diff_threshold is not None:
            for limit in (-diff_threshold,diff_threshold):
                diff.add_layout(Span(location=limit,dimension="width",line_color=DEPTH_COLORS["exceedance"],
                                     line_alpha=.75,line_dash="dashed"))
        rs=_paired_scatter(diff,d,rov,diff_threshold,f"{names[rov]} · {difference}")
        groups["delta"].extend(rs)
        if rs:
            diff.add_tools(HoverTool(renderers=rs,mode="mouse",tooltips=[
                ("Time (UTC)","@T{%F %T}"),("Series","$name"),
                (label[1],"@Depth1{0.00} m"),(label[2],"@Depth2{0.00} m"),(difference,"@Value{+0.00} m")],
                formatters={"@T":"datetime"}))
        else:
            diff.title.text+=" — no valid sensor pairs"
        plots.append(diff)
    legend=[]
    for i in (1,2):
        stats="<br>".join(f"<b>{escape(names[r])}:</b> {_stat_text(d[f'ROV{r}_Depth{i}'])}" for r in (1,2))
        legend.append((label[i],DEPTH_COLORS[i],stats,groups[i]))
    stats="<br>".join(f"<b>{escape(names[r])}:</b> {_delta_stats(d[f'ROV{r}_Delta'],diff_threshold)}" for r in (1,2))
    legend.append((f"ΔDepth = {difference}",DEPTH_COLORS["delta"],stats,groups["delta"]))
    detail="Recorded values retain their sign and vertical reference. Differences use only valid sensor readings from the same record."
    if diff_threshold is not None:
        detail+=f" Red points and dashed bounds identify |Δ| > {diff_threshold:g} m (diagnostic, not a datum correction)."
    summary=Div(text=escape(detail),sizing_mode="stretch_width",styles={"font-size":"12px","line-height":"1.4"})
    return _layout(column(header,summary,sizing_mode="stretch_width",spacing=3),
                   _legend(legend,"Min / Max / Avg · valid sample counts"),plots)
