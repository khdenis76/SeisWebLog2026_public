"""Discrete GNSS reference-station observations for the linked BlackBox QC page."""
from __future__ import annotations
from html import escape
import math
import numpy as np
import pandas as pd

from rov.bbox_linked_qc import COLORS, _plot
from rov.bbox_safe_glyphs import bounded_chunks

def station_values(frame, field):
    """Station identifiers are categories, not measurements. Keep their text exactly."""
    if field not in frame:
        return pd.Series(pd.NA, index=frame.index, dtype="string")
    values=frame[field].astype("string").str.strip()
    missing=values.str.lower().isin({"", "nan", "none", "null", "na", "n/a", "nat", "inf", "-inf", "+inf"})
    sentinel=values.str.match(r"^(?:-2147483648|2147483647)(?:\.0+)?$", na=False)
    return values.mask(missing | sentinel)

def station_summary(series):
    valid=series.dropna()
    if valid.empty:
        return '<b style="color:#9f2727;">No valid station data</b>'
    counts=valid.value_counts()
    # Stable, compact summary; all actual identifiers are available on the plot.
    return (f"{len(counts):,} distinct · most common {escape(str(counts.index[0]))} "
            f'<span style="color:#738191;">(n={len(valid):,})</span>')

def station_categories(data):
    """Return one shared categorical codebook in order of first appearance."""
    fields=["GNSS1_RefStation","GNSS2_RefStation"]
    # Read time-sorted observations in row order; do not convert numeric-looking IDs.
    vals=data[fields].to_numpy(dtype=object).ravel()
    return list(dict.fromkeys(str(v) for v in vals if not pd.isna(v)))

def add_reference_station_plot(data, names, xr, shared, groups):
    from bokeh.models import Range1d, FixedTicker, ColumnDataSource, HoverTool
    fields=["GNSS1_RefStation","GNSS2_RefStation"]
    categories=station_categories(data)
    n=len(categories)
    mapping={v:i for i,v in enumerate(categories)}
    height=min(430,max(245,120+18*n))
    plot=_plot("GNSS Reference Station (recorded ID)", "Reference station ID",xr,
               Range1d(-.6,max(.6,n-.4)),shared,height=height,bottom=True)
    # A station ID is categorical, so no false interpolation or numeric ordering.
    step=max(1,math.ceil(n/18))
    ticks=list(range(0,n,step))
    if n and n-1 not in ticks:
        ticks.append(n-1)
    plot.yaxis.ticker=FixedTicker(ticks=ticks)
    plot.yaxis.major_label_overrides={i:categories[i] for i in ticks}
    tool_renderers=[]
    for i,field in enumerate(fields,1):
        valid=data.loc[data[field].notna(),["T",field]].copy()
        if valid.empty:
            continue
        valid["Code"]=valid[field].map(mapping)
        for chunk in bounded_chunks(valid):
            source=ColumnDataSource(data={
                "T":chunk["T"].to_numpy(dtype="datetime64[ms]").astype("int64").astype("float64"),
                "Value":chunk["Code"].to_numpy(dtype=np.float64),
                "Station":chunk[field].astype(str).tolist(),
            })
            # Use contrasting markers so coincident IDs from the two receivers remain visible.
            renderer=plot.scatter("T","Value",source=source,name=names[i],
                                  marker="circle" if i==1 else "diamond",
                                  size=5.5 if i==1 else 3.4,line_color=None,
                                  fill_color=COLORS[f"gnss{i}"],fill_alpha=.9)
            groups[i].append(renderer)
            tool_renderers.append(renderer)
    if tool_renderers:
        plot.add_tools(HoverTool(renderers=tool_renderers,mode="mouse",
            tooltips=[("Time (UTC)","@T{%F %T}"),("GNSS","$name"),("Reference station","@Station")],
            formatters={"@T":"datetime"}))
        if n>18:plot.title.text+=" — hover for all IDs"
    else:
        plot.title.text+=" — no valid station data"
    return plot
