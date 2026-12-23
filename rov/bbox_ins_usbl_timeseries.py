"""Linked BlackBox INS/USBL offsets and depth time series; no database writes."""
from __future__ import annotations
from html import escape

import numpy as np
import pandas as pd


def _utc_times(df):
    """Prefer the loader's UTC T column; explicitly interpret legacy day-first text."""
    name = "T" if "T" in df.columns else "TimeStamp" if "TimeStamp" in df.columns else None
    if name is None:
        return pd.Series(pd.NaT, index=df.index, dtype="datetime64[ns]")
    values = df[name]
    if pd.api.types.is_datetime64_any_dtype(values):
        return pd.to_datetime(values, errors="coerce", utc=True).dt.tz_convert(None)
    # Canonicalize the documented DD/MM/YYYY convention before pandas parses.
    text = values.astype("string").str.strip()
    text = text.str.replace(
        r"^(\d{1,2})[/-](\d{1,2})[/-](\d{4})(?=\s|T|$)",
        lambda m: f"{m[3]}-{int(m[2]):02d}-{int(m[1]):02d}", regex=True)
    try:
        parsed = pd.to_datetime(text, errors="coerce", utc=True, format="mixed")
        if parsed.notna().any() or not text.notna().any():
            return parsed.dt.tz_convert(None)
    except (TypeError, ValueError):
        pass
    # pandas versions before 2.0 may silently coerce format="mixed" to NaT.
    return pd.to_datetime(
        text.map(lambda x: pd.to_datetime(x, errors="coerce", utc=True)),
        errors="coerce", utc=True).dt.tz_convert(None)


def prepare_rov_series(df, pair, *, times=None, min_depth_m=None,
                       depth_convention="elevation", reject_invalid_utm=False,
                       utm_filter_requested=False):
    """Use the same coordinate and depth rules as the INS/USBL scatter QC.

    Depth context remains independent of coordinate validity and depth cutoff.
    Returned scatter samples require a valid timestamp as well.
    """
    if pair not in ("rov1","rov2"):
        raise ValueError("Unknown ROV pair.")
    if depth_convention not in ("elevation","positive_depth"):
        raise ValueError("Invalid depth convention.")
    if min_depth_m is not None:
        min_depth_m=float(min_depth_m)
        if not np.isfinite(min_depth_m) or not 0 < min_depth_m <= 12000:
            raise ValueError("Invalid minimum depth.")
    # Stable row positions even if the imported frame has duplicate indices.
    df=df.loc[:,~df.columns.duplicated()].reset_index(drop=True)
    times=_utc_times(df) if times is None else times.reset_index(drop=True)
    prefix=pair.upper()
    names="Rov1Name" if pair=="rov1" else "Rov2Name"
    name=prefix
    if names in df.columns:
        labels=df[names].dropna().astype(str).str.strip()
        labels=labels[labels!=""]
        if not labels.empty: name=labels.iloc[0]
    fields=[f"{prefix}_{suffix}" for suffix in ("INS_Easting","INS_Northing","USBL_Easting","USBL_Northing")]
    depth_col=f"{prefix}_Depth"
    depth = (pd.to_numeric(df[depth_col],errors="coerce").to_numpy(dtype=float,na_value=np.nan)
             if depth_col in df else np.full(len(df),np.nan))
    if depth_convention=="elevation": depth=-depth
    valid_depth=np.isfinite(depth)&(np.abs(depth)<=12000)
    valid_time=times.notna().to_numpy()
    context=pd.DataFrame({"T":times,"Depth":depth}).loc[valid_time&valid_depth].sort_values("T",kind="stable")
    # Do not invent any coordinate data if columns are missing.
    missing=[c for c in fields if c not in df]
    if missing:
        coords=np.full((len(df),4),np.nan)
    else:
        coords=df[fields].apply(pd.to_numeric,errors="coerce").to_numpy(dtype=float,na_value=np.nan)
    valid_coords=np.isfinite(coords).all(axis=1)&(coords!=0.0).all(axis=1)&(np.abs(coords)<1e20).all(axis=1)
    utm_valid=np.ones(len(df),dtype=bool)
    if reject_invalid_utm:
        e=coords[:,[0,2]]; n=coords[:,[1,3]]
        utm_valid=((e>=100000)&(e<=900000)).all(axis=1)&((n>=0)&(n<=10000000)).all(axis=1)
    base=valid_coords & utm_valid
    shallow=np.zeros(len(df),dtype=bool)
    invalid_depth=np.zeros(len(df),dtype=bool)
    if min_depth_m is not None:
        shallow=valid_depth & (depth < min_depth_m)
        invalid_depth=~valid_depth
    eligible=base & ~shallow & ~invalid_depth
    keep=eligible & valid_time
    # Compute differences ONLY for retained rows (avoid subtracting malformed coordinates).
    c=coords[keep]
    samples=pd.DataFrame({"T":times[keep].to_numpy(), "DE":c[:,2]-c[:,0], "DN":c[:,3]-c[:,1],
                          "Depth":np.where(valid_depth[keep],depth[keep],np.nan)}).sort_values("T",kind="stable")
    counts=dict(total=len(df), coordinates=int((~valid_coords).sum()),
                utm=int((valid_coords & ~utm_valid).sum()),
                shallow=int((base&shallow).sum()),
                missing_depth=int((base&invalid_depth).sum()),
                missing_time=int((eligible&~valid_time).sum()),used=int(keep.sum()),
                depth_used=len(context))
    return name,samples,context,counts,missing


def build_ins_usbl_time_series(data, *, min_depth_m=None, depth_convention="elevation",
                               reject_invalid_utm=False, utm_filter_requested=False):
    """Six independent Y scales and one linked UTC X range."""
    from bokeh.layouts import column, gridplot
    from bokeh.models import ColumnDataSource, Div, HoverTool, Range1d, Span, DataRange1d
    from bokeh.plotting import figure

    df=(data if data is not None else pd.DataFrame()).loc[:,lambda x:~x.columns.duplicated()].reset_index(drop=True)
    times=_utc_times(df)
    valid=times.dropna()
    if valid.empty:
        return column(Div(text="No valid timestamps in the selected BlackBox file."),sizing_mode="stretch_width")
    lo=valid.min(); hi=valid.max()
    if lo==hi:
        lo-=pd.Timedelta(seconds=1); hi+=pd.Timedelta(seconds=1)
    xr=Range1d(start=lo.to_pydatetime(),end=hi.to_pydatetime())
    scope="All depths" if min_depth_m is None else f"Depth ≥ {float(min_depth_m):g} m"
    sign="negative MSL elevation" if depth_convention=="elevation" else "positive-down depth"
    utm_label="Applied" if reject_invalid_utm else "Skipped (not WGS84 UTM)" if utm_filter_requested else "Off"
    summaries=[]; panels=[]
    colors={"rov1":"#2563eb","rov2":"#ca580c"}
    for pair in ("rov1","rov2"):
        name,samples,depths,counts,missing=prepare_rov_series(
            df,pair,times=times,min_depth_m=min_depth_m,depth_convention=depth_convention,
            reject_invalid_utm=reject_invalid_utm,utm_filter_requested=utm_filter_requested)
        label=f"{name} ({pair.upper()})" if name!=pair.upper() else name
        safe_label=escape(label)
        summaries.append(f"<b>{safe_label}</b> — QC {counts['used']:,}/{counts['total']:,}; "
                        f"excluded: coordinates {counts['coordinates']:,}, UTM {counts['utm']:,}, "
                        f"shallow {counts['shallow']:,}, invalid depth {counts['missing_depth']:,}, "
                        f"invalid time {counts['missing_time']:,}; depth samples {counts['depth_used']:,}."
                        +(" Missing coordinate columns." if missing else ""))
        src=ColumnDataSource(samples)
        for field,delta in [("DE","ΔE"),("DN","ΔN")]:
            if samples.empty:
                title=f"{label} {delta} — no valid comparison samples"
            else:
                vals=samples[field].to_numpy()
                title=f"{label} {delta} | N={len(vals):,}  Mean {np.mean(vals):+.2f} m  RMS {np.sqrt(np.mean(vals**2)):.2f} m"
            p=figure(title=title,y_axis_label=f"{delta} (m)",x_axis_type="datetime",x_range=xr,
                     height=165,min_height=145,sizing_mode="stretch_width",
                     tools="xpan,xwheel_zoom,xbox_zoom,reset,save",active_scroll="xwheel_zoom",
                     toolbar_location=None)
            p.title.text_font_size="10pt"
            p.add_layout(Span(location=0,dimension="width",line_color="#9ca3af",line_dash="dashed"))
            if not samples.empty:
                r=p.scatter("T",field,source=src,size=2.5,alpha=.65,color=colors[pair],line_color=None)
                p.add_tools(HoverTool(renderers=[r],tooltips=[
                    ("UTC","@T{%F %T}"),(delta,f"@{field}{{0.00}} m"),("Depth","@Depth{0.00} m")],
                    formatters={"@T":"datetime"}))
            else:
                p.y_range=Range1d(-1,1)
            panels.append(p)

        dp=figure(title=f"{label} Depth — all valid depth samples",
                  y_axis_label="Depth (m)",x_axis_type="datetime",x_range=xr,
                  y_range=DataRange1d(flipped=True),height=165,min_height=145,
                  sizing_mode="stretch_width",tools="xpan,xwheel_zoom,xbox_zoom,reset,save",
                  active_scroll="xwheel_zoom",toolbar_location=None)
        dp.title.text_font_size="10pt"
        if not depths.empty:
            dr=dp.scatter("T","Depth",source=ColumnDataSource(depths),size=2.5,color=colors[pair],alpha=.65,line_color=None)
            dp.add_tools(HoverTool(renderers=[dr],tooltips=[("UTC","@T{%F %T}"),("Depth","@Depth{0.00} m")],
                                   formatters={"@T":"datetime"}))
        else:
            dp.title.text=f"{label} Depth — no valid depth samples"
            dp.y_range=Range1d(1,-1)
        if min_depth_m is not None:
            dp.add_layout(Span(location=float(min_depth_m),dimension="width",line_color="#dc2626",
                               line_dash="dashed",line_width=1.5))
        panels.append(dp)

    for p in panels[:-1]:
        p.xaxis.visible=False
    panels[-1].xaxis.axis_label="Timestamp (UTC)"
    # Same x_range reference on every chart; pan, box zoom, reset and wheel zoom
    # operate on time synchronously. Scatter does not bridge excluded intervals.
    summary=Div(text=f"<b>INS/USBL:</b> USBL − INS | {scope} ({sign}) | WGS84 UTM: {utm_label}"
                     f"<br>{'<br>'.join(summaries)}<br>Depth panels show all valid depth samples."
                     + (" Red dashed line = selected minimum depth." if min_depth_m is not None else ""),
                sizing_mode="stretch_width",styles={"font-size":"12px","line-height":"1.45"})
    charts=gridplot([[p] for p in panels],toolbar_location="right",merge_tools=True,sizing_mode="stretch_width")
    return column(summary,charts,sizing_mode="stretch_width")
