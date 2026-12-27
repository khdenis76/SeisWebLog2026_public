"""Linked BBox QC pages: SOG, COG, HDG and HDOP/PDOP (Bokeh 3.8)."""
from __future__ import annotations
from html import escape
import numpy as np
import pandas as pd

COLORS = {"vessel": "#2570af", "rov1": "#dd7e22", "rov2": "#279650",
          "gnss1": "#2570af", "gnss2": "#dd7e22", "delta": "#7653a6"}

def _name(df, field, fallback):
    if field not in df:
        return fallback
    s = df[field].dropna().astype(str).str.strip()
    s = s[s.ne("")]
    return str(s.iloc[0]) if len(s) else fallback

def _time(frame):
    t = frame.get("T", frame.get("TimeStamp", pd.Series(pd.NaT, index=frame.index)))
    # Handle ISO timestamps, timezone-aware datetimes and legacy DD/MM/YYYY.
    if not pd.api.types.is_datetime64_any_dtype(t):
        t = t.astype("string").str.strip().str.replace(
            r"^(\d{1,2})[/-](\d{1,2})[/-](\d{4})(?=\s|T|$)",
            lambda m: f"{m[3]}-{int(m[2]):02d}-{int(m[1]):02d}", regex=True)
    try:
        result = pd.to_datetime(t, errors="coerce", utc=True, format="mixed")
    except (TypeError, ValueError):
        result = pd.to_datetime(t, errors="coerce", utc=True)
    if result.isna().all() and len(t):
        result = pd.to_datetime(t, errors="coerce", utc=True)
    return result.dt.tz_convert(None)

def _numeric(frame, col):
    v = pd.to_numeric(frame[col], errors="coerce") if col in frame else pd.Series(np.nan, index=frame.index)
    return v.where(np.isfinite(v))

def prepare_motion(data, metric):
    """Return raw-time aligned validated series; Depth1 in positive-down convention."""
    if metric not in {"SOG", "COG", "HDG"}:
        raise ValueError("Unknown motion QC metric")
    frame = (data if data is not None else pd.DataFrame()).loc[:, lambda x: ~x.columns.duplicated()].reset_index(drop=True)
    d = pd.DataFrame({"T": _time(frame)})
    names = {k: _name(frame, col, fallback) for k, col, fallback in [
        ("vessel", "VesselName", "Vessel"), ("rov1", "Rov1Name", "ROV1"),
        ("rov2", "Rov2Name", "ROV2")]}
    for key, field in [("vessel", "Vessel"+metric), ("rov1", "ROV1_"+metric), ("rov2", "ROV2_"+metric)]:
        value = _numeric(frame, field)
        if metric == "SOG":
            # Zero SOG is real. Drop invalid negative/non-finite/sentinel readings.
            d[key] = value.where(value.ge(0) & value.lt(1e20) & value.ne(2147483647))
        else:
            # Some logs contain signed near-north headings (e.g. -4.02°).
            # Accept signed angle range; reject numeric sentinels, then wrap to [0,360).
            d[key] = value.where(value.between(-360, 360)) % 360.0
    for key, field in [("depth1","ROV1_Depth1"),("depth2","ROV2_Depth1")]:
        value = _numeric(frame, field).where(lambda x: x.abs().le(12000))
        # Island Pride DQ is negative elevation. Preserve already positive-down
        # logs; infer convention from the median of valid nonzero readings.
        nonzero = value[value.notna() & value.ne(0)]
        d[key] = -value if len(nonzero) and float(nonzero.median()) < 0 else value
    return d.dropna(subset=["T"]).sort_values("T",kind="stable").reset_index(drop=True), names

def _stat(s, circular=False, p95=False):
    s = s.dropna()
    if not len(s):
        return None
    avg = float(s.mean())
    if circular:
        unit = np.exp(1j*np.radians(s.to_numpy(dtype=float)))
        vector = unit.mean()
        avg = float(np.degrees(np.angle(vector)) % 360.0) if abs(vector)>1e-8 else None
        if avg is not None and (avg >= 359.999999 or avg < 1e-8):
            avg = 0.0
    out = dict(n=int(len(s)), min=float(s.min()), max=float(s.max()), mean=avg)
    if p95:
        out["p95"] = float(s.quantile(.95))
    return out

def _stat_text(series, *, decimal=2, circ=False, p95=False, signed=False):
    s = _stat(series,circular=circ,p95=p95)
    if s is None:
        return '<b style="color:#9f2727;">No valid data</b>'
    form = f"+.{decimal}f" if signed else f".{decimal}f"
    def val(x): return format(x,form) if x is not None else "undefined"
    a = f"{val(s['min'])} / {val(s['max'])} / {val(s['mean'])}"
    if p95:
        a += f" / {val(s['p95'])}"
    return a + f' <span style="color:#738191;">(n={s["n"]:,})</span>'

def _range(d, keys, *, kind):
    from bokeh.models import Range1d
    samples = [d[k].dropna() for k in keys if k in d and d[k].notna().any()]
    if not samples:
        return Range1d(0,360) if kind=="angle" else Range1d(1,0) if kind=="depth" else Range1d(0,1)
    low = min(float(s.min()) for s in samples); high = max(float(s.max()) for s in samples)
    if kind=="angle":
        # Keep full compass when the trace spans north; otherwise show narrow
        # heading changes, e.g. vessel HDG around 170 degrees, in useful detail.
        if high-low >= 300:
            return Range1d(0,360)
        pad=max(2.0,(high-low)*.12)
        return Range1d(max(0,low-pad),min(360,high+pad))
    if kind=="sog":
        # Raise the upper bound just enough to keep all measured speeds visible.
        return Range1d(0, max(.1, np.ceil(high*1.08*10)/10))
    if kind=="depth":
        pad=max(2.0,(high-low)*.03)
        return Range1d(high+pad, low-pad)
    if kind=="delta":
        lo=min(0,low); hi=max(0,high); pad=max(.02,(hi-lo)*.08)
        return Range1d(lo-pad,hi+pad)
    pad=max(.02,(high-low)*.09)
    return Range1d(max(0,low-pad),high+pad)

def _xrange(d):
    from bokeh.models import Range1d
    lo=d["T"].min();hi=d["T"].max()
    if lo==hi:
        lo-=pd.Timedelta(seconds=1);hi+=pd.Timedelta(seconds=1)
    return Range1d(start=lo.to_pydatetime(),end=hi.to_pydatetime())

def _plot(title, ylabel, xr, yr, span, *, height=240, bottom=False, angle=False):
    from bokeh.plotting import figure
    from bokeh.models import CrosshairTool, FixedTicker
    p=figure(title=title,x_axis_type="datetime",x_range=xr,y_range=yr,
             height=height,sizing_mode="stretch_width",
             tools="xpan,xwheel_zoom,xbox_zoom,reset,save", active_scroll="xwheel_zoom",
             min_border_left=78,min_border_right=15,toolbar_location=None,
             outline_line_color="#d8dee5")
    p.title.text_font_size="13px"; p.title.text_color="#24364b"
    p.yaxis.axis_label=ylabel;p.yaxis.axis_label_text_font_style="normal"
    p.grid.grid_line_color="#e3e8ed";p.grid.grid_line_alpha=.8
    p.xaxis.visible=bottom
    if bottom:
        p.xaxis.axis_label="Time (UTC)"
    if angle and yr.start==0 and yr.end==360:
        p.yaxis.ticker=FixedTicker(ticks=[0,90,180,270,360])
    p.add_tools(CrosshairTool(dimensions="height",overlay=span))
    return p

def _heading(data, d, title, fallback):
    from bokeh.models import Div
    frame=data if data is not None else pd.DataFrame()
    name=_name(frame,"FileName",str(fallback or "Unknown BBOX file"))
    # Selected filename preferred; loaded DataFrame also contains exact database filename.
    lo=d["T"].min();hi=d["T"].max()
    period=f"{lo:%d %b %Y %H:%M:%S} – {hi:%d %b %Y %H:%M:%S} UTC" if len(d) else "No valid timestamps"
    return Div(text=f'<div style="font-size:16px;font-weight:700;color:#203247;">{escape(title)}</div>'
                    f'<div style="font-size:13px;overflow-wrap:anywhere;color:#203247;margin-top:3px;"><b>BBOX file:</b> {escape(name)}</div>'
                    f'<div style="font-size:12px;color:#586a7b;margin-top:3px;">{escape(period)} · {len(d):,} records</div>',
               sizing_mode="stretch_width",min_height=66)

def _legend(groups, detail):
    """One shared responsive legend box, with independent show/hide for each group."""
    from bokeh.layouts import column, row
    from bokeh.models import CheckboxGroup, Div, CustomJS
    parts=[]
    for name, color, text, renderers in groups:
        cb=CheckboxGroup(labels=[str(name)],active=[0] if renderers else [],disabled=not bool(renderers),
                         height=24,sizing_mode="stretch_width")
        cb.styles={"color":color,"font-weight":"bold","font-size":"14px"}
        cb.js_on_change("active",CustomJS(args={"rs":renderers},code="for (const r of rs) r.visible = cb_obj.active.includes(0);"))
        content=Div(text=f'<div style="padding:2px 4px;font:12px Arial;color:#27384a;overflow-wrap:anywhere;">'
                         f'<span style="display:inline-block;background:{color};width:20px;height:3px;vertical-align:middle;margin-right:6px;"></span>'
                         f'{text}</div>',sizing_mode="stretch_width",min_height=42)
        parts.append(column(cb,content,sizing_mode="stretch_width",spacing=0))
    top=Div(text=f'<b>Shared legend</b> &nbsp; <span style="color:#6b7280;">{escape(detail)} · uncheck to hide curves</span>',
            sizing_mode="stretch_width",min_height=20)
    return column(top,row(*parts,sizing_mode="stretch_width",spacing=6),sizing_mode="stretch_width",spacing=3,
                  styles={"border":"1px solid #d8dee5","border-radius":"6px","background-color":"#f7fafc","padding":"8px 10px"})

def _layout(header, legend, plots):
    from bokeh.layouts import column, gridplot
    grid=gridplot([[p] for p in plots],toolbar_location="right",merge_tools=True,
                  toolbar_options={"logo":None,"autohide":False},sizing_mode="stretch_width")
    return column(header,legend,grid,sizing_mode="stretch_width",spacing=8)

def _empty(header):
    from bokeh.layouts import column
    from bokeh.models import Div
    return column(header,Div(text="No valid timestamps in the selected BlackBox file."),sizing_mode="stretch_width")

def _line(plot, d, field, color, label, *, unit, circular=False):
    from bokeh.models import ColumnDataSource
    if not d[field].notna().any():
        return None
    series=d[["T",field]].rename(columns={field:"Value"}).copy()
    if circular:
        # Split lines at the 0/360 seam without deleting a measured point.
        crossed=(series.Value.diff().abs()>180).to_numpy()
        if crossed.any():
            # Insert NaN immediately before each wrap sample; retain the original value.
            base=series.assign(order=np.arange(len(series))*2+1)
            extra=base.loc[crossed,["T","order"]].copy()
            extra["order"]-=1;extra["Value"]=np.nan
            series=pd.concat([base,extra],ignore_index=True).sort_values("order",kind="stable").drop(columns="order")
    source=ColumnDataSource(series)
    r=plot.line("T","Value",source=source,line_color=color,line_width=1.3,alpha=.90,name=str(label))
    return r

# SWL_BBOX_LINKED_STACK_FIX_v1
def _lines(plot, d, field, color, label, *, unit, circular=False):
    from rov.bbox_safe_glyphs import line_samples, safe_lines
    if field not in d or not d[field].notna().any():
        return []
    return safe_lines(plot,line_samples(d,field,circular=circular),
                      color=color,name=label)

def _hover(plot,unit):
    from bokeh.models import HoverTool, GlyphRenderer
    rs=[r for r in plot.renderers if isinstance(r,GlyphRenderer)]
    if rs:
        plot.add_tools(HoverTool(renderers=rs,mode="vline",
                       tooltips=[("Time (UTC)","@T{%F %T}"),("Series","$name"),("Value",f"@Value{{0.00}} {unit}")],
                       formatters={"@T":"datetime"}))

def build_motion_layout(data, metric="SOG", *, file_name=None):
    from bokeh.models import Span
    metric=str(metric).upper()
    d,names=prepare_motion(data,metric)
    header=_heading(data,d,f"{metric} & ROV Depth1",file_name)
    if d.empty:
        return _empty(header)
    xr=_xrange(d)
    shared=Span(location=None,dimension="height",line_color="#64748b",line_width=1,line_dash="dashed")
    angle=metric in {"COG","HDG"};unit="deg" if angle else "kn";kind="angle" if angle else "sog"
    vessel=_plot(f"Vessel {metric}",f"{metric} ({unit})",xr,_range(d,["vessel"],kind=kind),shared,height=225,angle=angle)
    rov=_plot(f"ROV {metric}",f"{metric} ({unit})",xr,_range(d,["rov1","rov2"],kind=kind),shared,height=265,angle=angle)
    dn=_name(data if data is not None else pd.DataFrame(),"Depth1Name","").strip()
    depth_title="ROV Depth1" + (f" — {dn}" if dn else "")
    depth=_plot(depth_title,"Depth (m)",xr,_range(d,["depth1","depth2"],kind="depth"),shared,height=300,bottom=True)
    groups=[]
    for key,plot,depthfield in [("vessel",vessel,None),("rov1",rov,"depth1"),("rov2",rov,"depth2")]:
        rs=_lines(plot,d,key,COLORS[key],names[key],unit=unit,circular=angle)
        text=f"<b>{metric} ({unit}):</b> "+_stat_text(d[key],circ=angle)
        if depthfield:
            rs.extend(_lines(depth,d,depthfield,COLORS[key],names[key],unit="m"))
            text+=f'<div style="padding-left:27px;"><b>Depth (m):</b> {_stat_text(d[depthfield],decimal=1)}</div>'
        groups.append((names[key],COLORS[key],text,rs))
    for p,u in ((vessel,unit),(rov,unit),(depth,"m")):_hover(p,u)
    return _layout(header,_legend(groups,"Min / Max / Avg"+(" (circular for angles)" if angle else "")), [vessel,rov,depth])

def build_dop_layout(data, *, file_name=None, hdop_good_max=2.0, hdop_warn_max=4.0):
    # Keep existing validation, raw-header resolver, and DOP data-preparation module unchanged.
    from rov.bbox_dop_qc import prepare_dop
    from bokeh.models import Span
    d,names=prepare_dop(data)
    header=_heading(data,d,"GNSS HDOP / PDOP QC",file_name)
    if d.empty:
        return _empty(header)
    xr=_xrange(d)
    shared=Span(location=None,dimension="height",line_color="#64748b",line_width=1,line_dash="dashed")
    grouped={1:[],2:[],"delta":[]};plots=[]
    for metric in ("HDOP","PDOP","Delta_HDOP","Delta_PDOP"):
        delta=metric.startswith("Delta_");unit=metric.removeprefix("Delta_")
        fields=[metric] if delta else [f"GNSS{i}_{metric}" for i in (1,2)]
        title=f"Δ{unit} — {names[1]} minus {names[2]}" if delta else f"GNSS {unit} vs Time"
        p=_plot(title,("Δ" if delta else "")+unit,xr,_range(d,fields,kind="delta" if delta else "dop"),shared,
                height=225,bottom=metric=="Delta_PDOP")
        if delta:
            rs=_lines(p,d,metric,COLORS["delta"],f"Δ{unit}",unit="")
            if rs:grouped["delta"].extend(rs)
            else:p.title.text+=" — no valid pairs"
            p.add_layout(Span(location=0,dimension="width",line_dash="dashed",line_color="#858585"))
        else:
            has_data=False
            for i,key in ((1,"gnss1"),(2,"gnss2")):
                rs=_lines(p,d,f"GNSS{i}_{metric}",COLORS[key],names[i],unit="")
                if rs:grouped[i].extend(rs);has_data=True
            if not has_data:p.title.text+=" — no valid data"
            if metric=="HDOP":
                for limit in (hdop_good_max,hdop_warn_max):
                    if limit is not None:
                        p.add_layout(Span(location=float(limit),dimension="width",line_dash="dashed",line_color="#999999",line_alpha=.5))
        _hover(p,"")
        plots.append(p)
    groups=[]
    for i,key in ((1,"gnss1"),(2,"gnss2")):
        text=(f"<b>HDOP:</b> "+_stat_text(d[f"GNSS{i}_HDOP"],p95=True)+
              f'<div style="padding-left:27px;"><b>PDOP:</b> {_stat_text(d[f"GNSS{i}_PDOP"],p95=True)}</div>')
        groups.append((names[i],COLORS[key],text,grouped[i]))
    delta=(f"<b>ΔHDOP:</b> "+_stat_text(d.Delta_HDOP,signed=True)+
           f'<div style="padding-left:27px;"><b>ΔPDOP:</b> {_stat_text(d.Delta_PDOP,signed=True)}</div>')
    groups.append(("GNSS1 − GNSS2",COLORS["delta"],delta,grouped["delta"]))
    return _layout(header,_legend(groups,"Min / Max / Avg / P95 (P95 for raw DOP only)"),plots)
