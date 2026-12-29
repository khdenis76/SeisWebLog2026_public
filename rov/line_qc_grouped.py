"""Grouped selected-line QC. Read-only; no corrections to stored coordinates."""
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


# Subject minus reference throughout. Z is the signed stored water-depth/elevation value.
COMPARISONS = {
    "deplxyz": ("Deployment", "Preplot", "xyz"),
    "deplpre": ("Deployment", "Preplot", "offsets"),
    "recxyz": ("Recovery", "Preplot", "xyz"),
    "recpre": ("Recovery", "Preplot", "offsets"),
    "recvsdep": ("Recovery", "Deployment", "difference"),
    "fbxyz": ("First Break", "Preplot", "xyz"),
    "fbpre": ("First Break", "Preplot", "offsets"),
    "fbvsdepl": ("First Break", "Deployment", "xyz"),
    "fbvsrec": ("First Break", "Recovery", "xyz"),
    "fbvsrec_offsets": ("First Break", "Recovery", "offsets"),
}
PLOT_KEYS = frozenset(COMPARISONS) | {"water", "recwater", "deptiming", "rectiming", "map", "map_full"} | {"deplbullseye"} | {"recbullseye"} | {"fbbullseye"}


def _read_fb(db_path, line):
    """Read only the selected line, never the full REC_DB table."""
    if not db_path:
        return pd.DataFrame(), "REC_DB is unavailable."
    try:
        with closing(sqlite3.connect(Path(db_path).resolve().as_uri()+"?mode=ro", uri=True)) as conn:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(REC_DB)")}
            if not {"Line", "Point", "REC_X", "REC_Y"}.issubset(cols):
                return pd.DataFrame(), "REC_DB is missing required coordinate columns."
            fields = [c for c in ("Line","Point","NODE_ID","Preplot_FK","TIER","RPI","RPRE_X","RPRE_Y",
                                  "REC_X","REC_Y","REC_Z","DEPLOYTM","PICKUPTM") if c in cols]
            fb = pd.read_sql_query("SELECT "+",".join('"'+c+'"' for c in fields)+
                                   " FROM REC_DB WHERE Line = ?", conn, params=(int(line),))
        return fb, "" if len(fb) else "No First Break data has been loaded for this line."
    except (OSError, ValueError, sqlite3.Error, pd.errors.DatabaseError):
        return pd.DataFrame(), "REC_DB lookup failed. Check the project database."


def _valid_pair(e, n):
    return e.notna() & n.notna() & e.ne(0) & n.ne(0)


def _xy(frame, e, n):
    e, n = _number(frame, e), _number(frame, n)
    ok = _valid_pair(e,n)
    return e.where(ok), n.where(ok)


def _z(frame, name):
    z = _number(frame, name)
    return z.where(z.ne(0))


def _op(frame, operation):
    suffix = "1" if operation == "Recovery" else ""
    rov, timestamp = _text(frame,"ROV"+suffix), _text(frame,"TimeStamp"+suffix)
    return suffix, rov, timestamp, rov.ne("") | timestamp.ne("")


def _match_fb(fb, dsr):
    """Conservative one-to-one DSR matching. No cartesian joins or arbitrary first row."""
    groups = {}
    for i, station in _number(dsr,"Station").items():
        if pd.notna(station):
            groups.setdefault(station, []).append(i)
    matches = []
    for i, sta in _number(fb,"Point").items():
        candidates = groups.get(sta, [])
        if not candidates:
            matches.append(None)
            continue
        # Exact identifiers take priority. Station/tier/FK may still uniquely identify
        # a receiver when DSR and REC_DB use different node-ID representations.
        node = str(fb.at[i,"NODE_ID"]).strip().casefold() if "NODE_ID" in fb and pd.notna(fb.at[i,"NODE_ID"]) else ""
        if node and node not in {"0","nan","none"}:
            exact = []
            for j in candidates:
                ids = {str(dsr.at[j,k]).strip().casefold() for k in ("Node","NODE_HEX_ID")
                       if k in dsr and pd.notna(dsr.at[j,k]) and str(dsr.at[j,k]).strip() not in ("","0")}
                if node in ids:
                    exact.append(j)
            # Some REC_DB NODE_ID values and DSR Node values use different identifier formats.
            # If there is no exact match, retain only unambiguous station/tier matches.
            if exact:
                candidates = exact
        for a,b in (("TIER","TIER"),("Preplot_FK","RLPreplot_FK")):
            if a in fb and b in dsr and pd.notna(fb.at[i,a]):
                val = pd.to_numeric(fb.at[i,a],errors="coerce")
                if pd.notna(val) and val > 0:
                    known = [j for j in candidates if pd.notna(pd.to_numeric(dsr.at[j,b],errors="coerce"))
                             and pd.to_numeric(dsr.at[j,b],errors="coerce") > 0]
                    if known:
                        candidates = [j for j in candidates if pd.to_numeric(dsr.at[j,b],errors="coerce")==val]
        matches.append(candidates[0] if len(candidates)==1 else None)
    # Never pair multiple REC_DB rows to one DSR row without a revision-selection rule.
    counts = pd.Series([m for m in matches if m is not None],dtype=float).value_counts()
    return [j if j is not None and counts.get(j,0)==1 else None for j in matches]


def prepare_comparison(df, line, key, db_path=None, line_bearing=None):
    subject, reference, mode = COMPARISONS[key]
    df = df.copy().reset_index(drop=True) if df is not None else pd.DataFrame()
    note = []
    if subject == "First Break":
        fb, fb_note = _read_fb(db_path,line)
        if fb_note: note.append(fb_note)
        fb = fb.loc[_number(fb,"Point").notna()].reset_index(drop=True)
        matches = _match_fb(fb,df)
        matched = df.reindex([j if j is not None else -1 for j in matches]).reset_index(drop=True)
        valid_match = pd.Series([j is not None for j in matches], index=fb.index, dtype=bool)
        if len(fb) and not valid_match.all():
            note.append(f"{int((~valid_match).sum())} First Break rows lack a unique DSR station match; DSR comparisons are not calculated for them.")
        work = matched
        station = _number(fb,"Point")
        node = _text(fb,"NODE_ID")
        pre_e, pre_n = _xy(fb,"RPRE_X","RPRE_Y")
        pp_e,pp_n = _xy(work,"PreplotEasting","PreplotNorthing")
        pre_e,pre_n = pre_e.where(pre_e.notna(),pp_e),pre_n.where(pre_n.notna(),pp_n)
        # Planned-depth lookup uses confirmed station and REC_DB planned coordinates.
        planned = work.copy()
        planned["Station"], planned["PreplotEasting"], planned["PreplotNorthing"] = station,pre_e,pre_n
        if "Preplot_FK" in fb: planned["RLPreplot_FK"] = _number(fb,"Preplot_FK")
        if "TIER" in fb: planned["TIER"] = _number(fb,"TIER")
        fb_e,fb_n = _xy(fb,"REC_X","REC_Y")
        fb_z = _z(fb,"REC_Z")
        suffix, rov, timestamp, op_valid = _op(work, "Recovery" if reference=="Recovery" else "Deployment")
        rov = rov.replace("","Unknown ROV")
        timestamp = timestamp.where(timestamp.ne(""),_text(fb,"PICKUPTM" if reference=="Recovery" else "DEPLOYTM"))
        active = pd.Series(True,index=fb.index,dtype=bool)
        if reference != "Preplot": active = valid_match & op_valid
    else:
        work = df.loc[_number(df,"Station").notna()].reset_index(drop=True)
        station,node = _number(work,"Station"),_text(work,"Node")
        pre_e,pre_n = _xy(work,"PreplotEasting","PreplotNorthing")
        suffix,rov,timestamp,active = _op(work,subject)
        rov = rov.replace("","Unknown ROV")
        planned = work
        if reference=="Deployment":
            _,_,_,dep_active = _op(work,"Deployment")
            active = active & dep_active
    data = pd.DataFrame({"station":station,"node":node,"rov":rov,"timestamp":timestamp,
                         "pre_e":pre_e,"pre_n":pre_n,"active":active})
    data = data.reset_index(drop=True)
    # Project heading preferred; station-increasing vector is a fallback.
    heading, heading_source = _bearing(line_bearing, data)
    pre_z = pd.Series(np.nan,index=data.index,dtype=float)
    if reference=="Preplot" and mode=="xyz":
        pre_z,z_note = _preplot_z(planned,db_path,line)
        note.append(z_note)
    data["pre_z"] = pre_z.where(active)
    prefixes = ["fb"] if subject=="First Break" and reference=="Preplot" else ["pri","sec"]

    for p in prefixes:
        kind = "Primary" if p=="pri" else "Secondary"
        if subject=="First Break":
            e,n,z = fb_e,fb_n,fb_z
        else:
            e,n = _xy(work,kind+"Easting"+suffix,kind+"Northing"+suffix)
            z = _z(work,kind+"Elevation"+suffix)
        if reference=="Preplot":
            re,rn,rz = pre_e,pre_n,pre_z
        else:
            rs = "1" if reference=="Recovery" else ""
            re,rn = _xy(work,kind+"Easting"+rs,kind+"Northing"+rs)
            rz = _z(work,kind+"Elevation"+rs)
        # No vertical datum or sign conversion. Actual stored Z, even with no XY fix.
        for name,value in (("e",e),("n",n),("actual_z",z),("ref_e",re),("ref_n",rn),("ref_z",rz)):
            data[p+"_"+name] = value.where(active)
        de,dn = (e-re).where(active),(n-rn).where(active)
        data[p+"_dx"],data[p+"_dy"],data[p+"_radial"] = de,dn,np.hypot(de,dn)
        angle = math.radians(heading) if heading is not None else None
        data[p+"_inline"] = de*math.sin(angle)+dn*math.cos(angle) if angle is not None else np.nan
        data[p+"_xline"] = de*math.cos(angle)-dn*math.sin(angle) if angle is not None else np.nan
        data[p+"_z"] = rz.where(active) if subject=="First Break" and reference!="Preplot" else z.where(active)
    if subject=="First Break" and reference!="Preplot" and mode=="xyz":
        # FB depth is one independent series. Reference INS and USBL depths are the
        # third-panel values of the two horizontal-offset series.
        prefixes.append("fb")
        for k in ("dx","dy","radial","inline","xline","ref_e","ref_n","ref_z"):
            data["fb_"+k] = np.nan
        data["fb_e"],data["fb_n"],data["fb_actual_z"],data["fb_z"] = (v.where(active) for v in (fb_e,fb_n,fb_z,fb_z))
    if mode=="xyz":
        note.append("Water Depth shows stored signed Z; no tide, sign or datum conversion is applied.")
        if reference=="Preplot":
            zz = pd.concat([data[p+"_z"] for p in prefixes]).dropna()
            pp = data.pre_z.dropna()
            if len(zz) and len(pp) and np.sign(zz.median())!=np.sign(pp.median()):
                data["pre_z"] = np.nan
                for p in prefixes: data[p+"_ref_z"] = np.nan
                note.append("Planned Z hidden: signs differ. Verify vertical datum and depth convention.")
        elif subject=="First Break":
            note.append("Horizontal offsets are FB minus the indicated solution; the third panel shows FB and reference water depths independently.")
    return data.sort_values("station",kind="stable").reset_index(drop=True), prefixes, heading, heading_source, note


def build_comparison(df, line, key, db_path=None, line_bearing=None, color_scheme="light"):
    from bokeh.layouts import column, gridplot
    from bokeh.models import (ColumnDataSource, CustomJS, Div, HoverTool, Legend, LegendItem,
                              NumeralTickFormatter, Range1d, Span)
    from bokeh.plotting import figure
    subject,reference,mode = COMPARISONS[key]
    d,prefixes,heading,heading_source,notes = prepare_comparison(df,line,key,db_path,line_bearing)
    dark = str(color_scheme).lower()=="dark"
    bg,fg,grid,border = ("#202937","#e3e9f2","#394658","#465467") if dark else (
        "#ffffff","#25354b","#e3e8ef","#c4cfdb")
    colors = (["#60a5fa","#ffad5a","#42d6a4","#e68bea","#f5d76a","#77d5e8","#ff8395","#c8a3fa"] if dark else
              ["#2166bb","#d46a13","#118266","#a33ca2","#9b7600","#087f9b","#c53c58","#6e48b5"])
    markers = ["circle","triangle","diamond","square","inverted_triangle","hex","cross","star"]
    metric_names = (("dx","ΔX · Easting offset","ΔE (m)"),("dy","ΔY · Northing offset","ΔN (m)"),
                    ("z","Water Depth","Water Depth (m)")) if mode=="xyz" else (
                    ("inline","In-line offset","In-line (m)"),("xline","Cross-line offset","Cross-line (m)"),
                    ("radial","Radial offset","Radial (m)")) if mode=="offsets" else (
                    ("dx","ΔX · Easting offset","ΔE (m)"),("dy","ΔY · Northing offset","ΔN (m)"),
                    ("radial","Radial offset","Radial (m)"))
    pair_fb = subject=="First Break" and reference!="Preplot"
    labels = {"pri":"FB − INS / INS depth" if pair_fb and mode=="xyz" else ("FB − INS" if pair_fb else "INS"),
              "sec":"FB − USBL / USBL depth" if pair_fb and mode=="xyz" else ("FB − USBL" if pair_fb else "USBL"),
              "fb":"FB depth" if pair_fb else "First Break"}
    styles = {"pri":("solid",7,.92,1.0),"sec":("dashed",10,0.0,1.6),"fb":("dotdash",8,.9,1.3)}
    # Stable ROV colours across a line, including when one of the operations is missing.
    all_rovs = sorted(({v for c in ("ROV","ROV1") for v in _text(df,c) if v} | set(d.rov)) if df is not None else set(d.rov))
    indices = {r:i for i,r in enumerate(all_rovs)}
    repeated = d.station.duplicated(keep=False).to_numpy()
    numcols = [c for c in d if c.startswith(("pri_","sec_","fb_","pre_"))]
    groups = {}
    for rov in sorted(set(d.loc[d.active,"rov"])):
        mask = d.active & d.rov.eq(rov)
        present = [p for p in prefixes if d.loc[mask,[p+"_"+m for m,_,_ in metric_names]].notna().any().any()]
        if not present: continue
        values = {"station":d.station.to_numpy(),"rov":d.rov.tolist(),"node":d.node.tolist(),"timestamp":d.timestamp.tolist()}
        for c in numcols:
            values[c] = d[c].where(mask).to_numpy(dtype=float)
            values[c+"_line"] = np.where(repeated,np.nan,values[c])
        groups[rov] = ColumnDataSource(values),present
    links = {(r,p):[] for r,(_,ps) in groups.items() for p in ps}
    ref_renderers = []
    figures = []
    xr = Range1d(*_limits(d.station))
    refcolor = "#c4ccd7" if dark else "#526175"
    hasref = mode=="xyz" and reference=="Preplot" and d.pre_z.notna().any()
    def style(p):
        p.background_fill_color=p.border_fill_color=bg
        p.outline_line_color=border
        p.title.text_color=fg
        p.title.text_font_size="13px"
        p.axis.axis_label_text_color=fg
        p.axis.major_label_text_color=fg
        p.axis.axis_line_color=p.axis.major_tick_line_color=border
        p.axis.minor_tick_line_color=border
        p.grid.grid_line_color=grid
        p.grid.grid_line_alpha=.8
    for metric,title,label in metric_names:
        combined = np.concatenate([d[p+"_"+metric].to_numpy(dtype=float) for p in prefixes]+
                                  ([d.pre_z.to_numpy(dtype=float)] if metric=="z" and hasref else []))
        plot=figure(title=title,height=250,min_width=260,sizing_mode="stretch_width",
                    x_range=xr,y_range=Range1d(*_limits(combined,zero=metric!="z",radial=metric=="radial")),
                    tools="pan,wheel_zoom,box_zoom,reset,save",active_scroll="wheel_zoom",
                    x_axis_label="Station" if metric==metric_names[-1][0] else "",y_axis_label=label)
        style(plot)
        plot.xaxis.visible = metric==metric_names[-1][0]
        plot.xaxis.formatter=NumeralTickFormatter(format="0")
        plot.yaxis.formatter=NumeralTickFormatter(format="0,0.0")
        if metric in ("dx","dy","inline","xline"):
            plot.add_layout(Span(location=0,dimension="width",line_color=border,line_dash="dashed"))
        if metric=="z" and hasref:
            source=ColumnDataSource(dict(station=d.station.to_numpy(),z=d.pre_z.to_numpy(),
                                         z_line=np.where(repeated,np.nan,d.pre_z.to_numpy())))
            ref_renderers.append(plot.line("station","z_line",source=source,line_color=refcolor,line_dash="dotted",line_width=2))
            rs=plot.scatter("station","z",source=source,color=refcolor,size=4)
            ref_renderers.append(rs)
            plot.add_tools(HoverTool(renderers=[rs],tooltips=[("Station","@station{0}"),("Preplot Water Depth (m)","@z{0.00}")]))
        for prefix in prefixes:
            field=prefix+"_"+metric
            for rov,(src,present) in groups.items():
                if prefix not in present or not np.isfinite(src.data[field]).any(): continue
                i=indices[rov]
                color,marker=colors[i%len(colors)],markers[i%len(markers)]
                dash,size,fill,width=styles[prefix]
                ln=plot.line("station",field+"_line",source=src,color=color,line_dash=dash,line_width=1.5,alpha=.88)
                sc=plot.scatter("station",field,source=src,marker=marker,size=size,fill_color=color,
                                line_color=color,fill_alpha=fill,line_width=width)
                links[rov,prefix].extend([ln,sc])
                f=lambda k: "@"+prefix+"_"+k+"{0,0.00}"
                hints=[("ROV","@rov"),("Station","@station{0}"),("Node","@node"),("Time","@timestamp"),
                       ("Series",labels[prefix]),(label,f(metric)),
                       (subject+" E / N",f("e")+" / "+f("n")),(subject+" Water Depth",f("actual_z"))]
                if not (prefix=="fb" and pair_fb):
                    hints += [(reference+" E / N",f("ref_e")+" / "+f("ref_n")),
                              (reference+" Water Depth",f("ref_z")),("ΔE / ΔN (m)",f("dx")+" / "+f("dy")),
                              ("IL / XL (m)",f("inline")+" / "+f("xline")),("Radial (m)",f("radial"))]
                plot.add_tools(HoverTool(renderers=[sc],tooltips=hints))
        if not np.isfinite(combined).any(): plot.title.text += " · no valid data"
        figures.append([plot])
    legend_plot=figure(height=64,sizing_mode="stretch_width",toolbar_location=None,
                       tools="",x_range=(0,1),y_range=(0,1),min_border=0)
    style(legend_plot)
    legend_plot.axis.visible=False
    legend_plot.grid.visible=False
    legend_plot.outline_line_color=None
    items=[]
    for rov,(_,present) in groups.items():
        color,marker=colors[indices[rov]%len(colors)],markers[indices[rov]%len(markers)]
        for prefix in present:
            dash,size,fill,width=styles[prefix]
            if not links[rov,prefix]: continue
            master=legend_plot.scatter([],[],marker=marker,size=size+2,fill_color=color,line_color=color,
                                       fill_alpha=fill,line_width=width)
            master.js_on_change("visible",CustomJS(args={"series":links[rov,prefix]},
                                code="for (const r of series) r.visible = cb_obj.visible;"))
            items.append(LegendItem(label=rov+" · "+labels[prefix],renderers=[master]))
    if ref_renderers:
        master=legend_plot.line([],[],line_color=refcolor,line_dash="dotted",line_width=2)
        master.js_on_change("visible",CustomJS(args={"series":ref_renderers},
                            code="for (const r of series) r.visible = cb_obj.visible;"))
        items.append(LegendItem(label="Preplot Water Depth",renderers=[master]))
    if items:
        legend_plot.add_layout(Legend(items=items,location="center",orientation="horizontal",
            click_policy="hide",label_text_color=fg,background_fill_alpha=0,border_line_alpha=0,
            inactive_fill_alpha=.25,spacing=10))
    parts=[f"<b>Line {escape(str(line))} — {subject} vs {reference}</b>",
           f"Offsets = {subject} − {reference}. ROV = colour and shape; INS = filled / solid; USBL = open / dashed."]
    if mode=="offsets":
        parts.append(f"Heading: {heading:.2f}° clockwise from North ({heading_source}); positive IL along heading, positive XL to its right." if heading is not None else "Heading unavailable; signed IL/XL cannot be calculated.")
    if not groups: parts.append("No valid data for the selected comparison.")
    parts += notes
    info=Div(text="<br>".join(p if i==0 else escape(p) for i,p in enumerate(parts)),sizing_mode="stretch_width",
             styles={"color":fg,"font-size":"13px","line-height":"1.45"})
    plots=gridplot(figures,merge_tools=True,toolbar_location="above",sizing_mode="stretch_width")
    return column(info,legend_plot,plots,sizing_mode="stretch_width")


def build_grouped_plot(g, ldb, df, line, key, db_path, line_bearing, color_scheme):
    """Called exclusively for selected leaf. Legacy map/timing/depth functions retained."""
    # SWL DEPLOYMENT BULLSEYE V1
    if key == "deplbullseye":
        from .line_qc_bullseye import build_deployment_bullseye
        return build_deployment_bullseye(g,df,line,color_scheme)
    # SWL RECOVERY BULLSEYE V1
    if key == "recbullseye":
        from .line_qc_bullseye import build_recovery_bullseye
        return build_recovery_bullseye(g,df,line,color_scheme)
    # SWL FIRST BREAK BULLSEYES V1
    if key == "fbbullseye":
        from .line_qc_fb_bullseye import build_fb_bullseyes
        return build_fb_bullseyes(df,line,db_path,color_scheme)
    if key in COMPARISONS:
        return build_comparison(df,line,key,db_path,line_bearing,color_scheme)
    # SWL LINE MAP FAST V1
    if key in {"map","map_full"}:
        from .line_map_fast import load_line_track
        from bokeh.layouts import column
        from bokeh.models import Div
        cfg=ldb.get_bbox_config_for_line(df) if len(df) else None
        bbox=None
        warning=""
        if cfg:
            try:
                bbox=load_line_track(db_path,df,cfg["config_id"],None if key=="map_full" else 12000)
            except (sqlite3.Error, pd.errors.DatabaseError, OSError, ValueError) as error:
                warning="Black Box track unavailable: "+str(error)
        layout=g.plot_line_map(df=df,bbdata=bbox,cfg_row=cfg,line=line)
        if warning:
            return column(Div(text="<b>"+escape(warning)+"</b>",sizing_mode="stretch_width"),layout,sizing_mode="stretch_both")
        return layout
    deploy=key in {"water","deptiming"}
    operation="Deployment" if deploy else "Recovery"
    suffix,rov,time,active=_op(df,operation)
    sub=df.loc[active].copy()
    if key in {"deptiming","rectiming"}:
        return g.graph_recover_time(df=sub,line=line,is_deploy=deploy,is_show=False,json_return=False)
    if key in {"water","recwater"}:
        for c in ("PrimaryElevation"+suffix,"SecondaryElevation"+suffix):
            sub[c]=_z(sub,c)
        return g.bokeh_two_series_vs_station_with_diff_bar(
            df=sub,title=f"Line {line} — {operation} Water Depth",x_col="Station",
            series1_col="PrimaryElevation"+suffix,series2_col="SecondaryElevation"+suffix,
            series1_label="INS depth",series2_label="USBL depth",rov_col="ROV"+suffix,
            line_col="Line",point_col="Station",ts_col="TimeStamp"+suffix,
            y_label="Water Depth (m)",diff_y_label="INS − USBL (m)",
            diff_mode="series1_minus_series2",x_tick_step=2,json_return=False,is_show=False)
    raise ValueError("Unknown grouped Line QC plot")
