"""Selected-line First Break QC: three horizontal offset bullseyes, no histograms."""
from html import escape
import numpy as np
import pandas as pd
from .line_qc_grouped import _read_fb, _match_fb, _number, _text, _xy

PANELS=(
    ("Preplot", (("Preplot","fb","circle"),)),
    ("Deployment", (("INS","dep_ins","circle"),("USBL","dep_usbl","triangle"))),
    ("Recovery", (("INS","rec_ins","circle"),("USBL","rec_usbl","triangle"))),
)

def _present(s):
    return ~s.str.strip().str.casefold().isin(("", "nan", "none", "nat", "null", "0"))

def prepare_fb_bullseyes(df,line,db_path):
    """Query only the selected REC_DB line, reuse the existing station matching.
    Preserve FB vs Preplot even where a DSR match or recovery is unavailable.
    Returns one record per usable REC_DB row, with independent XY pair masks.
    """
    dsr=df.copy().reset_index(drop=True) if df is not None else pd.DataFrame()
    if "Line" in dsr:
        dsr=dsr.loc[_number(dsr,"Line").eq(int(line))].reset_index(drop=True)
    fb,message=_read_fb(db_path,line)
    fb=fb.loc[_number(fb,"Point").notna()].reset_index(drop=True)
    matches=_match_fb(fb,dsr)
    found=pd.Series([j is not None for j in matches],index=fb.index,dtype=bool)
    matched=dsr.reindex([j if j is not None else -1 for j in matches]).reset_index(drop=True)
    fe,fn=_xy(fb,"REC_X","REC_Y")
    pe,pn=_xy(fb,"RPRE_X","RPRE_Y")
    dpe,dpn=_xy(matched,"PreplotEasting","PreplotNorthing")
    # REC_DB planned pair takes priority; the DSR fallback must be unique.
    pe,pn=pe.where(pe.notna(),dpe.where(found)),pn.where(pn.notna(),dpn.where(found))
    dep_rov,rec_rov=_text(matched,"ROV"),_text(matched,"ROV1")
    dep_time,rec_time=_text(matched,"TimeStamp"),_text(matched,"TimeStamp1")
    dep_active=found & (_present(dep_rov)|_present(dep_time))
    rec_active=found & (_present(rec_rov)|_present(rec_time))
    base=pd.DataFrame(dict(station=_number(fb,"Point"),node=_text(fb,"NODE_ID"),
                           fb_e=fe,fb_n=fn))
    # Use exact DSR metadata if available; otherwise keep blank rather than
    # implying a specific ROV was used for an unmatched FB receiver.
    refs={"fb":(pe,pn,pd.Series(True,index=fb.index,dtype=bool),dep_rov,dep_time)}
    for label,suffix,rov,timestamp,active in (("dep","",dep_rov,dep_time,dep_active),
                                              ("rec","1",rec_rov,rec_time,rec_active)):
        for solution,kind in (("ins","Primary"),("usbl","Secondary")):
            e,n=_xy(matched,kind+"Easting"+suffix,kind+"Northing"+suffix)
            refs[label+"_"+solution]=(e,n,active,rov,timestamp)
    data={}
    for key,(re,rn,active,rov,timestamp) in refs.items():
        valid=active & fe.notna() & fn.notna() & re.notna() & rn.notna()
        de,dn=fe-re,fn-rn
        radial=np.hypot(de,dn)
        valid &= np.isfinite(de)&np.isfinite(dn)&np.isfinite(radial)
        sub=base.copy()
        sub["ref_e"],sub["ref_n"]=re,rn
        sub["rov"],sub["timestamp"]=rov.where(_present(rov),""),timestamp.where(_present(timestamp),"")
        sub["dx"],sub["dy"],sub["radial"]=de,dn,radial
        # Keep source record index for pair-wise max rings. Station alone
        # is not unique in projects with multiple receiver indices/tiers.
        data[key]=sub.loc[valid].copy()
    notes=[]
    if message: notes.append(message)
    if len(fb):
        notes.append(f"REC_DB: {len(fb)} receiver records; {int(found.sum())} uniquely matched to DSR.")
        if not found.all():
            notes.append(f"{int((~found).sum())} records have no unique DSR match and are excluded from Deployment/Recovery comparisons.")
        missing=int((fe.isna()|fn.isna()).sum())
        if missing: notes.append(f"{missing} records have invalid First Break coordinates.")
    return data,notes

def summarize(data):
    """Five independent reference series; use sample STD and empirical percentiles."""
    rows=[]
    for panel,series in PANELS:
        for label,key,_ in series:
            d=data[key]
            x=d.dx.to_numpy(dtype=float); y=d.dy.to_numpy(dtype=float); r=d.radial.to_numpy(dtype=float)
            n=len(r)
            vals=[n]+([float(x.mean()),float(x.std(ddof=1)) if n>1 else None,
                      float(y.mean()),float(y.std(ddof=1)) if n>1 else None,
                      float(r.mean()),float(np.sqrt(np.mean(r*r))),
                      float(np.percentile(r,50)),float(np.percentile(r,95)),float(r.max())]
                      if n else [None]*9)
            rows.append((panel,label,vals))
    return rows

def ring_values(data,series):
    """Match the Deployment/Recovery ring convention: larger valid offset per record."""
    rad=pd.concat([data[key].radial for _,key,_ in series],axis=1)
    mx=rad.max(axis=1).dropna().to_numpy(dtype=float)
    return [float(np.percentile(mx,50)),float(np.percentile(mx,95)),float(mx.max())] if len(mx) else []

def _stats_html(data,bg,fg,border,alternate):
    headers=("Comparison","Reference","N","Mean ΔE","SD ΔE","Mean ΔN","SD ΔN",
             "Mean radial","2D RMS","P50","P95","Max")
    head="".join(f'<th scope="col" style="padding:8px 9px;text-align:{"left" if i<2 else "right"};background:{alternate};border-bottom:1px solid {border}">{escape(h)}</th>' for i,h in enumerate(headers))
    body=[]
    for idx,(panel,label,vals) in enumerate(summarize(data)):
        content=[panel,label,str(vals[0])]+["—" if v is None else f"{v:.2f}" for v in vals[1:]]
        body.append(f'<tr style="background:{bg if idx%2==0 else alternate}">'+"".join(
            f'<td style="padding:8px 9px;text-align:{"left" if i<2 else "right"};border-bottom:1px solid {border}">{escape(v)}</td>'
            for i,v in enumerate(content))+"</tr>")
    return (f'<div style="color:{fg};font-size:13px"><h4 style="margin:10px 0 8px">Horizontal offset statistics (m)</h4>'
            f'<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;white-space:nowrap;font-variant-numeric:tabular-nums">'
            f'<thead><tr>{head}</tr></thead><tbody>{"".join(body)}</tbody></table></div>'
            '<p style="margin:8px 0 2px;font-size:12px">N = valid receiver records. SD = sample standard deviation. '
            '2D RMS = root mean square of radial offset; P50/P95 = empirical radial percentiles. '
            'Plot circles use the larger available radial offset per receiver record.</p></div>')

def build_fb_bullseyes(df,line,db_path,color_scheme="light"):
    from bokeh.layouts import column, row
    from bokeh.models import ColumnDataSource, Div, HoverTool, Legend, LegendItem, Range1d, Span, NumeralTickFormatter
    from bokeh.plotting import figure
    data,notes=prepare_fb_bullseyes(df,line,db_path)
    dark=str(color_scheme).lower()=="dark"
    bg,fg,grid,border,alternate=("#202937","#e3e9f2","#394658","#465467","#293547") if dark else (
        "#ffffff","#25354b","#e3e8ef","#c4cfdb","#f1f5f9")
    colors=("#60a5fa","#ffad5a","#42d6a4") if dark else ("#2166bb","#d46a13","#118266")
    rings=("#4ade80","#c8a3fa","#ff8395") if dark else ("#16804b","#805ad5","#c53030")
    maxrad=max((float(d.radial.max()) for d in data.values() if len(d)),default=0)
    limit=max(1.0,maxrad*1.18)
    plots=[]
    theta=np.linspace(0,2*np.pi,181)
    for panel,series in PANELS:
        # Fixed square plot frames guarantee equal Easting/Northing scale;
        # the same initial limits make all three comparisons directly comparable.
        p=figure(title=f"FB vs {panel}",frame_width=260,frame_height=260,
                 x_range=Range1d(-limit,limit),y_range=Range1d(-limit,limit),
                 sizing_mode="fixed",match_aspect=True,
                 tools="pan,wheel_zoom,box_zoom,reset,save",active_scroll="wheel_zoom",
                 x_axis_label="ΔE (m)",y_axis_label="ΔN (m)",
                 toolbar_location="above")
        p.background_fill_color=p.border_fill_color=bg
        p.outline_line_color=border
        p.title.text_color=fg
        p.title.text_font_size="13px"
        p.axis.axis_label_text_color=p.axis.major_label_text_color=fg
        p.axis.axis_line_color=p.axis.major_tick_line_color=border
        p.axis.minor_tick_line_color=border
        p.axis.formatter=NumeralTickFormatter(format="0,0.0")
        p.grid.grid_line_color=grid
        for dim in ("width","height"):
            p.add_layout(Span(location=0,dimension=dim,line_color=border,line_dash="dashed",line_width=1))
        items=[]
        for name,key,marker in series:
            d=data[key]
            if d.empty: continue
            source=ColumnDataSource({c:d[c].tolist() for c in d.columns})
            color=colors[2 if key=="fb" else 0 if key.endswith("_ins") else 1]
            glyph=p.scatter("dx","dy",source=source,marker=marker,size=7,color=color,alpha=.85)
            items.append(LegendItem(label=f"{name} · N={len(d)}",renderers=[glyph]))
            p.add_tools(HoverTool(renderers=[glyph],tooltips=[
                ("Comparison",f"FB − {panel} {name}" if panel!="Preplot" else "FB − Preplot"),
                ("Station","@station{0}"),("Node","@node"),("ROV","@rov"),("Time","@timestamp"),
                ("FB E / N","@fb_e{0,0.00} / @fb_n{0,0.00}"),
                ("Reference E / N","@ref_e{0,0.00} / @ref_n{0,0.00}"),
                ("ΔE / ΔN (m)","@dx{0.00} / @dy{0.00}"),("Radial (m)","@radial{0.00}")]))
        for name,r,color,dash in zip(("P50","P95","Max"),ring_values(data,series),rings,("dashed","dotted","solid")):
            glyph=p.line(r*np.cos(theta),r*np.sin(theta),line_color=color,line_dash=dash,line_width=2)
            items.append(LegendItem(label=f"{name} = {r:.2f} m",renderers=[glyph]))
        if items:
            p.add_layout(Legend(items=items,location="center_left",orientation="vertical",
                                click_policy="hide",background_fill_color=bg,border_line_alpha=0,
                                label_text_color=fg,label_text_font_size="11px",spacing=2,padding=4),"below")
        else:
            p.title.text += " · no valid pairs"
        plots.append(p)
    # The right panel is resizable. The row can scroll on narrow screens;
    # fixed square frames preserve a geometrically correct bullseye.
    intro=(f"<b>Line {escape(str(line))} — First Break horizontal QC</b><br>"
           "ΔE / ΔN = First Break − reference. All three plots use the same initial scale. "
           "Click legend items to show or hide series and circles.")
    if notes: intro+="<br>"+ "<br>".join(escape(n) for n in notes)
    info=Div(text=intro,sizing_mode="stretch_width",styles={"color":fg,"font-size":"13px","line-height":"1.5"})
    table=Div(text=_stats_html(data,bg,fg,border,alternate),sizing_mode="stretch_width")
    # Keep table outside the horizontally scrollable figure row.
    charts=row(*plots,sizing_mode="stretch_width",styles={"overflow-x":"auto"},spacing=8)
    return column(info,charts,table,sizing_mode="stretch_width")
