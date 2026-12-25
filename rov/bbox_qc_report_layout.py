"""Black Box QC V2: branded EOL-style report and shared QC graphics."""
from __future__ import annotations
from collections import OrderedDict
from datetime import datetime, timezone
from html import escape
from io import BytesIO
from pathlib import Path
from threading import RLock
import base64
import json
import numpy as np
from .bbox_qc_report import (fmt, stamp, notes, file_rows, overlaps, html_table,
    FILE_HEADER, STAT_HEADER, FILTER_HEADER, PAIR_HEADER, COLORS, ReportError)

NAVY="#002060"; BLUE="#2474AD"; PALE="#EAF0F7"
PDF_LOCK=RLock()

def project_metadata(conn,db,project,prepared_by):
    def rows(table):
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type IN ('table','view') AND lower(name)=lower(?)",(table,)).fetchone():return []
        return [{str(k).lower():v for k,v in dict(row).items()} for row in conn.execute(f'SELECT * FROM "{table}"')]
    main=rows("project_main")
    data=next((r for r in main if r.get("id")==1),main[0] if main else {})
    fleet=rows("project_fleet"); legacy=rows("project_vessels")
    def vessel(row):
        return str(row.get("vessel_name") or row.get("name") or "").strip()
    def purpose(row):
        return str(next((row[k] for k in ("purpose","vessel_purpose","vessel_type","role","description") if row.get(k)),"")).strip()
    old={vessel(r).casefold():purpose(r) for r in legacy if vessel(r)}
    vmap={}
    for r in (fleet if any(vessel(r) for r in fleet) else legacy):
        name=vessel(r)
        if name:
            roles=vmap.setdefault(name,{})
            val=purpose(r) or old.get(name.casefold(),"")
            if val:roles[val.casefold()]=val
    data["vessels"]=[n+(" — "+", ".join(roles.values()) if roles else "") for n,roles in vmap.items()]
    data["project"]=data.get("name") or project
    data["prepared_by"]=prepared_by
    data["generated"]=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    logo=None
    for path in (Path(__file__).resolve().parents[1]/"logos"/"2024_TGS_logo_blue.png",
                 db.parent.parent/"logos"/"2024_TGS_logo_blue.png"):
        if path.is_file():logo=path;break
    if logo is None:
        try:
            from django.contrib.staticfiles import finders
            path=finders.find("baseproject/images/2024_TGS_logo_blue.png")
            if path:logo=Path(path)
        except Exception:pass
    data["logo"]=logo
    return data

def cover_rows(meta,groups):
    files=[f for g in groups for f in g.files]
    valid=[f for f in files if f["start"] is not None]
    time=f'{stamp(min(f["start"] for f in valid))}  –  {stamp(max(f["end"] for f in valid))}' if valid else "No valid timestamps"
    roster="; ".join(meta.get("vessels",[])) or "Not configured"
    selected="; ".join(dict.fromkeys(str(g.config.get("Vessel_name") or "Unknown vessel") for g in groups))
    rovs="; ".join(dict.fromkeys(str(g.config[k]) for g in groups for k in ("rov1_name","rov2_name") if g.config.get(k))) or "Not configured"
    return [("Project name",meta["project"]),("Location",meta.get("location")),("Area",meta.get("area")),
            ("Client",meta.get("client")),("Contractor",meta.get("contractor")),
            ("Client project ID",meta.get("project_client_id")),("Contractor project ID",meta.get("project_contractor_id")),
            ("Coordinate reference system (EPSG)",meta.get("epsg")),("Project vessels",roster),
            ("Selected vessels",selected),("ROVs in selected configurations",rovs),("Acquisition period (UTC)",time),
            ("Selected files",len(files)),("Logged records",sum(f["rows"] for f in files)),
            ("Prepared by",meta.get("prepared_by")),("Generated (UTC)",meta["generated"])]

def chapters(g,opts):
    """The same ordered chapter model serves both HTML and PDF."""
    result=[]
    def add(title,keys,pair=None):
        keys=[k for k in keys if k in g.panels]
        if keys or pair in g.pairs:result.append((title,keys,pair))
    add("File coverage & data integrity",["gap"])
    if "gnss" in opts["sections"]:
        add("GNSS quality vs timestamp",["gnss_NOS","gnss_DiffAge","gnss_FixQuality","gnss_HDOP","gnss_PDOP","gnss_VDOP"])
        add("GNSS coordinates & baseline comparison",["gnss_abs_Easting","gnss_abs_Northing","gnss_abs_elev","gnss_e","gnss_n","gnss_z","gnss_r"],"gnss")
    if "rov" in opts["sections"]:
        for i in (1,2):
            pre=f"ROV{i}_";name=g.config.get(f"rov{i}_name") or f"ROV{i}"
            add(f"{name} — INS / USBL coordinate comparison",[pre+k for k in ("de","dn","r","abs_Easting","abs_Northing")],pre+"pair")
    if "depth" in opts["sections"]:
        add("ROV water depth & depth sensor QC",[f"ROV{i}_{k}" for i in (1,2) for k in ("depth","dd","ins_usbl_depth")]+["crane_depth"])
    if "motion" in opts["sections"]:
        add("Vessel & ROV navigation vs timestamp",["sog","vessel_heading","drift","vessel_Easting","vessel_Northing","elevation","baro"]+
            [f"ROV{i}_{k}" for i in (1,2) for k in ("heading","drift","att")])
        add("MRU motion sensor comparison",["mru_"+k for k in ("HDG","PITCH","ROLL")]+["mru_d"+k for k in ("HDG","PITCH","ROLL")])
    return result

def time_bounds(g):
    fs=[f for f in g.files if f["start"] is not None]
    if not fs:return None
    lo=min(f["start"] for f in fs);hi=max(f["end"] for f in fs)
    return (lo-1000,hi+1000) if lo==hi else (lo,hi)

def grouped_traces(panel):
    for label in dict.fromkeys(tr.label for tr in panel.traces):
        tr=[r for r in panel.traces if r.label==label]
        yield label,np.concatenate([r.t for r in tr]),np.concatenate([r.y for r in tr]),np.concatenate([np.full(len(r.y),r.file_id,dtype=np.int64) for r in tr])

def bokeh_times(g,panels):
    from bokeh.models import Range1d, Span, ColumnDataSource, HoverTool, NumeralTickFormatter, CustomJS
    from bokeh.plotting import figure
    from bokeh.layouts import column
    bounds=time_bounds(g)
    if not bounds:return None
    xr=Range1d(*bounds,name=f"swl-time-{g.files[0]['ID']}")
    sync=CustomJS(code="if (window.swlSyncBBTime) window.swlSyncBBTime(cb_obj);")
    xr.js_on_change("start",sync);xr.js_on_change("end",sync)
    plots=[]
    for p in panels:
        if not p.traces:continue
        fig=figure(title=p.title,height=245,sizing_mode="stretch_width",x_axis_type="datetime",x_range=xr,
                   x_axis_label="UTC timestamp",y_axis_label=p.unit or "value",
                   tools="xpan,xwheel_zoom,xbox_zoom,reset,save",active_scroll="xwheel_zoom")
        for i,(label,xx,yy,fid) in enumerate(grouped_traces(p)):
            src=ColumnDataSource(dict(t=xx,y=yy,file=fid))
            glyph=fig.scatter("t","y",source=src,size=3,alpha=.7,color=COLORS[i%len(COLORS)],legend_label=label)
            fig.add_tools(HoverTool(renderers=[glyph],tooltips=[("UTC","@t{%F %T}"),("File ID","@file"),(label,"@y{0.000}")],formatters={"@t":"datetime"}))
        if p.reference is not None:fig.add_layout(Span(location=p.reference,dimension="width",line_color="#C33A38",line_dash="dashed"))
        if p.down:fig.y_range.flipped=True
        fig.yaxis.formatter=NumeralTickFormatter(format="0,0.[000]")
        style_bokeh(fig)
        plots.append(fig)
    return column(*plots,sizing_mode="stretch_width") if plots else None

def style_bokeh(fig):
    fig.title.text_color=NAVY
    fig.title.text_font_size="12px"
    fig.xgrid.grid_line_alpha=.28;fig.ygrid.grid_line_alpha=.28
    if fig.legend:
        fig.legend.click_policy="hide";fig.legend.label_text_font_size="10px"
        fig.legend.location="top_left";fig.legend.background_fill_alpha=.85

def pair_figures_bokeh(pair):
    from bokeh.plotting import figure
    from bokeh.models import ColumnDataSource, HoverTool, Span, NumeralTickFormatter
    from bokeh.layouts import gridplot
    fs=[f for f in pair.files if len(f.t)]
    if not fs:return None
    tools="pan,wheel_zoom,box_zoom,reset,save"
    track=figure(title="Coordinate overlay • measured positions",height=370,x_axis_label="Easting (m)",y_axis_label="Northing (m)",match_aspect=True,tools=tools)
    bull=figure(title="ΔE vs ΔN • 95% dispersion ellipse",height=370,x_axis_label="ΔE (m)",y_axis_label="ΔN (m)",match_aspect=True,tools=tools)
    hist=figure(title="Horizontal range distribution",height=280,x_axis_label="2D range (m)",y_axis_label="Samples per bin (%)",tools=tools)
    ecdf=figure(title="Cumulative horizontal range (ECDF)",height=280,x_axis_label="2D range (m)",y_axis_label="Cumulative samples (%)",tools=tools)
    for j,(name,attr) in enumerate(((pair.first_name,"first"),(pair.second_name,"second"))):
        xy=np.concatenate([getattr(f,attr) for f in fs]);t=np.concatenate([f.t for f in fs]);fid=np.concatenate([np.full(len(f.t),f.file_id,dtype=np.int64) for f in fs])
        src=ColumnDataSource(dict(e=xy[:,0],n=xy[:,1],t=t,file=fid))
        r=track.scatter("e","n",source=src,size=3,color=COLORS[j],alpha=.55,legend_label=name)
        track.add_tools(HoverTool(renderers=[r],tooltips=[("UTC","@t{%F %T}"),("File","@file"),("E","@e{0.000}"),("N","@n{0.000}")],formatters={"@t":"datetime"}))
    t=np.concatenate([f.t for f in fs]);de=np.concatenate([f.de for f in fs]);dn=np.concatenate([f.dn for f in fs]);ids=np.concatenate([np.full(len(f.t),f.file_id,dtype=np.int64) for f in fs])
    src=ColumnDataSource(dict(de=de,dn=dn,t=t,file=ids,rad=np.hypot(de,dn)))
    r=bull.scatter("de","dn",source=src,size=4,color=BLUE,alpha=.45,legend_label="Individual differences")
    bull.add_tools(HoverTool(renderers=[r],tooltips=[("UTC","@t{%F %T}"),("File","@file"),("ΔE","@de{0.000}"),("ΔN","@dn{0.000}"),("Range","@rad{0.000}")],formatters={"@t":"datetime"}))
    # Plot file-specific ellipses and distributions. For huge selections the
    # individual curves share a legend entry rather than overcrowding it.
    for i,f in enumerate(fs):
        color=COLORS[(i+1)%len(COLORS)];label=f"File {f.file_id}" if len(fs)<=8 else "Per-file curves"
        if len(f.ellipse):bull.line(f.ellipse[:,0],f.ellipse[:,1],line_color=color,line_width=2,legend_label=label)
        bull.scatter([f.mean[0]],[f.mean[1]],marker="cross",size=12,color=color,legend_label=label)
        edges,counts=f.hist
        hist.step(edges,np.r_[counts,counts[-1]],mode="after",color=color,line_width=2,legend_label=label)
        x,y=f.ecdf;ecdf.step(x,y,mode="after",color=color,line_width=2,legend_label=label)
    for dim in ("height","width"):bull.add_layout(Span(location=0,dimension=dim,line_color="#A0AAB8",line_dash="dotted"))
    if pair.reference is not None:
        a=np.linspace(0,2*np.pi,120);bull.line(pair.reference*np.cos(a),pair.reference*np.sin(a),color="#C33A38",line_dash="dashed",legend_label="Radial reference")
        for p in (hist,ecdf):p.add_layout(Span(location=pair.reference,dimension="height",line_color="#C33A38",line_dash="dashed"))
    for p in (track,bull,hist,ecdf):
        p.xaxis.formatter=NumeralTickFormatter(format="0,0.[000]");p.yaxis.formatter=NumeralTickFormatter(format="0,0.[000]");style_bokeh(p)
    return gridplot([[track,bull],[hist,ecdf]],sizing_mode="stretch_width",merge_tools=False)

CSS="""*{box-sizing:border-box}html{scroll-behavior:smooth}body{margin:0;background:#edf2f7;color:#24354b;font:14px/1.55 Arial,'Segoe UI',sans-serif}
.top{height:62px;background:#002060;color:white;position:sticky;top:0;display:flex;align-items:center;padding:0 24px;gap:16px;z-index:30;box-shadow:0 2px 7px #19294c25}.top strong{font-size:18px;letter-spacing:.02em}.top span{opacity:.85;font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.top .brand{margin-left:auto;background:white;padding:4px 10px;display:flex;border-radius:3px;flex-shrink:0}.top .brand img{height:36px;width:auto}.shell{display:grid;grid-template-columns:260px minmax(0,1fr);max-width:1920px;margin:auto}
nav{position:sticky;top:62px;height:calc(100vh - 62px);overflow:auto;background:white;border-right:1px solid #dbe3ec;padding:22px 18px}nav h2{font-size:12px;letter-spacing:.12em;text-transform:uppercase;color:#002060;margin:0 0 12px}nav a{display:block;padding:7px 8px;font-size:13px;color:#24354b;text-decoration:none;border-radius:4px}nav a:hover{background:#eaf0f7;color:#002060}nav .sub{font-size:12px;padding-left:16px;color:#51657d}nav .config{font-weight:bold;margin-top:12px}
main{padding:26px;max-width:1450px;min-width:0;width:100%;margin:auto}.cover,.chapter{background:white;border:1px solid #d5dfe9;border-radius:8px;margin-bottom:22px;padding:25px;box-shadow:0 2px 9px #1e355b0c;scroll-margin-top:78px}.cover{border-top:5px solid #002060;padding:32px}.covertop{display:flex;justify-content:space-between;align-items:center;border-bottom:2px solid #d9e5f4;padding-bottom:12px}.covertop img{display:none;max-width:120px;height:54px;object-fit:contain}.covertop b{font-size:12px;color:#002060;letter-spacing:.1em;text-transform:uppercase}.cover h1{font-size:32px;color:#002060;margin:25px 0 3px;line-height:1.25}.cover .project{font-size:19px;font-weight:bold;color:#34516e;margin:6px 0 22px}
.meta{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:0 24px;border-top:1px solid #dce4ed}.meta div{padding:9px 2px;border-bottom:1px solid #dce4ed;overflow-wrap:anywhere}.meta span{display:block;color:#63758c;font-size:11px;text-transform:uppercase}.metrics{display:grid;grid-template-columns:repeat(4,1fr);gap:9px;margin:18px 0}.metric{background:#f4f7fb;border:1px solid #dce5ef;border-radius:6px;padding:12px}.metric strong{display:block;font-size:23px;color:#002060}.metric span{font-size:12px;color:#5c7187}
.chapter h2{font-size:21px;margin:0 0 13px;color:#002060;border-bottom:1px solid #dae4ef;padding-bottom:11px}.chapter h3{font-size:15px;color:#174f8a;margin:18px 0 9px}.grouphead{margin:18px 0 9px;color:#002060;font-size:17px}.note{background:#f5f8fc;border-left:3px solid #88a7cc;padding:10px 13px;color:#50617a}.warn{color:#9b5216}.tablewrap{overflow:auto;max-height:400px;border:1px solid #e2e9f1;border-radius:5px}table{border-collapse:collapse;width:100%;font-size:12px}td,th{padding:8px 9px;text-align:left;border-bottom:1px solid #e1e8f0;white-space:nowrap}th{position:sticky;top:0;background:#e5edf6;color:#002060}tr:nth-child(even){background:#f8fafc}details{margin:12px 0}summary{cursor:pointer;color:#002060;font-weight:bold;padding:10px 0}.chart-box{margin:12px 0;border:1px solid #e3eaf1;border-radius:7px;padding:8px;min-height:110px}.chart-status{color:#7a8da3;font-size:13px;padding:18px}.chart-box button{font:inherit;background:#002060;color:white;border:0;padding:7px 12px;border-radius:4px;cursor:pointer}.footer{font-size:12px;color:#60758b;text-align:center;padding-bottom:15px}
@media(max-width:900px){.shell{display:block}nav{position:static;height:auto;padding:12px}.top span{display:none}main{padding:10px}.cover,.chapter{padding:16px}.meta{grid-template-columns:1fr}.metrics{grid-template-columns:repeat(2,1fr)}}@media print{.covertop img{display:block}nav,.top{display:none}.shell{display:block}main{padding:0}.chapter,.cover{box-shadow:none}.cover{break-after:page}.tablewrap{max-height:none;overflow:visible}}"""

def render_html(meta,groups,opts):
    from bokeh.resources import INLINE
    from bokeh.embed import json_item
    logo=""
    if meta.get("logo"):
        logo='<img alt="TGS" src="data:image/png;base64,'+base64.b64encode(meta["logo"].read_bytes()).decode()+'">'
    rows=cover_rows(meta,groups);files=[f for g in groups for f in g.files]
    metrics=[("Selected files",len(files)),("Logged records",sum(f["rows"] for f in files)),("Valid timestamps",sum(f["valid"] for f in files)),("Time gaps > reference",sum(f["gaps"] for f in files))]
    cards='<div class="metrics">'+''.join(f'<div class="metric"><strong>{fmt(v)}</strong><span>{escape(k)}</span></div>' for k,v in metrics)+'</div>'
    cover='<section class="cover" id="cover"><div class="covertop"><b>SeisWebLog · Navigation quality control</b>'+logo+'</div><h1>BLACK BOX QC REPORT</h1><div class="project">'+escape(str(meta["project"]))+'</div>'+cards+'<div class="meta">'+''.join(f'<div><span>{escape(k)}</span>{escape(fmt(v if v not in ("",None) else "Not available"))}</div>' for k,v in rows)+'</div></section>'
    nav=['<a href="#cover">Front page</a>','<a href="#method">QC method</a>']
    parts=[cover,'<section class="chapter" id="method"><h2>QC method & scope</h2><ul>'+''.join('<li>'+escape(x)+'</li>' for x in notes(opts))+'<li>Time plots share one UTC zoom range across each equipment configuration. Pair plots show true paired samples and per-file 95% normal-distribution dispersion ellipses (not confidence intervals of the mean). GNSS antenna separation may be expected.</li></ul></section>']
    ident=0
    def model_block(model,height):
        nonlocal ident
        if model is None:return '<div class="note">No valid samples for this plot.</div>'
        ident+=1;name=f"plot-{ident}"
        data=json.dumps(json_item(model,name),ensure_ascii=True).replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
        return f'<div class="chart-box" data-model="{name}" style="min-height:{height}px"><div class="chart-status">Chart loading near viewport… <button type="button" class="chart-load">Load now</button></div><div id="{name}"></div></div><script type="application/json" id="json-{name}">{data}</script>'
    for gi,g in enumerate(groups):
        nav.append(f'<a class="config" href="#g{gi}-0">{escape(g.name)}</a>')
        for ci,(title,keys,pairkey) in enumerate(chapters(g,opts)):
            anchor=f"g{gi}-{ci}";nav.append(f'<a class="sub" href="#{anchor}">{escape(title)}</a>')
            parts.append(f'<section class="chapter" id="{anchor}"><div class="grouphead">{escape(g.name)}</div><h2>{escape(title)}</h2>')
            if ci==0:
                parts += [html_table(FILE_HEADER,file_rows(g))]+[f'<p class="warn">{escape(w)}</p>' for w in overlaps(g,opts["gap"])]
                if g.filters:parts+=['<h3>ROV positioning filter audit</h3>',html_table(FILTER_HEADER,g.filters)]
            pp=[g.panels[k] for k in keys if g.panels[k].traces]
            if pp:
                # Small groups, automatically loaded as they come into view;
                # each group shares one time range. Avoid huge Bokeh documents.
                for pos in range(0,len(pp),4):
                    block=pp[pos:pos+4];parts.append(model_block(bokeh_times(g,block),len(block)*245+22))
            else:parts.append('<p class="note">No valid logged time-series samples for this chapter.</p>')
            if pairkey in g.pairs:
                pair=g.pairs[pairkey]
                parts.extend(['<h3>Paired coordinate QC</h3>',html_table(PAIR_HEADER,[f.row for f in pair.files]),
                              '<p class="note">2D RMS and P95 are computed from all valid paired samples. The ellipse describes positional dispersion. Where shown, the red reference is the chosen radial limit, not a PASS/FAIL certification. Histogram and ECDF are separate by file.</p>',
                              model_block(pair_figures_bokeh(pair),680)])
            parts.append('<details><summary>Full-resolution statistics by file</summary>')
            for k in keys:
                p=g.panels[k];parts.extend([f'<h3>{escape(p.title)} ({escape(p.unit or "unitless")})</h3>',html_table(STAT_HEADER,p.stats)])
            parts.append('</details></section>')
    js="""<script>
const pending=new WeakSet();
const timeGroups=new Map();
window.swlSyncBBTime=function(range){
 const group=timeGroups.get(range.name); if(!group||group.busy)return;
 group.value={start:range.start,end:range.end};group.busy=true;
 try{for(const other of group.ranges) if(other!==range)other.setv(group.value);}
 finally{group.busy=false;}
};
function registerTimeRanges(){
 for(const doc of Bokeh.documents){
  for(const model of doc._all_models.values()){
   if(!model.name||!model.name.startsWith('swl-time-'))continue;
   let group=timeGroups.get(model.name);
   if(!group){group={ranges:new Set(),value:{start:model.start,end:model.end},busy:false};timeGroups.set(model.name,group);}
   if(!group.ranges.has(model)){group.busy=true;try{group.ranges.add(model);model.setv(group.value);}finally{group.busy=false;}}
  }
 }
}
async function loadChart(box){
 if(pending.has(box)||box.dataset.ready)return;
 pending.add(box);const state=box.querySelector('.chart-status');state.firstChild.textContent='Rendering chart… ';
 try { await Bokeh.embed.embed_item(JSON.parse(document.getElementById('json-'+box.dataset.model).textContent));registerTimeRanges();box.dataset.ready='1';state.remove();box.style.minHeight='0';}
 catch(e){console.error(e);state.firstChild.textContent='Chart could not load. ';pending.delete(box);}
}
const observer=new IntersectionObserver(entries=>{ for(const e of entries) if(e.isIntersecting){observer.unobserve(e.target);loadChart(e.target);}}, {rootMargin:'350px'});
document.querySelectorAll('.chart-box').forEach(box=>{observer.observe(box);box.querySelector('button').addEventListener('click',()=>loadChart(box));});
</script>"""
    return ('<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Black Box QC Report</title><style>'+CSS+'</style>'+INLINE.render()+'</head><body><header class="top"><strong>BLACK BOX QC REPORT</strong><span>'+escape(str(meta["project"]))+'</span><div class="brand">'+logo+'</div></header><div class="shell"><nav><h2>Contents</h2>'+''.join(nav)+'</nav><main>'+''.join(parts)+'<div class="footer">SeisWebLog · Black Box QC Report · Interactive offline Bokeh graphics</div></main></div>'+js+'</body></html>').encode()

def pdf_time_image(g,panels):
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.dates import AutoDateLocator, ConciseDateFormatter, date2num
    fig=Figure(figsize=(10.8,6.15),dpi=125,facecolor="white");FigureCanvasAgg(fig)
    axes=fig.subplots(len(panels),1,squeeze=False,sharex=True).ravel()
    bounds=time_bounds(g)
    lim=date2num(np.array(bounds).astype("datetime64[ms]"))
    for ax,p in zip(axes,panels):
        for i,(label,t,y,fid) in enumerate(grouped_traces(p)):
            ax.plot(t.astype("datetime64[ms]"),y,marker=".",linestyle="none",markersize=2,alpha=.68,color=COLORS[i%len(COLORS)],label=label)
        if p.reference is not None:ax.axhline(p.reference,ls="--",lw=1,color="#C33A38")
        if p.down:ax.invert_yaxis()
        ax.set_title(p.title,loc="left",color=NAVY,weight="bold",fontsize=11)
        ax.set_ylabel(p.unit or "value",fontsize=9);ax.tick_params(labelsize=8);ax.grid(alpha=.22)
        ax.set_xlim(lim);ax.ticklabel_format(axis="y",style="plain",useOffset=False)
        values=np.concatenate([r.y for r in p.traces]);ymin,ymax=float(values.min()),float(values.max())
        if ymax-ymin<1e-7:
            pad=max(.01,abs(ymin)*1e-5);ax.set_ylim((ymax+pad,ymin-pad) if p.down else (ymin-pad,ymax+pad))
        if len(list(dict.fromkeys(r.label for r in p.traces)))>1:ax.legend(fontsize=7,loc="best",ncol=3)
    loc=AutoDateLocator(tz=timezone.utc,minticks=3,maxticks=8)
    axes[-1].xaxis.set_major_locator(loc);axes[-1].xaxis.set_major_formatter(ConciseDateFormatter(loc,tz=timezone.utc))
    axes[-1].set_xlabel("UTC timestamp",fontsize=9)
    fig.tight_layout(pad=1.3);out=BytesIO();fig.savefig(out,format="png",dpi=135);out.seek(0);fig.clear();return out

def pdf_pair_image(pair):
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    fs=[f for f in pair.files if len(f.t)]
    if not fs:return None
    fig=Figure(figsize=(10.8,6.15),dpi=135,facecolor="white");FigureCanvasAgg(fig)
    a,b,c,d=fig.subplots(2,2).ravel()
    for j,(label,attr) in enumerate(((pair.first_name,"first"),(pair.second_name,"second"))):
        xy=np.concatenate([getattr(f,attr) for f in fs])
        a.scatter(xy[:,0],xy[:,1],s=4,alpha=.5,c=COLORS[j],edgecolors="none",label=label)
    a.legend(fontsize=8)
    de=np.concatenate([f.de for f in fs]);dn=np.concatenate([f.dn for f in fs])
    b.scatter(de,dn,s=5,alpha=.38,c=BLUE,edgecolors="none",label="Sample differences")
    for i,f in enumerate(fs):
        color=COLORS[(i+1)%len(COLORS)];label=f"File {f.file_id}" if len(fs)<=8 else None
        if len(f.ellipse):b.plot(f.ellipse[:,0],f.ellipse[:,1],c=color,lw=1.4,label=label)
        b.scatter(*f.mean,marker="+",s=40,c=color)
        edge,count=f.hist;c.stairs(count,edge,color=color,linewidth=1.5,label=label)
        x,y=f.ecdf;d.step(x,y,where="post",color=color,lw=1.5,label=label)
    if pair.reference is not None:
        ang=np.linspace(0,2*np.pi,120);b.plot(pair.reference*np.cos(ang),pair.reference*np.sin(ang),ls="--",c="#C33A38",lw=.9,label="Radial reference")
        for ax in (c,d):ax.axvline(pair.reference,c="#C33A38",ls="--",lw=.9)
    b.axvline(0,c="#a0aab8",ls=":",lw=.8);b.axhline(0,c="#a0aab8",ls=":",lw=.8)
    for ax,title,xl,yl in [(a,"INS / USBL coordinate overlay" if pair.first_name=="USBL" else "GNSS coordinate overlay","Easting (m)","Northing (m)"),
        (b,"ΔE vs ΔN • 95% dispersion ellipse","ΔE (m)","ΔN (m)"),(c,"Horizontal range histogram","Range (m)","Samples/bin (%)"),(d,"Empirical cumulative distribution","Range (m)","Cumulative samples (%)")]:
        ax.set_title(title,loc="left",fontsize=10,color=NAVY,fontweight="bold");ax.set_xlabel(xl,fontsize=8);ax.set_ylabel(yl,fontsize=8);ax.grid(alpha=.2);ax.tick_params(labelsize=8);ax.ticklabel_format(style="plain",useOffset=False)
        if ax in (a,b):ax.set_aspect("equal",adjustable="datalim")
        if ax!=a and len(fs)<=8:ax.legend(fontsize=7,loc="best")
    d.set_ylim(0,102);fig.tight_layout(pad=1.4)
    out=BytesIO();fig.savefig(out,format="png",dpi=135);out.seek(0);fig.clear();return out

def render_pdf(meta,groups,opts):
    with PDF_LOCK:return _pdf(meta,groups,opts)

def _pdf(meta,groups,opts):
    try:
        from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, LongTable, Table, TableStyle, Image, PageBreak
        from reportlab.lib.pagesizes import A4,landscape
        from reportlab.lib.styles import ParagraphStyle
        from reportlab.lib import colors
        from reportlab.pdfbase import pdfmetrics
        from reportlab.pdfbase.ttfonts import TTFont
        from reportlab.lib.utils import ImageReader
    except ImportError as exc:raise ReportError("Install ReportLab with python -m pip install reportlab for PDF output.") from exc
    from matplotlib import get_data_path
    fonts=Path(get_data_path())/"fonts"/"ttf"
    for name,fn in (("SWLQC","DejaVuSans.ttf"),("SWLQC-Bold","DejaVuSans-Bold.ttf")):
        if name not in pdfmetrics.getRegisteredFontNames():pdfmetrics.registerFont(TTFont(name,str(fonts/fn)))
    size=landscape(A4);out=BytesIO()
    doc=SimpleDocTemplate(out,pagesize=size,leftMargin=27,rightMargin=27,topMargin=64,bottomMargin=31,title="Black Box QC Report",author=meta.get("prepared_by") or "SeisWebLog")
    w=doc.width-12
    navy=colors.HexColor(NAVY);pale=colors.HexColor(PALE)
    styles={
        "cover":ParagraphStyle("CoverV2",fontName="SWLQC-Bold",fontSize=27,leading=32,textColor=navy,spaceAfter=6),
        "project":ParagraphStyle("ProjectV2",fontName="SWLQC-Bold",fontSize=14,leading=18,textColor=colors.HexColor("#425D7A"),spaceAfter=13),
        "heading":ParagraphStyle("HeadingV2",fontName="SWLQC-Bold",fontSize=14,leading=17,textColor=navy,spaceAfter=5,keepWithNext=True),
        "sub":ParagraphStyle("SubV2",fontName="SWLQC-Bold",fontSize=10,leading=13,textColor=navy,spaceAfter=5,keepWithNext=True),
        "text":ParagraphStyle("TextV2",fontName="SWLQC",fontSize=8.5,leading=12,textColor=colors.HexColor("#324860"),spaceAfter=5),
        "cell":ParagraphStyle("CellV2",fontName="SWLQC",fontSize=7.3,leading=9.2,wordWrap="CJK"),
        "head":ParagraphStyle("HeadV2",fontName="SWLQC-Bold",fontSize=7.3,leading=9.2,textColor=colors.white,wordWrap="CJK"),
        "meta":ParagraphStyle("MetaV2",fontName="SWLQC",fontSize=9,leading=12,wordWrap="CJK"),
        "metalabel":ParagraphStyle("MetaLabelV2",fontName="SWLQC-Bold",fontSize=8.5,leading=12,textColor=navy,wordWrap="CJK"),
    }
    def p(s,style="text"):return Paragraph(escape(str(s)),styles[style])
    def sizes(weights):return [w*k/sum(weights) for k in weights]
    def table(headers,rows,weights):
        data=[[p(x,"head") for x in headers]]+[[p(fmt(x),"cell") for x in row] for row in rows]
        tbl=LongTable(data,colWidths=sizes(weights),repeatRows=1,hAlign="LEFT")
        tbl.setStyle(TableStyle([("BACKGROUND",(0,0),(-1,0),navy),("ROWBACKGROUNDS",(0,1),(-1,-1),[colors.white,pale]),
            ("VALIGN",(0,0),(-1,-1),"TOP"),("LINEBELOW",(0,0),(-1,-1),.25,colors.HexColor("#D6E0EB")),
            ("LEFTPADDING",(0,0),(-1,-1),4),("RIGHTPADDING",(0,0),(-1,-1),4),("TOPPADDING",(0,0),(-1,-1),4),("BOTTOMPADDING",(0,0),(-1,-1),4)]))
        return tbl
    files=[f for g in groups for f in g.files]
    story=[Spacer(1,14),p("BLACK BOX QC REPORT","cover"),p(meta["project"],"project")]
    # Cover pairs: long acquisition period and roster get their own full-width label/value.
    rows=cover_rows(meta,groups)
    meta_table=[]
    for i in range(0,8,2):
        a,b=rows[i:i+2];meta_table.append([p(a[0],"metalabel"),p(fmt(a[1] or "Not available"),"meta"),p(b[0],"metalabel"),p(fmt(b[1] if b[1] not in ("",None) else "Not available"),"meta")])
    spans=[]
    for key,value in rows[8:12]:
        spans.append(len(meta_table));meta_table.append([p(key,"metalabel"),p(fmt(value or "Not available"),"meta"),"",""])
    for i in range(12,len(rows),2):
        a,b=rows[i:i+2];meta_table.append([p(a[0],"metalabel"),p(fmt(a[1] if a[1] not in ("",None) else "Not available"),"meta"),p(b[0],"metalabel"),p(fmt(b[1] if b[1] not in ("",None) else "Not available"),"meta")])
    t=Table(meta_table,colWidths=sizes([1.1,2.3,1.15,2.1]),hAlign="LEFT")
    ts=[("ROWBACKGROUNDS",(0,0),(-1,-1),[pale,colors.white]),("VALIGN",(0,0),(-1,-1),"TOP"),
        ("LINEBELOW",(0,0),(-1,-1),.35,colors.HexColor("#D6E0EB")),("TOPPADDING",(0,0),(-1,-1),7),("BOTTOMPADDING",(0,0),(-1,-1),7)]
    ts += [("SPAN",(1,j),(3,j)) for j in spans];t.setStyle(TableStyle(ts));story.extend([t,Spacer(1,14),p("SeisWebLog • Navigation Quality Control & Reporting System")])
    story.extend([PageBreak(),p("REPORT CONTENTS","heading"),p("QC method & scope","sub")])
    for g in groups:
        story.append(p(g.name,"sub"))
        for title,_,_ in chapters(g,opts):story.append(p("• "+title))
    story.extend([Spacer(1,10),p("QC method & scope","heading"),*[p(s) for s in notes(opts)],p("95% ellipses represent normal-distribution positional dispersion (not confidence intervals of the mean). Histogram and ECDF are computed from full per-file paired samples. GNSS baseline may include antenna separation.")])
    for g in groups:
        for ci,(title,keys,pairkey) in enumerate(chapters(g,opts)):
            story.extend([PageBreak(),p(title,"heading"),p(g.name,"text")])
            if ci==0:
                story += [p("File coverage","sub"),table(FILE_HEADER,file_rows(g),[.48,2.5,1.5,1.5,.7,.7,.7,.7,.75,.7])]
                for warn in overlaps(g,opts["gap"]):story.append(p(warn))
                if g.filters:story.extend([Spacer(1,7),p("ROV positioning filter audit","sub"),table(FILTER_HEADER,g.filters,[.6,2,.9,1,1,1,1,1])])
            panels=[g.panels[k] for k in keys if g.panels[k].traces]
            # First page of navigation chapters is graphics-first. Coverage
            # starts with the file list; its chart gets a separate page.
            for i in range(0,len(panels),3):
                if ci==0 or i:story.extend([PageBreak(),p(title+" — time plots","heading"),p(g.name)])
                img=pdf_time_image(g,panels[i:i+3]);story.append(Image(img,width=w,height=w*6.15/10.8))
            if not panels:story.append(p("No valid logged time-series samples for this chapter."))
            if pairkey in g.pairs:
                pair=g.pairs[pairkey];img=pdf_pair_image(pair)
                if img:
                    story.extend([PageBreak(),p(title+" — position QC","heading"),p(g.name),Image(img,width=w,height=w*6.15/10.8)])
                story.extend([PageBreak(),p(title+" — paired statistics","heading"),p("All paired samples; 95% SMA and SMI are semi-axes of the dispersion ellipse. Reference exceedance is not a pass/fail."),
                              table(PAIR_HEADER,[f.row for f in pair.files],[.7,.7,.9,.9,.8,.8,.85,.9,.85,.9,.9,.75,.75])])
            # One compact long table per chapter instead of one table per chart.
            flat=[]
            for k in keys:
                panel=g.panels[k]
                flat.extend([[panel.title+" ("+(panel.unit or "unitless")+")",*row] for row in panel.stats])
            if flat:
                if panels and pairkey not in g.pairs:story.extend([PageBreak(),p(title+" — statistics","heading")])
                else:story.extend([Spacer(1,10),p("Full-resolution per-file statistics","sub")])
                story.append(table(["Metric",*STAT_HEADER],flat,[2.8,.55,1.45,.6,.75,.75,.75,.75,.75,.75,.75,.65,.65]))
    def banner(canvas,doc):
        canvas.saveState();canvas.setFillColor(navy);canvas.rect(0,size[1]-44,size[0],44,fill=1,stroke=0)
        canvas.setFillColor(colors.white);canvas.setFont("SWLQC-Bold",12);canvas.drawString(28,size[1]-27,"BLACK BOX QC REPORT")
        logo=meta.get("logo")
        if logo:
            ir=ImageReader(str(logo));iw,ih=ir.getSize();scale=min(82/iw,32/ih);rw,rh=iw*scale,ih*scale
            canvas.setFillColor(colors.white);canvas.roundRect(size[0]-116,size[1]-40,86,36,3,fill=1,stroke=0)
            canvas.drawImage(ir,size[0]-73-rw/2,size[1]-22-rh/2,width=rw,height=rh,mask="auto")
        canvas.setStrokeColor(colors.HexColor("#D5DFEB"));canvas.line(28,24,size[0]-28,24)
        canvas.setFont("SWLQC",8);canvas.setFillColor(colors.HexColor("#54697d"));canvas.drawString(28,12,"SeisWebLog | Black Box navigation QC");canvas.drawRightString(size[0]-28,12,f"Page {doc.page}")
        canvas.restoreState()
    doc.build(story,onFirstPage=banner,onLaterPages=banner)
    return out.getvalue()
