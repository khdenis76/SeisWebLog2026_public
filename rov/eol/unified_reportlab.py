"""Unified, standalone ReportLab EOL report with Node Position visual design.

Reuses legacy EOL data/BlackBox plotting and the existing Node Position
Matplotlib chart functions. No LaTeX or PDF subprocesses required.
"""
from pathlib import Path
import math
import re
import tempfile
from collections import OrderedDict
from xml.sax.saxutils import escape

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.patches import Circle, Ellipse
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4, LETTER, landscape
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase import pdfmetrics
from reportlab.platypus import (BaseDocTemplate, Frame, PageTemplate, NextPageTemplate,
    PageBreak, Paragraph, Spacer, Image, LongTable, TableStyle, Table, KeepTogether)
from reportlab.platypus.tableofcontents import TableOfContents

from . import reportlab_base_v1 as base

NAVY=colors.HexColor("#002060")
PALE=colors.HexColor("#EAF2F8")
GRAY=colors.HexColor("#52647A")
GREEN=colors.HexColor("#26784C")
RED=colors.HexColor("#A12732")
MARGIN=12*mm; TOP=28*mm; BOTTOM=8*mm
# Original 15 EOL titles retain their numbering. Optional Node Position pages
# are subordinate chapters, not a second report with its own cover.
SECTIONS=OrderedDict([
 ("line_summary",("1","Line Summary")),
 ("executive_summary",("1.1","Executive Summary")),
 ("qc_dashboard",("1.2","QC Dashboard")),
 ("project_map",("2","Project Map")),
 ("dsr_info_table",("3","DSR Information")),
 ("deployment_summary_statistic",("4","Deployment Summary Statistics")),
 ("deployment_primary_secondary",("5","Deployment Primary vs Secondary")),
 ("deployment_preplot",("6","Deployment vs Preplot")),
 ("deployment_single_node_map",("7","Deployment Single Node Maps")),
 ("deployment_water_depth",("8","Deployment Water Depth")),
 ("bbox_qc_gnss",("9","BlackBox GNSS QC")),
 ("bbox_qc_motion",("10","BlackBox Motion QC")),
 ("deployment_vs_bbox",("11","Deployment vs BlackBox")),
 ("source_summary",("12","Source Summary")),
 ("recovery_qc_package",("13","Recovery QC Package")),
 ("final_comparison",("14","Final Comparison")),
 ("position_table",("14.1","Node Position Comparison Table")),
 ("xy_preplot",("14.2","XY Offset Analysis - Preplot")),
 ("xy_cross",("14.3","XY Offset Analysis - Inter-coordinate")),
 ("station_offsets",("14.4","Station Offsets and Depth Profile")),
 ("il_xl_radial",("14.5","In-line, Cross-line and Radial Offsets")),
 ("recdb_cross",("14.6","First Break vs Deployment and Recovery")),
 ("cdf_boxplots",("14.7","CDF and Boxplots")),
 ("heatmaps",("14.8","Radial Heatmaps and Depth Profile")),
 ("directional",("14.9","Directional Analysis")),
 ("polar",("14.10","Polar Offsets and Statistics")),
 ("comments",("15","Comments")),
])
NEW_KEYS=set(SECTIONS)-set(base.TITLES)
PARENTS=base.PARENTS
SPEC=[
 ("dep_pp","Deployment vs Preplot","ROV"),("rcv_pp","Recovery vs Preplot","ROV1"),
 ("rec_pp","First Break vs Preplot","ROV"),("dep_rcv","Deployment vs Recovery","ROV1"),
 ("fb_dep","First Break vs Deployment","ROV"),("fb_rcv","First Break vs Recovery","ROV1"),
]
COLORS=["#276AA6","#E48A38","#348D62","#8C55AA","#B44A50","#608799"]

def clean_selection(values):
    if not isinstance(values,(list,tuple)): return []
    picked={x for x in values if isinstance(x,str)}
    for key,children in PARENTS.items():
        if key in picked and not picked.intersection(children): picked.update(children)
    return [k for k in SECTIONS if k in picked]

def parse_options(payload):
    """Validated new ReportLab-only settings, usable by Django and tests."""
    try:
        n=int(payload.get("table_rows_per_page",30))
        if not 10<=n<=40: raise ValueError
    except (TypeError,ValueError):
        raise ValueError("Table rows per page must be between 10 and 40.")
    vertical=str(payload.get("fb_vertical_mode") or "omit")
    if vertical not in ("omit","depth","elevation"): raise ValueError("Invalid first-break vertical convention.")
    raw=payload.get("radial_limit_override")
    limit=None
    if raw not in (None,""):
        try: limit=float(raw)
        except (ValueError,TypeError): raise ValueError("Enter a positive radial QC limit.")
        if not math.isfinite(limit) or not 0<limit<=100000: raise ValueError("Enter a positive radial QC limit.")
    layout=str(payload.get("report_layout") or "auto")
    if layout not in ("auto","landscape","portrait"): raise ValueError("Invalid page layout.")
    return dict(table_rows_per_page=n,fb_vertical_mode=vertical,radial_limit_override=limit,
                report_layout=layout)

def fmt(value,dec=2):
    if value is None or pd.isna(value): return "—"
    if isinstance(value,(float,np.floating)):
        return f"{value:.{dec}f}" if np.isfinite(value) else "—"
    return str(value)

def finite(s): return pd.to_numeric(s,errors="coerce").replace([np.inf,-np.inf],np.nan)
def stxt(v): return base.esc(v)

def position_frame(df, fb, vertical):
    # Reject ambiguous repeated station fixes/solutions rather than averaging
    # potentially different node instances. Keep original DSR table untouched.
    d=df.copy()
    d["Station"]=base.numeric(d,"Station")
    d=d.loc[d["Station"].notna() & ~d["Station"].duplicated(keep=False)].sort_values("Station").reset_index(drop=True)
    f=pd.DataFrame(index=d.index)
    for k in ("Line","Station","Node","ROV","ROV1"):
        f[k]=d[k] if k in d else None
    for prefix,x,y in (("pp","PreplotEasting","PreplotNorthing"),("dep","PrimaryEasting","PrimaryNorthing"),
                       ("rcv","PrimaryEasting1","PrimaryNorthing1")):
        f[prefix+"_x"],f[prefix+"_y"]=base.pair(d,x,y)
    f["dep_z"]=base.numeric(d,"PrimaryElevation").where(f.dep_x.notna())
    f["rcv_z"]=base.numeric(d,"PrimaryElevation1").where(f.rcv_x.notna())
    f["dep_z"]=f.dep_z.where(f.dep_z!=0); f["rcv_z"]=f.rcv_z.where(f.rcv_z!=0)
    for key in ("fb_x","fb_y","fb_z","fb_z_raw"):f[key]=np.nan
    if not fb.empty and "Point" in fb:
        good=fb.copy();good["Point"]=base.numeric(good,"Point")
        good=good.loc[good.Point.notna() & ~good.Point.duplicated(keep=False)].copy()
        good["REC_X"],good["REC_Y"]=base.pair(good,"REC_X","REC_Y")
        good["REC_Z"]=base.numeric(good,"REC_Z").where(good.REC_X.notna())
        good=good.set_index("Point")
        f["fb_x"]=f.Station.map(good.REC_X);f["fb_y"]=f.Station.map(good.REC_Y)
        f["fb_z_raw"]=f.Station.map(good.REC_Z)
        if vertical!="omit":
            expected=f.fb_z_raw.where(f.fb_z_raw>0 if vertical=="depth" else f.fb_z_raw<0)
            f["fb_z"]=-expected if vertical=="depth" else expected
    good=f.dropna(subset=["pp_x","pp_y"])
    ux=uy=np.nan
    if len(good)>1:
        dx=good.pp_x.iloc[-1]-good.pp_x.iloc[0];dy=good.pp_y.iloc[-1]-good.pp_y.iloc[0]
        length=np.hypot(dx,dy)
        if length>0:ux,uy=dx/length,dy/length
    for prefix,a,b in (("dep_pp","dep","pp"),("rcv_pp","rcv","pp"),("rec_pp","fb","pp"),
                       ("dep_rcv","dep","rcv"),("fb_dep","fb","dep"),("fb_rcv","fb","rcv"),
                       ("dep_rec","dep","fb")):
        x=f[a+"_x"]-f[b+"_x"];y=f[a+"_y"]-f[b+"_y"];r=np.hypot(x,y)
        f[prefix+"_dx"]=x;f[prefix+"_dy"]=y;f[prefix+"_dr"]=r
        f[prefix+"_il"]=x*ux+y*uy;f[prefix+"_xl"]=-x*uy+y*ux
        f[prefix+"_az"]=((np.degrees(np.arctan2(x,y))+360)%360).where(r>0)
    f["dep_il"]=f.dep_pp_il;f["dep_xl"]=f.dep_pp_xl
    return f

def radial_stats(f,limit):
    rows=[]
    for key,label,_ in SPEC:
        s=f[key+"_dr"].dropna()
        rows.append([label,len(s),fmt(s.mean()),fmt(s.quantile(.5)),fmt(s.quantile(.95)),fmt(s.max()),
                     int((s>limit).sum()) if limit and len(s) else "—"])
    return rows

def chart_save(fig,folder,name):
    p=folder/(name+".png");fig.savefig(p,dpi=170,facecolor="white");plt.close(fig);return str(p)

def dashboard(f, counts, limit, folder):
    fig,ax=plt.subplots(figsize=(15,7.6));ax.axis("off");ax.set(xlim=(0,1),ylim=(0,1))
    from matplotlib.patches import FancyBboxPatch
    for i,(name,value,sub) in enumerate(counts):
        x=.02+i*.245
        ax.add_patch(FancyBboxPatch((x,.70),.225,.25,boxstyle="round,pad=.009",fc="#f8fafc",ec="#d7e0ea"))
        ax.text(x+.112,.85,str(value),ha="center",size=25,weight="bold",color="#002060")
        ax.text(x+.112,.78,name,ha="center",size=11,weight="bold",color="#25384b")
        ax.text(x+.112,.735,sub,ha="center",size=9,color="#53657a")
    ax.text(.02,.63,"POSITIONING QC  |  Radial offsets (m)",weight="bold",size=14,color="#002060")
    cols=["Comparison","Valid N","Mean","P50","P95","Max","Above limit"]
    tbl=ax.table(cellText=radial_stats(f,limit),colLabels=cols,cellLoc="center",colLoc="center",
                 colWidths=[.31,.10,.11,.11,.11,.11,.15],bbox=[.02,.15,.96,.43])
    tbl.auto_set_font_size(False);tbl.set_fontsize(10)
    for (r,c),cell in tbl.get_celld().items():
        cell.set_edgecolor("#d7e0ea");cell.set_linewidth(.6)
        if not r:cell.set_facecolor("#EAF2F8");cell.set_text_props(weight="bold",color="#002060")
        elif r%2:cell.set_facecolor("#f8fafc")
        if r and c==6 and tbl[r,c].get_text().get_text().isdigit() and int(tbl[r,c].get_text().get_text())>0:
            cell.set_facecolor("#fce4d6")
    ax.text(.02,.075,(f"Radial threshold: {limit:g} m (review exceedances; no overall acceptance declared)." if limit else
                      "No positive radial threshold configured; exceedance counts not evaluated."),size=10,color="#53657a")
    fig.tight_layout();return chart_save(fig,folder,"executive_dashboard")

def xy_page(f, specs, limit, folder, name):
    fig,axes=plt.subplots(1,3,figsize=(15.5,5.9),layout="constrained")
    for i,(ax,(k,title,rovcol)) in enumerate(zip(axes,specs)):
        v=f.dropna(subset=[k+"_dx",k+"_dy"])
        ax.set_title(title,weight="bold",fontsize=11);ax.axhline(0,color=".7",lw=.7);ax.axvline(0,color=".7",lw=.7)
        ax.set(xlabel="ΔE (m)",ylabel="ΔN (m)",aspect="equal");ax.grid(alpha=.25)
        if v.empty:
            ax.text(.5,.5,"No valid coordinate pairs",transform=ax.transAxes,ha="center");continue
        for j,(rov,part) in enumerate(v.groupby(v[rovcol].fillna("Unknown").astype(str))):
            ax.scatter(part[k+"_dx"],part[k+"_dy"],s=16,alpha=.75,label=rov,color=COLORS[j%len(COLORS)])
        mx,my=v[k+"_dx"].mean(),v[k+"_dy"].mean()
        ax.scatter(mx,my,marker="+",s=95,color="black",label="Mean")
        if len(v)>2:
            cov=np.cov(v[[k+"_dx",k+"_dy"]].to_numpy().T)
            if np.isfinite(cov).all():
                val,vec=np.linalg.eigh(cov);val=np.maximum(val,0);angle=np.degrees(np.arctan2(vec[1,1],vec[0,1]))
                ax.add_patch(Ellipse((mx,my),2*np.sqrt(5.991*val[1]),2*np.sqrt(5.991*val[0]),angle=angle,
                                     fc="none",ec="#276AA6",ls="--",label="95% covariance ellipse"))
        r=v[k+"_dr"]; extent=max(1,float(r.max())*1.15,limit or 0)
        if limit:ax.add_patch(Circle((0,0),limit,fc="none",ec="#B44A50",ls="--",label=f"QC {limit:g} m"))
        ax.set(xlim=(-extent,extent),ylim=(-extent,extent));ax.legend(fontsize=7,loc="upper right")
        ax.text(.02,.02,f"N={len(v)} | mean R={r.mean():.2f} m | P95={r.quantile(.95):.2f} m",
                transform=ax.transAxes,fontsize=8,bbox=dict(fc="white",alpha=.9,ec="none"))
    return chart_save(fig,folder,name)

def cdf_page(f,key,title,limit,folder):
    fig,axes=plt.subplots(1,2,figsize=(14.7,6.5),layout="constrained")
    series=[("Radial",f[key+"_dr"]),("ΔE",f[key+"_dx"]),("ΔN",f[key+"_dy"]),("In-line",f[key+"_il"]),("Cross-line",f[key+"_xl"])]
    samples=[];labels=[]
    for i,(label,series_) in enumerate(series):
        arr=series_.dropna().to_numpy(float)
        if not arr.size:continue
        vals=np.sort(np.abs(arr));axes[0].step(vals,100*np.arange(1,len(vals)+1)/len(vals),where="post",label=label,color=COLORS[i])
        samples.append(arr);labels.append(label)
    for p in (50,95):axes[0].axhline(p,color=".6",ls="--",lw=.8)
    if limit:axes[0].axvline(limit,color="#B44A50",ls=":",label=f"Radial QC {limit:g} m")
    axes[0].set(title="Empirical cumulative distribution",xlabel="Absolute offset (m)",ylabel="Cumulative (%)",ylim=(0,102))
    if samples:
        axes[0].legend(fontsize=8)
        axes[1].boxplot(samples, tick_labels=labels, showmeans=True)
    else:axes[1].text(.5,.5,"No data",transform=axes[1].transAxes,ha="center")
    axes[1].set(title="Signed offsets (radial non-negative)",ylabel="Offset (m)")
    for ax in axes:ax.grid(alpha=.22)
    fig.suptitle(title,weight="bold",color="#002060",fontsize=16)
    return chart_save(fig,folder,"cdf_"+key)

class EOLUnifiedReportGenerator(base.EOLReportLabGenerator):
    def metadata(self,line):
        m=super().metadata(line)
        info=self.optional("SELECT * FROM project_main WHERE id=1")
        if not info.empty:
            for k in ("location","area","contractor","project_client_id","project_contractor_id","epsg"):
                m[k]=info.iloc[0].get(k,"")
        if self.options.get("include_tgs_logo",True) and not m.get("logo"):
            for p in (Path(__file__).resolve().parents[2]/"logos"/"2024_TGS_logo_blue.png",
                      self.db_path.parent.parent/"logos"/"2024_TGS_logo_blue.png"):
                if p.is_file():m["logo"]=str(p);break
        if self.options.get("include_tgs_logo",True) and not m.get("logo"):
            from rov.reports.node_position_comparison import NodePositionComparisonReport
            try: m["logo"]=str(NodePositionComparisonReport(str(self.db_path))._find_tgs_logo())
            except FileNotFoundError: pass
        return m

    def selected(self):return clean_selection(self.options.get("sections",[]))

    def build_line_report(self,line):
        line=str(line).strip()
        if not re.fullmatch(r"-?\d+",line):raise ValueError("Receiver line must be an integer")
        chosen=self.selected()
        if not chosen:raise ValueError("No EOL report sections selected.")
        df=self.read("SELECT * FROM DSR WHERE Line=? ORDER BY Station",(int(line),))
        for x,y in (("PreplotEasting","PreplotNorthing"),("PrimaryEasting","PrimaryNorthing"),
                    ("SecondaryEasting","SecondaryNorthing"),("PrimaryEasting1","PrimaryNorthing1"),
                    ("SecondaryEasting1","SecondaryNorthing1")):
            df[x],df[y]=base.pair(df,x,y)
        out=self.run_dir/f"EOL_Line_{line}.pdf"
        with tempfile.TemporaryDirectory(prefix="plots_",dir=self.run_dir) as t:
            sections=self.build_content(line,df,chosen,Path(t))
            partial=Path(t)/"result.pdf"
            render_unified(partial,self.metadata(line),sections,self.options)
            partial.replace(out)
        return str(out)

    def build_content(self,line,df,chosen,folder):
        old_keys=[k for k in chosen if k in base.TITLES and k!="final_comparison"]
        old=super().build_content(line,df,old_keys,folder) if old_keys else []
        results=dict(zip(old_keys,old))
        extra=set(chosen)-set(old_keys)
        if extra:
            from rov.reports.node_position_comparison import NodePositionComparisonReport
            # Use the existing chart methods with a freshly normalized dataset.
            g=NodePositionComparisonReport(str(self.db_path))
            fb=self.optional("SELECT * FROM REC_DB WHERE Line=?",(int(line),))
            vertical=self.options.get("fb_vertical_mode","omit")
            f=position_frame(df,fb,vertical)
            limit=self.options.get("radial_limit_override")
            if not limit:
                q=self.optional("SELECT * FROM project_node_qc LIMIT 1")
                if not q.empty:
                    v=base.numeric(q,"max_radial_offset").iloc[0]
                    if np.isfinite(v) and v>0:limit=float(v)
            planned=self.optional("SELECT Point FROM RPPreplot WHERE Line=?",(int(line),))
            n=planned.Point.nunique() if "Point" in planned else 0
            stations=base.numeric(df,"Station")
            dep=stations[base.times(df,"TimeStamp").notna()].nunique()
            rec=stations[base.times(df,"TimeStamp1").notna()].nunique()
            fb_valid=base.pair(fb,"REC_X","REC_Y")[0].notna()
            pr=fb.loc[fb_valid,"Point"].nunique() if "Point" in fb else 0
            counts=[("Planned",n,"Receiver stations"),("Deployed",dep,f"{dep/n:.1%}" if n else "—"),
                    ("Recovered",rec,f"{rec/n:.1%}" if n else "—"),("First break",pr,f"{pr/n:.1%}" if n else "—")]
            common_note="Horizontal differences are first coordinate source minus second. Missing/zero coordinate pairs and repeated station solutions excluded from position comparisons."
            def imgs(paths,notes=None):return dict(images=[str(p) for p in paths],notes=notes or [],orientation="landscape")
            def run(fn,prefix,*args):
                fn(f,folder,*args)
                return sorted(folder.glob(prefix))
            for key in chosen:
                if key not in extra:continue
                try:
                    if key=="executive_summary":
                        results[key]=imgs([dashboard(f,counts,limit,folder)])
                    elif key=="qc_dashboard" or key=="final_comparison":
                        results[key]=dict(headers=["Comparison (m)","Valid N","Mean","P50","P95","Max","Above limit"],
                          rows=radial_stats(f,limit),orientation="landscape",
                          notes=[common_note, f"Radial limit: {limit:g} m." if limit else "Radial limit not configured; no pass/fail classification."])
                    elif f.empty:
                        results[key]=dict(notes=["No unambiguous station data available."],orientation="landscape")
                    elif key=="position_table":
                        # Two readable native PDF tables rather than a 25-column
                        # table with tiny text. No assumed preplot Z=0.
                        cols=["Station","Node","ROV","PP E","PP N","Dep E","Dep N","Dep Z","Rec E","Rec N","Rec Z","FB E","FB N","FB Z (raw)"]
                        rows=[]
                        for _,r in f.iterrows():rows.append([fmt(r.Station,0),r.Node,r.ROV,*[fmt(r[c],1) for c in ("pp_x","pp_y","dep_x","dep_y","dep_z","rcv_x","rcv_y","rcv_z","fb_x","fb_y","fb_z_raw")]])
                        delta=[]
                        for _,r in f.iterrows():
                            dz1=r.fb_z-r.dep_z;dz2=r.fb_z-r.rcv_z
                            delta.append([fmt(r.Station,0),*[fmt(r[c]) for p in ("dep_pp","rcv_pp","rec_pp","fb_dep","fb_rcv") for c in (p+"_dx",p+"_dy",p+"_dr")],fmt(dz1),fmt(dz2)])
                        results[key]=dict(tables=[
                            dict(title="Absolute coordinates (m)",headers=cols,rows=rows,groups=[(3,4,"Preplot"),(5,7,"Deployment"),(8,10,"Recovery"),(11,13,"First Break")]),
                            dict(title="Coordinate differences (m)",headers=["Station"]+["ΔE","ΔN","R"]*5+["FB−Dep ΔZ","FB−Rec ΔZ"],
                                 rows=delta,groups=[(1,3,"Dep − PP"),(4,6,"Rec − PP"),(7,9,"FB − PP"),(10,12,"FB − Dep"),(13,15,"FB − Rec")])],
                             orientation="landscape",notes=[common_note,
                             "Z is recorded elevation for DSR. REC_DB raw Z is shown separately. " +
                             ("Cross-source ΔZ omitted until its vertical convention is selected." if vertical=="omit" else
                              "Cross-source ΔZ uses first-break elevation derived from " + ("positive depth." if vertical=="depth" else "negative elevation.")+" Incompatible signs are excluded; datum consistency must be confirmed by the operator.")])
                    elif key=="xy_preplot":results[key]=imgs([xy_page(f,SPEC[:3],limit,folder,key)])
                    elif key=="xy_cross":results[key]=imgs([xy_page(f,SPEC[3:],limit,folder,key)])
                    elif key=="station_offsets":
                        results[key]=imgs(run(g._make_chart_page_offsets,"node_position_offsets_page.png"),["Depth profiles are magnitudes; first-break depths omitted unless convention selected."])
                    elif key=="il_xl_radial":results[key]=imgs(run(g._make_chart_page_il_xl_radial,"node_position_il_xl_radial_page.png"))
                    elif key=="recdb_cross":results[key]=imgs(run(g._make_chart_page_recdb_cross_comparisons,"node_position_recdb_cross_comparison_page.png"))
                    elif key=="cdf_boxplots":
                        results[key]=imgs([cdf_page(f,k,t,limit,folder) for k,t,_ in SPEC if f[k+"_dr"].notna().any()])
                    elif key=="heatmaps":
                        if limit:results[key]=imgs(run(g._make_heatmap_depth_profile_page,"node_position_heatmap_depth_profile_page.png",limit))
                        else:results[key]=dict(notes=["Configure a positive project radial threshold or report override to generate threshold-scaled heatmaps."],orientation="landscape")
                    elif key=="directional":results[key]=imgs(run(g._make_directional_analysis_page,"node_position_directional_*_page.png"))
                    elif key=="polar":results[key]=imgs(run(g._make_polar_offsets_page,"node_position_polar_*_page.png"),["The existing polar plots use a percentile-focused display; labelled maximum markers may be clipped to the visible radial scale. Statistics include all valid values."])
                except Exception as exc:
                    base.LOG.exception("Unified EOL section %s failed",key)
                    results[key]=dict(notes=[f"Section generation failed: {type(exc).__name__}: {exc}"])
        ordered=[]
        for key in chosen:
            result=results.get(key,{"notes":["No data available."]})
            result["key"]=key
            result["title"]=SECTIONS[key][1]
            ordered.append(result)
        return ordered

class UnifiedDoc(BaseDocTemplate):
    def __init__(self,path,meta,paper,initial):
        self.meta=meta;self._pass_pages=0;self._last_total=0
        super().__init__(str(path),pagesize=landscape(paper) if initial=="landscape" else paper,
                         title=f"EOL Report - Line {meta['line']}",author=meta.get("prepared_by",""))
        for name in (initial, "portrait" if initial=="landscape" else "landscape"):
            w,h=landscape(paper) if name=="landscape" else paper
            self.addPageTemplates(PageTemplate(id=name,pagesize=(w,h),frames=[
                Frame(MARGIN,BOTTOM,w-2*MARGIN,h-TOP-BOTTOM,leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0)],
                onPage=self.header))
    def beforeDocument(self):
        self._last_total=self._pass_pages;self._pass_pages=0
    def afterPage(self):self._pass_pages=self.page
    def _allSatisfied(self):
        return super()._allSatisfied() and self._last_total==self._pass_pages
    def header(self,c,doc):
        w,h=c._pagesize;c.saveState()
        c.setStrokeColor(NAVY);c.setLineWidth(.9);c.rect(4*mm,4*mm,w-8*mm,h-8*mm,stroke=1,fill=0)
        if doc.page!=1:
            logo=self.meta.get("logo");x=MARGIN
            if logo:
                try:
                    ir=ImageReader(str(logo));iw,ih=ir.getSize();ratio=min(11*mm/iw,8*mm/ih)
                    c.drawImage(ir,x,h-17*mm,width=iw*ratio,height=ih*ratio,mask="auto");x+=15*mm
                except Exception:pass
            c.setFillColor(NAVY);c.setFont("SWL-Bold",11);c.drawString(x,h-12*mm,"EOL REPORT")
            if self.meta.get("page_numbers",True):
                c.setFont("SWL-Regular",8)
                c.drawRightString(w-MARGIN,h-12*mm,f"Page {doc.page} of {self._last_total or doc.page}")
            project=f"Project: {self.meta['project']}  |  Receiver Line: {self.meta['line']}"
            size=8
            while pdfmetrics.stringWidth(project,"SWL-Regular",size)>w-x-MARGIN and len(project)>20:project=project[:-2]
            c.setFont("SWL-Regular",size);c.drawString(x,h-20*mm,project)
            c.setLineWidth(.55);c.line(MARGIN,h-23*mm,w-MARGIN,h-23*mm)
        c.restoreState()
    def afterFlowable(self,flowable):
        entry=getattr(flowable,"toc_entry",None)
        if entry:
            heading,key,level=entry
            self.canv.bookmarkPage(key);self.canv.addOutlineEntry(heading,key,level=level,closed=False)
            self.notify("TOCEntry",(level,escape(heading),self.page,key))

def render_unified(path,metadata,sections,options):
    base._fonts()
    st={
        "heading":ParagraphStyle("EOLHeading",fontName="SWL-Bold",fontSize=15,leading=19,textColor=NAVY,spaceAfter=7,keepWithNext=True),
        "continued":ParagraphStyle("EOLContinued",fontName="SWL-Bold",fontSize=12,leading=15,textColor=NAVY,spaceAfter=6,keepWithNext=True),
        "body":ParagraphStyle("EOLBody",fontName="SWL-Regular",fontSize=8.6,leading=12,textColor=GRAY,spaceAfter=6),
        "cell":ParagraphStyle("EOLCell",fontName="SWL-Regular",fontSize=7.4,leading=9.6,textColor=NAVY),
        "th":ParagraphStyle("EOLTH",fontName="SWL-Bold",fontSize=7.4,leading=9.6,textColor=NAVY),
        "cover":ParagraphStyle("EOLCover",fontName="SWL-Bold",fontSize=27,leading=32,textColor=NAVY,alignment=TA_CENTER,spaceAfter=9),
        "sub":ParagraphStyle("EOLSub",fontName="SWL-Regular",fontSize=12,leading=16,textColor=NAVY,alignment=TA_CENTER,spaceAfter=5),
    }
    paper=LETTER if str(options.get("page_size","A4")).lower()=="letter" else A4
    layout=options.get("report_layout") or ("auto" if options.get("auto_orientation",True) else "portrait")
    initial="portrait" if layout=="portrait" else "landscape"
    doc=UnifiedDoc(path,metadata,paper,initial)
    orientation=initial;story=[]
    def dims():
        w,h=landscape(paper) if orientation=="landscape" else paper
        return w-2*MARGIN,h-TOP-BOTTOM
    def page(target):
        nonlocal orientation
        target=target if layout=="auto" else initial
        story.extend([NextPageTemplate(target),PageBreak()]);orientation=target
    def body(s):return Paragraph(stxt(s),st["body"])
    # The Node Position report cover: centred logo, framed page, navy title,
    # structured project metadata, and one EOL report name.
    logo=metadata.get("logo")
    story.append(Spacer(1,3*mm))
    if logo:
        ir=ImageReader(str(logo));iw,ih=ir.getSize();scale=min(40*mm/iw,28*mm/ih)
        story.append(Image(str(logo),width=iw*scale,height=ih*scale,hAlign="CENTER"))
        story.append(Spacer(1,6*mm))
    story.extend([Paragraph("END OF LINE REPORT",st["cover"]),
                  Paragraph("Receiver positioning, deployment, source and recovery QC",st["sub"]),
                  Spacer(1,7*mm)])
    rows=[("Project name",metadata["project"]),("Location",metadata.get("location")),("Area",metadata.get("area")),
          ("Client",metadata.get("client")),("Contractor",metadata.get("contractor")),
          ("Client project ID",metadata.get("project_client_id")),("Contractor project ID",metadata.get("project_contractor_id")),
          ("EPSG",metadata.get("epsg")),("Receiver line",metadata["line"]),("Vessels",metadata.get("vessels")),
          ("Prepared by",metadata.get("prepared_by")),("Generated (UTC)",metadata["generated"])]
    w,_=dims()
    # SWL_EOL_VESSELS_V5
    # Individual vessels on separate lines; a long roster wraps compactly.
    coverdata=[[Paragraph(stxt(k),st["th"]),Paragraph(stxt(
        (v.replace("\n","; ") if k=="Vessels" and isinstance(v,str) and v.count("\n")>=8 else v) or "—"),st["cell"])] for k,v in rows]
    t=Table(coverdata,colWidths=[w*.24,w*.43],hAlign="CENTER",splitInRow=1)
    t.setStyle(TableStyle([("ROWBACKGROUNDS",(0,0),(-1,-1),[colors.white,PALE]),
                           ("TOPPADDING",(0,0),(-1,-1),3),("BOTTOMPADDING",(0,0),(-1,-1),3),
                           ("VALIGN",(0,0),(-1,-1),"TOP")]))
    story.extend([t,Spacer(1,5*mm),Paragraph("SeisWebLog - ROV Data Management &amp; Reporting System",st["sub"])])
    page(initial);story.append(Paragraph("TABLE OF CONTENTS",st["heading"]))
    toc=TableOfContents()
    toc.levelStyles=[ParagraphStyle("EOLTOC0",fontName="SWL-Bold",fontSize=9,leading=15,textColor=NAVY),
                     ParagraphStyle("EOLTOC1",fontName="SWL-Regular",fontSize=8.5,leading=13,leftIndent=15,textColor=GRAY)]
    toc.tableStyle.add("TOPPADDING",(0,0),(-1,-1),1)
    toc.tableStyle.add("BOTTOMPADDING",(0,0),(-1,-1),1)
    story.append(toc)

    def table_blocks(headers,rows,groups=None):
        """For narrow portrait pages split wide tables into readable column sets."""
        if orientation!="portrait" or len(headers)<=8:return [(headers,rows,groups)]
        blocks=[]
        for start in range(1,len(headers),6):
            idx=[0]+list(range(start,min(len(headers),start+6)))
            h=[headers[j] for j in idx]
            if groups:
                for j,col in enumerate(idx[1:],1):
                    g=next((label for a,b,label in groups if a<=col<=b),"")
                    if g:h[j]=g+" "+str(h[j])
            blocks.append((h,[[row[j] for j in idx] for row in rows],None))
        return blocks

    def native_table(headers,rows,groups):
        w,_=dims();cols=len(headers);groups=groups or []
        widths=[w/cols]*cols
        if cols==2:widths=[w*.37,w*.63]
        elif cols==7 and headers[0]=="Comparison (m)":widths=[w*.32]+[w*.68/6]*6
        elif cols==9 and headers[0]=="Station":widths=[w*x for x in (.07,.12,.075,.16,.105,.12,.10,.085,.165)]
        elif cols==14:
            weights=[.075,.135,.06]+[.73/11]*11;widths=[w*x for x in weights]
        elif cols>=16:widths=[w*.065]+[w*.935/(cols-1)]*(cols-1)
        cell_st=st["cell"];header_st=st["th"]
        if cols>=13:
            cell_st=ParagraphStyle("CompactCell",parent=cell_st,fontSize=6.6,leading=8.5)
            header_st=ParagraphStyle("CompactHeader",parent=header_st,fontSize=6.6,leading=8.5)
        data=[];group_styles=[]
        if groups:
            first=[""]*cols
            bg=[colors.HexColor(s) for s in ("#FFF2CC","#C6EFCE","#D9EAD3","#FCE4D6","#F4CCCC")]
            for i,(a,b,label) in enumerate(groups):
                first[a]=label;group_styles.extend([("SPAN",(a,0),(b,0)),("BACKGROUND",(a,0),(b,0),bg[i%len(bg)])])
            data.append([Paragraph(stxt(v),header_st) for v in first])
        data.append([Paragraph(stxt(v),header_st) for v in headers])
        for row in rows:
            data.append([Paragraph(stxt(v),cell_st) for v in row])
        head=2 if groups else 1
        if not rows:data.append([Paragraph("No data",cell_st)]+[Paragraph("",cell_st)]*(cols-1))
        tb=LongTable(data,colWidths=widths,repeatRows=head,hAlign="LEFT",splitByRow=1)
        tb.setStyle(TableStyle([("BACKGROUND",(0,0),(-1,head-1),PALE),("ROWBACKGROUNDS",(0,head),(-1,-1),[colors.white,colors.HexColor("#F5F8FB")]),
            ("GRID",(0,0),(-1,-1),.35,colors.HexColor("#D5DFEB")),("VALIGN",(0,0),(-1,-1),"TOP"),
            ("LEFTPADDING",(0,0),(-1,-1),2.5),("RIGHTPADDING",(0,0),(-1,-1),2.5),
            ("TOPPADDING",(0,0),(-1,-1),2.5),("BOTTOMPADDING",(0,0),(-1,-1),2.5)]+group_styles))
        return tb

    selected={s["key"] for s in sections};main_prefix=None
    for section in sections:
        key=section["key"];num,title=SECTIONS[key];label=f"{num}. {title}" if "." not in num else f"{num} {title}"
        target=section.get("orientation","landscape")
        # Most Node Position pages are landscape. Keep individual node maps
        # and the original primary/secondary scatter in portrait in auto mode.
        if key not in ("deployment_single_node_map","deployment_primary_secondary"):target="landscape"
        page(target)
        is_sub="." in num
        prefix=num.split(".")[0]
        level=1 if is_sub and main_prefix==prefix else 0
        if not is_sub:main_prefix=prefix
        h=Paragraph(stxt(label),st["heading"]);h.toc_entry=(label,"section-"+key,level);story.append(h)
        notes=section.get("notes",[])
        for note in notes:story.append(body(note))
        tables=section.get("tables",[])
        if section.get("headers"):tables=[dict(headers=section["headers"],rows=section.get("rows",[]))]+tables
        table_pages=0
        for table in tables:
            rows=list(table.get("rows",[]));headers=table["headers"];groups=table.get("groups")
            for bi,(hs,rs,gs) in enumerate(table_blocks(headers,rows,groups)):
                # Maximum requested rows; LongTable additionally splits if
                # page/table height demands it, repeating the full header.
                n=int(options.get("table_rows_per_page",30))
                # Balance chunks and measure actual row heights, including wrapping.
                # This avoids orphan headings and short trailing pages.
                w,h=dims()
                reserve=48+(22 if table.get("title") else 0)
                if not table_pages:
                    reserve+=sum(body(note).wrap(w,h)[1]+8 for note in notes)
                while True:
                    pages=max(1,math.ceil(len(rs)/n))
                    q,r=divmod(len(rs),pages)
                    chunks=[];offset=0
                    for j in range(pages):
                        count=q+(j<r);chunks.append(rs[offset:offset+count]);offset+=count
                    if n==1 or all(native_table(hs,c,gs).wrap(w,h)[1]<=h-reserve for c in chunks):
                        break
                    n-=1
                for i,chunk in enumerate(chunks):
                    if table_pages:
                        page(target);story.append(Paragraph(stxt(label+" (continued)"),st["continued"]))
                    if table.get("title"):story.append(Paragraph(stxt(table["title"]),st["continued"]))
                    story.append(native_table(hs,chunk,gs));table_pages+=1
        paths=section.get("images",[])
        for j,raw in enumerate(paths):
            p=Path(raw)
            if not p.is_file():story.append(body("Chart unavailable."));continue
            if j or table_pages:
                page(target);story.append(Paragraph(stxt(label+f" ({j+1}/{len(paths)})"),st["continued"]))
            iw,ih=ImageReader(str(p)).getSize();w,h=dims()
            # Take measured note height into account on the first image page.
            reserve=40
            if not j and not table_pages:reserve+=sum(body(n).wrap(w,h)[1]+7 for n in notes)
            scale=min(w/iw,max(40,h-reserve)/ih)
            story.append(Image(str(p),width=iw*scale,height=ih*scale,hAlign="CENTER"))
        if not notes and not tables and not paths:story.append(body("No valid data available for this section."))
    doc.multiBuild(story)
