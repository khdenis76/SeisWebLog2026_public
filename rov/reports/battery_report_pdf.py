"""Branded ReportLab battery report. No LaTeX or network dependencies."""
from __future__ import annotations

from collections import Counter
from io import BytesIO
from pathlib import Path
from threading import RLock
from reportlab.pdfgen import canvas
from reportlab.lib.pagesizes import A4, landscape
from reportlab.lib.colors import HexColor, Color, white
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase.pdfmetrics import stringWidth
from matplotlib.figure import Figure
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.lines import Line2D
from matplotlib.ticker import ScalarFormatter, MaxNLocator
from matplotlib.colors import Normalize
from matplotlib.cm import ScalarMappable
from .battery_report import (TYPES,RISKS,COLORS,MARKER_MPL,marker_for,model_types,summary,distribution,activation_distribution,activation_audit,forecast,display, present_types, endurance_color, ENDURANCE_LABELS, ENDURANCE_COLORS)

W,H=landscape(A4)
NAVY="#10354b"; INK="#173547"; MUTED="#526879"; BG="#f1f5f8"; TEAL="#067f88"; BORDER="#d7e1e8"
LOCK=RLock()
ROOT=Path(__file__).resolve().parents[2]

def logo_paths():
    logo_path = ROOT/"logos/2024_TGS_logo_blue.png"
    return [logo_path] if logo_path.is_file() else []

def text(c,x,y,value,size=11,color=INK,bold=False,max_width=None):
    value=str(value or "")
    font="Helvetica-Bold" if bold else "Helvetica"
    if max_width and stringWidth(value,font,size)>max_width:
        while value and stringWidth(value+"...",font,size)>max_width:
            value=value[:-1]
        value+="..."
    c.setFont(font,size);c.setFillColor(HexColor(color));c.drawString(x,y,value)

def right(c,x,y,value,size=10,color=MUTED,bold=False):
    c.setFont("Helvetica-Bold" if bold else "Helvetica",size);c.setFillColor(HexColor(color));c.drawRightString(x,y,str(value))

def wrap(c,x,y,value,width,size=10,leading=14,color=MUTED,maxlines=4):
    words=str(value).split(); line=""; lines=[]
    for word in words:
        nxt=(line+" "+word).strip()
        if line and stringWidth(nxt,"Helvetica",size)>width: lines.append(line);line=word
        else: line=nxt
    if line: lines.append(line)
    for i,line in enumerate(lines[:maxlines]):
        text(c,x,y-i*leading,line,size,color,max_width=width)

def logo_bytes(p):
    return p.read_bytes()

def logo(c,p,x,y,w,h):
    try:
        im=ImageReader(BytesIO(logo_bytes(p)));iw,ih=im.getSize(); scale=min(w/iw,h/ih)
        c.drawImage(im,x,y+(h-ih*scale)/2,width=iw*scale,height=ih*scale,mask="auto")
    except Exception: pass

def page_number(c,page):
    right(c,W-34,19,f"Page {page} of {c._battery_total}",8,MUTED,True)

def frame(c,report,page,title,subtitle=""):
    if c._battery_page_titles[page-1]!=title:
        raise ValueError(f"Report page plan mismatch at {page}: {title}")
    if page in c._battery_section_starts:
        c.bookmarkPage(f"page-{page}")
        c.addOutlineEntry(title,f"page-{page}",level=0,closed=False)
    c.setFillColor(HexColor(NAVY));c.rect(0,H-56,W,56,fill=1,stroke=0)
    text(c,34,H-22,"SEISWEBLOG   /   SM BATTERY LIFE",9,"#d0e9ed",True)
    text(c,34,H-43,title,18,"#ffffff",True,max_width=W-210)
    right(c,W-34,H-23,report["as_of"],9,"#ffffff")
    if subtitle: text(c,36,H-73,subtitle,9,MUTED,max_width=W-72)
    c.setStrokeColor(HexColor(BORDER));c.line(34,33,W-34,33)
    text(c,34,19,report["meta"].get("project",""),8,MUTED,max_width=310)
    text(c,360,19,"Historical preview" if report["meta"].get("demo") else "Survey Manager | Estimated endurance",8,MUTED)
    page_number(c,page)

def card(c,x,y,w,h,label,value,sub="",accent=TEAL):
    c.setFillColor(HexColor(BG));c.roundRect(x,y,w,h,7,fill=1,stroke=0)
    c.setFillColor(HexColor(accent));c.rect(x,y,4,h,fill=1,stroke=0)
    text(c,x+13,y+h-18,label,9,MUTED,True,max_width=w-25)
    text(c,x+13,y+19 if not sub else y+24,value,25,accent,True,max_width=w-25)
    if sub: text(c,x+13,y+9,sub,8,MUTED,max_width=w-25)

def table(c,x,top,widths,headers,rows,*,height=19,font=9):
    w=sum(widths)
    c.setFillColor(HexColor(NAVY));c.rect(x,top-height,w,height,fill=1,stroke=0)
    xx=x
    for head,ww in zip(headers,widths):
        text(c,xx+5,top-height+6,head,8,"#ffffff",True,max_width=ww-10);xx+=ww
    for i,row in enumerate(rows):
        y=top-(i+2)*height
        c.setFillColor(HexColor("#f0f5f7" if i%2==0 else "#ffffff"));c.rect(x,y,w,height,fill=1,stroke=0)
        xx=x
        for value,ww in zip(row,widths):
            text(c,xx+5,y+5,display(value),font,INK,max_width=ww-10);xx+=ww
    return top-(len(rows)+1)*height

def drawfig(c,fig,x,y,w,h):
    stream=BytesIO()
    FigureCanvasAgg(fig).print_png(stream);stream.seek(0)
    c.drawImage(ImageReader(stream),x,y,width=w,height=h,mask="auto")

def chart_axes(ax):
    ax.set_facecolor("#ffffff")
    ax.spines[["top","right"]].set_visible(False)
    ax.spines[["left","bottom"]].set_color(BORDER)
    ax.tick_params(colors=MUTED,labelsize=8)
    ax.yaxis.grid(True,alpha=.19)
    ax.set_axisbelow(True)

def band_legend(c,y):
    # Individual swatches are deliberately the same colours in PDF and HTML.
    n=len(ENDURANCE_LABELS); width=770/n
    for i,(label,color) in enumerate(zip(ENDURANCE_LABELS,ENDURANCE_COLORS)):
        x=36+i*width
        c.setFillColor(HexColor(color));c.rect(x,y,42,9,fill=1,stroke=0)
        text(c,x,y-11,label,7.5,MUTED,max_width=width-2)

def panel_grid(fig,kinds):
    n=len(kinds)
    if n<=1: return (1,1)
    if n==2: return (1,2)
    return (2,2)

def dist_fig(report,kinds):
    fig=Figure(figsize=(10.2,5.4),dpi=150,layout="constrained")
    if not kinds:
        ax=fig.add_subplot(111);ax.axis("off");ax.text(.5,.5,"No deployed records",ha="center",color=MUTED)
        return fig
    nr,nc=panel_grid(fig,kinds)
    for i,kind in enumerate(kinds):
        ax=fig.add_subplot(nr,nc,i+1);labels,counts=distribution(report,kind)
        ax.bar(range(len(labels)),counts,color=ENDURANCE_COLORS,width=.8)
        ax.set_title(f"{kind}   |   {sum(counts):,} records",loc="left",fontsize=11,fontweight="bold",color=INK)
        ax.set_xticks(range(len(labels)),labels,rotation=65,ha="right",fontsize=7)
        ax.set_ylabel("Nodes",fontsize=8,color=MUTED)
        ax.yaxis.set_major_locator(MaxNLocator(integer=True));chart_axes(ax)
        ax.set_ylim(bottom=0,top=max(1.1,max(counts,default=0)*1.1))
    return fig

def map_fig(report,grouped=False,kinds=None):
    rows=report["nodes"]; mapped=[n for n in rows if n["x"] is not None and n["y"] is not None]
    fig=Figure(figsize=(10.1,5.3),dpi=150,layout="constrained")
    groups=list(kinds or []) if grouped else ["All node types"]
    plan=[] if grouped else report.get("preplot",[])
    if not groups:
        ax=fig.add_subplot(111);ax.axis("off");ax.text(.5,.5,"No deployed node models",ha="center",color=MUTED)
        return fig
    nr,nc=panel_grid(fig,groups)
    for i,kind in enumerate(groups):
        ax=fig.add_subplot(nr,nc,i+1)
        sel=[n for n in mapped if not grouped or n["kind"]==kind]
        ax.set_title(f"{kind}  |  {len(sel):,} mapped",loc="left",fontweight="bold",color=INK,fontsize=10)
        if plan:
            ax.scatter([xy[0] for xy in plan],[xy[1] for xy in plan],s=5,marker="o",
                       c="#bcc8ce",alpha=.72,linewidths=0,zorder=1)
        for t in present_types(report,include_unknown=True):
            ns=[n for n in sel if n["kind"]==t]
            if not ns:continue
            size=max(10,min(52,2100/len(sel)**.55))
            ax.scatter([n["x"] for n in ns],[n["y"] for n in ns],s=size,
                marker=MARKER_MPL[marker_for(t,report["config"])],
                c=[endurance_color(n["days"]) for n in ns],alpha=.97,
                linewidths=.4,edgecolors="#647483" if t!="Unknown" else None,zorder=3)
        if mapped or plan:
            xs=[n["x"] for n in mapped]+[xy[0] for xy in plan];ys=[n["y"] for n in mapped]+[xy[1] for xy in plan]
            pad=max(20,max(max(xs)-min(xs),max(ys)-min(ys))*.06)
            ax.set_xlim(min(xs)-pad,max(xs)+pad);ax.set_ylim(min(ys)-pad,max(ys)+pad)
        ax.set_aspect("equal",adjustable="box")
        for a in (ax.xaxis,ax.yaxis):
            f=ScalarFormatter(useOffset=False);f.set_scientific(False);a.set_major_formatter(f)
            a.set_major_locator(MaxNLocator(5))
        ax.set_xlabel("Easting (project grid)" if plan else "Actual X (project grid)",fontsize=8);ax.set_ylabel("Northing (project grid)" if plan else "Actual Y (project grid)",fontsize=8)
        ax.grid(True,alpha=.19);ax.tick_params(labelsize=8)
        if not sel:
            ax.text(.5,.5,"No valid coordinates",transform=ax.transAxes,ha="center",color=MUTED)
    return fig

def overview_fig(report):
    ts=list(present_types(report,include_unknown=True))
    fig=Figure(figsize=(10.2,4.2 if len(ts)>5 else 3.1),dpi=140,layout="constrained")
    ax=fig.add_subplot(121)
    if ts:
        left=[0]*len(ts); values=[distribution(report,t)[1] for t in ts]
        for i,col in enumerate(ENDURANCE_COLORS):
            counts=[v[i] for v in values]
            ax.barh(ts,counts,left=left,color=col,edgecolor="#ffffff",linewidth=.2)
            left=[a+b for a,b in zip(left,counts)]
        ax.invert_yaxis()
    else:ax.text(.5,.5,"No deployed records",transform=ax.transAxes,ha="center",color=MUTED)
    ax.set_title("Remaining endurance by node type",loc="left",color=INK,fontweight="bold",fontsize=10)
    ax.set_xlabel("Deployed nodes",fontsize=9);ax.xaxis.set_major_locator(MaxNLocator(integer=True));chart_axes(ax)
    ax=fig.add_subplot(122);x,y=forecast(report,60)
    ax.step(x,y,where="post",color=TEAL,lw=2);ax.fill_between(x,y,step="post",alpha=.12,color=TEAL)
    ax.set_title("Cumulative estimated expirations",loc="left",fontweight="bold",color=INK,fontsize=10)
    ax.set_xlabel("Days from report UTC",fontsize=9);ax.set_ylabel("Nodes",fontsize=9)
    ax.yaxis.set_major_locator(MaxNLocator(integer=True));chart_axes(ax)
    return fig

def chunks(items,size):
    return [items[i:i+size] for i in range(0,len(items),size)] or [items[:0]]

def report_plan(report):
    """Precompute every section's actual page span for contents and footers."""
    kinds=present_types(report,include_unknown=True)
    counts=[("Days since start",*activation_distribution(report))]+[(k,*distribution(report,k)) for k in kinds]
    count_pages=sum((max(len(g[1]) for g in group)+21)//22 for group in chunks(counts,5))
    sections=[("Executive summary",1)]
    if len(summary(report)["types"])>5:sections.append(("Node model summary",1))
    sections += [
        ("Remaining endurance distribution",len(chunks(kinds,4))),
        ("Histogram count tables",count_pages),
        ("Combined remaining endurance map",1),
        ("Remaining endurance maps by node type",len(chunks(kinds,4))),
        ("Recovery priority by receiver line",len(chunks(report["lines"],19))),
        ("Activation and expiry audit",len(chunks(activation_audit(report),19))),
        ("Method and data quality",1)]
    if report["config"].get("models"):sections.append(("Additional node model definitions",len(chunks(report["config"]["models"],4))))
    if report["issues"]:sections.append(("Exceptions and input QC",len(chunks(report["issues"][:100],20))))
    plan=[];titles=["Cover","Contents"]
    first=3
    for name,count in sections:
        plan.append((name,first,first+count-1));titles.extend([name]*count);first+=count
    return plan,titles

def generate_pdf(report):
    with LOCK:
        return _generate_pdf(report)

def _generate_pdf(report):
    stream=BytesIO();c=canvas.Canvas(stream,pagesize=(W,H),pageCompression=1)
    c.setTitle("SeisWebLog | SM Battery Life Report");c.setAuthor("SeisWebLog")
    sm=summary(report);risk=sm["risks"];cfg=report["config"];meta=report["meta"]
    plan,titles=report_plan(report)
    c._battery_total=len(titles);c._battery_page_titles=titles
    c._battery_section_starts={2,*[first for _,first,_ in plan]}
    c.bookmarkPage("page-1");c.addOutlineEntry("Cover","page-1",level=0)
    # Cover
    c.setFillColor(HexColor(NAVY));c.rect(0,278,W,H-278,fill=1,stroke=0)
    for p in logo_paths():
        c.setFillColor(HexColor("#ffffff"));c.roundRect(38,H-91,66,66,8,fill=1,stroke=0)
        logo(c,p,48,H-85,46,54)
    text(c,42,472,"OBN SURVEY  /  OPERATIONAL QC",11,"#99d7d7",True)
    text(c,42,415,"Node Battery Life",39,"#ffffff",True)
    text(c,42,376,"Survey Manager report",24,"#d7e9ee",True)
    wrap(c,43,338,meta.get("project",""),W-85,16,18,"#ffffff",2)
    if meta.get("demo"):
        text(c,W-265,H-50,"HISTORICAL DATA PREVIEW",10,"#ffffff",True)
    text(c,43,251,"REPORT SNAPSHOT  (UTC)",10,MUTED,True)
    text(c,43,225,report["as_of"],18,INK,True)
    details="  |  ".join(f"{label}: {meta[k]}" for k,label in (("client","Client"),("contractor","Contractor"),("prepared_by","Prepared by")) if meta.get(k))
    if details: text(c,43,212,details,8,MUTED,max_width=W-85)
    labels=[("Deployed records",f'{sm["total"]:,}',"After recovery/ID checks",TEAL),
           ("Estimated expiry",f'{sm["known"]:,}',"Valid runtime estimate",TEAL),
           ("Expired / critical",f'{risk["Expired"]+risk["Critical"]:,}',"Priority review",COLORS["Critical"]),
           ("Unknown runtime",f'{risk["Unknown"]:,}',"Requires data QC",COLORS["Unknown"])]
    for i,(lab,val,sub,col) in enumerate(labels):
        card(c,42+i*193,132,182,70,lab,val,sub,col)
    text(c,43,104,"Nominal endurance limits",10,INK,True)
    wrap(c,43,86,"  |  ".join(f"{k}: {cfg['caps'][k]} days" for k in present_types(report) if k in cfg["caps"]) or "No classified active node models",W-86,9,12,MUTED,2)
    wrap(c,43,57,"Estimates, not measured battery charge. Only SM Deployed records are assessed. "
         "Recovery conflicts and repeated active node IDs are excluded and reported.",W-86,9,13,MUTED)
    text(c,43,19,meta.get("source",""),8,MUTED,max_width=540)
    page_number(c,1);c.showPage()
    page=2
    frame(c,report,page,"Contents","Select a section title or use the PDF bookmarks to navigate.")
    for index,(name,first,last) in enumerate(plan):
        y=H-108-index*31
        c.setFillColor(HexColor(BG if index%2==0 else "#ffffff"));c.roundRect(40,y-13,W-80,27,3,fill=1,stroke=0)
        text(c,53,y-4,name,12,INK,True,max_width=W-200)
        right(c,W-55,y-4,str(first) if first==last else f"{first}-{last}",11,TEAL,True)
        c.linkRect("",f"page-{first}",(40,y-13,W-40,y+14),relative=0,thickness=0)
    c.showPage();page+=1
    # Overview
    frame(c,report,page,"Executive summary","Counts use the same UTC snapshot and validated configuration across all pages.")
    headers=["Node type","Limit (d)","Deployed","Valid","Min left (d)","Mean left (d)","Max left (d)","Expired","Critical","Warning","Unknown"]
    widths=[86,64,68,49,75,83,82,62,62,64,64]
    entries=[[r["kind"],r["cap"],r["total"],r["known"],r["minimum"],r["mean"],r["maximum"],r["expired"],r["critical"],r["warning"],r["unknown"]] for r in sm["types"]]
    if len(entries)<=5:
        table(c,36,H-91,widths,headers,entries,height=21)
        drawfig(c,overview_fig(report),36,100,770,248)
    else:
        drawfig(c,overview_fig(report),36,108,770,390)
    band_legend(c,82)
    text(c,38,50,f'Risk thresholds (table): Critical <= {cfg["critical"]} d | Warning <= {cfg["warning"]} d | Expired <= 0 d. Colour bins are independent of these thresholds.',8,MUTED)
    c.showPage();page+=1
    if len(entries)>5:
        frame(c,report,page,"Node model summary","Only node models represented in the active deployed snapshot.")
        table(c,36,H-91,widths,headers,entries,height=24)
        c.showPage();page+=1
    kinds=present_types(report,include_unknown=True)
    for group in chunks(kinds,4):
        frame(c,report,page,"Remaining endurance distribution","Fixed 10-day bins for all models. Overdue and unknown records remain separate; >130 retains the top colour.")
        drawfig(c,dist_fig(report,group),36,78,770,440)
        band_legend(c,59)
        c.showPage();page+=1
    # Exact histogram counts (including activation age). Split long custom caps.
    counts_groups=[("Days since start",*activation_distribution(report))]+[(kind,*distribution(report,kind)) for kind in kinds]
    for startcol in range(0,len(counts_groups),5):
        group=counts_groups[startcol:startcol+5]
        for startrow in range(0,max(len(g[1]) for g in group),22):
            frame(c,report,page,"Histogram count tables","Intervals are lower-exclusive / upper-inclusive for positive days (zero-age activations are in the first bin). Expired / unknown separate.")
            for i,(kind,bins,counts) in enumerate(group):
                x=36+i*155
                text(c,x,H-98,kind,11,INK,True,max_width=146)
                rows=list(zip(bins,counts))[startrow:startrow+22]
                table(c,x,H-112,[83,64],["Days","Count"],rows or [["—","—"]],height=18,font=8)
                text(c,x,54,f"Total: {sum(counts):,}",9,MUTED,True)
            c.showPage();page+=1
    frame(c,report,page,"Combined remaining endurance map",f'{sm["mapped"]:,} mapped / {sm["total"]:,} active records   |   Actual SM coordinates   |   Project EPSG: {meta.get("epsg") or "not specified"}')
    drawfig(c,map_fig(report),36,93,770,426)
    band_legend(c,75)
    text(c,44,48,"Days remaining: <=0 is expired (purple); >130 uses the top colour; unknown is grey.",8,MUTED)
    pp=report.get("preplot",[])
    text(c,44,38,f"Light-grey background: {len(pp):,} planned stations ({meta.get('preplot_source','receiver preplot')})." if pp else "Receiver preplot unavailable; actual SM coordinates only.",8,MUTED,max_width=W-88)
    c.showPage();page+=1
    for group in chunks(kinds,4):
        frame(c,report,page,"Remaining endurance maps by node type","Only models represented by deployed records. Common extent and fixed 10-day colour groups.")
        drawfig(c,map_fig(report,True,group),36,90,770,429)
        band_legend(c,73)
        text(c,39,45,"Positive fractional days are grouped by (0,10], (10,20], etc. >130 is not capped in calculation or tables.",8,MUTED)
        c.showPage();page+=1
    # Priorities, all groups paginated.
    priorities=report["lines"]
    for start in range(0,max(1,len(priorities)),19):
        frame(c,report,page,"Recovery priority by receiver line", "Sorted by earliest estimated expiry (negative days are overdue). Groups without a valid estimate require data QC.")
        heads=["RL","Type","Nodes","Min (d)","Avg (d)","Max (d)","Expired","Critical","Warning","Unknown","First STA"]
        widths=[70,78,55,67,66,67,65,65,65,65,91]
        rr=[[r["line"],r["kind"],r["total"],r["minimum"],r["mean"],r["maximum"],r["expired"],r["critical"],r["warning"],r["unknown"],r["first_station"]] for r in priorities[start:start+19]]
        table(c,36,H-92,widths,heads,rr or [["No deployed records"]+[""]*10],height=21)
        text(c,38,51,f'Groups {start+1 if priorities else 0}–{min(start+19,len(priorities))} of {len(priorities)}  |  Full node-level detail in interactive HTML.',9,MUTED)
        c.showPage();page+=1
    audit=activation_audit(report)
    for start in range(0,max(1,len(audit)),19):
        frame(c,report,page,"Activation and expiry audit","Earliest and latest valid adjusted start plus first estimated expiry, overall and per node type.")
        heads=["Scope","Type","RL","STA","Adjusted start (UTC)","Start basis","Buffer","Age (d)","Left (d)"]
        widths=[82,74,58,58,177,114,54,75,74]
        rr=[[r["scope"],r["kind"],r["line"],r["station"],r["start"],r["basis"],r["buffer"],r["age"],r["days"]] for r in audit[start:start+19]]
        table(c,36,H-92,widths,heads,rr or [["No valid runtime"]+[""]*8],height=21,font=8)
        text(c,38,49,"Earliest expiry can differ from earliest activation because nominal endurance varies by node type.",9,MUTED)
        c.showPage();page+=1
    # QC and definitions.
    frame(c,report,page,"Method and data quality","Report parameters, import coverage and excluded records. No data or project schema is modified.")
    text(c,38,H-96,"SM snapshot coverage",13,INK,True)
    coverage=[(k,v) for k,v in sorted(report["status_counts"].items())]
    coverage.extend([("Deployed/recovery conflicts excluded",report["conflicts"]),("Repeated active ID records excluded",report["duplicates"]),
                     ("DSR deployed, no SM status",report["missing_sm"]),("Legacy ZXPLR fallback",sm["fallback"])])
    table(c,38,H-108,[268,88],["Status / check","Records"],coverage[:13],height=17,font=8)
    text(c,430,H-96,"Configuration and rules",13,INK,True)
    y=H-116
    for s in [f"Built-in nominal caps: "+", ".join(f"{k} {cfg['caps'][k]}d" for k in TYPES),
            f'MASS fallback buffer: {cfg["mass_buffer"]:+}d; OBX2: {cfg["obx_buffer"]:+}d.',
            "Start epoch preferred. MASS: DSR deployment UTC first on fallback; otherwise SM deployment. Z700/OBX2: SM deployment. ZXPLR: Start UTC.",
            "MASS: RU + AU QR; other types: configured part ranges or recognised text.",
            "Part ranges: "+"; ".join(f"{k}: {v}" for k,v in cfg["ranges"].items()),
            f'Unmatched RU legacy ZXPLR fallback: {"enabled" if cfg["legacy_zxplr"] else "disabled"}.',
            "Remaining days = estimated expiry UTC minus snapshot UTC, fractional days. Future actual starts are unknown.",
            "No telemetry: endurance limits and adjustments are user-configured assumptions."]:
        wrap(c,430,y,s,365,9,12,MUTED,3);y-=40
    text(c,38,130,"Earliest / latest validated activation",11,INK,True)
    valid=[n for n in report["nodes"] if n["start"] and n["days"] is not None]
    if valid:
        earliest=min(valid,key=lambda n:n["start"]);latest=max(valid,key=lambda n:n["start"])
        for i,(label,n) in enumerate((("Earliest",earliest),("Latest",latest))):
            text(c,38,110-i*19,f'{label}: RL {n["line"]} / ST {n["station"]}  |  {n["kind"]}  |  {n["start"]}',9,INK,max_width=750)
    else: text(c,38,110,"No valid start timestamps.",9,MUTED)
    text(c,38,66,f'QC issues logged: {len(report["issues"]):,} (multiple issues per record possible).',9,MUTED)
    c.showPage();page+=1
    if cfg.get("models"):
        for start in range(0,len(cfg["models"]),4):
            frame(c,report,page,"Additional node model definitions","Custom masks take priority over built-in classification; multiple matching custom models are reported as unknown.")
            for i,m in enumerate(cfg["models"][start:start+4]):
                y=H-105-i*115
                text(c,38,y,f'{m["name"]} | {m["cap"]} days | {m["start_mode"]} | buffer {m["buffer"]:+}d',13,INK,True,max_width=760)
                wrap(c,38,y-20,"Part mask: "+(m["part_mask"] or "not required"),760,9,12,MUTED,2)
                wrap(c,38,y-47,"Remote Unit mask: "+(m["remote_mask"] or "not required"),760,9,12,MUTED,2)
                wrap(c,38,y-74,"AU QR mask: "+(m["au_mask"] or "not required"),760,9,12,MUTED,2)
            c.showPage();page+=1
    if report["issues"]:
        # The full exception list is available as a sortable table in HTML.
        for i in range(0,min(100,len(report["issues"])),20):
            frame(c,report,page,"Exceptions and input QC","Inspect these records before relying on the runtime estimates.")
            table(c,36,H-92,[68,68,170,461],["RL","Station","Node identifier","Issue"],
                [[r["line"],r["station"],r["node"],r["issue"]] for r in report["issues"][i:i+20]],height=20,font=9)
            text(c,38,49,f'PDF shows up to 100 issues; all {len(report["issues"]):,} issues are in HTML.',9,MUTED)
            c.showPage();page+=1
    if page-1!=c._battery_total:raise ValueError(f"Expected {c._battery_total} pages, generated {page-1}")
    c.save();stream.seek(0);return stream
