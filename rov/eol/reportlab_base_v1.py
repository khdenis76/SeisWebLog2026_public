"""SeisWebLog ReportLab EOL engine. Uses the existing DSR/BlackBox plots.

The Web endpoint supplies validated section keys, not client-controlled file paths.
This module also exposes render_document() for trusted server-generated sections.
"""
from __future__ import annotations

import logging
import math
import re
import sqlite3
import tempfile
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from xml.sax.saxutils import escape

import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4, LETTER, landscape
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import mm
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (
    BaseDocTemplate, Frame, PageTemplate, NextPageTemplate, PageBreak,
    Paragraph, Spacer, Image, LongTable, TableStyle, KeepTogether,
)
from reportlab.platypus.tableofcontents import TableOfContents

LOG = logging.getLogger(__name__)
NAVY = colors.HexColor("#0B4F6C")
TEAL = colors.HexColor("#187A91")
PALE = colors.HexColor("#E8F3F8")
GRAY = colors.HexColor("#536678")
MARGIN = 15 * mm
TOP = 20 * mm
BOTTOM = 17 * mm

TITLES = {
    "line_summary": "Line Summary", "project_map": "Project Map",
    "dsr_info_table": "DSR Information", "deployment_summary_statistic": "Deployment Summary Statistics",
    "deployment_primary_secondary": "Deployment Primary vs Secondary",
    "deployment_preplot": "Deployment vs Preplot",
    "deployment_single_node_map": "Deployment Single Node Maps",
    "deployment_water_depth": "Deployment Water Depth",
    "bbox_qc_gnss": "BlackBox GNSS QC", "bbox_qc_motion": "BlackBox Motion QC",
    "deployment_vs_bbox": "Deployment vs BlackBox",
    "source_summary": "Source Summary", "recovery_qc_package": "Recovery QC Package",
    "final_comparison": "Final Comparison", "comments": "Comments",
}
PARENTS = {
    "deployment": ["deployment_summary_statistic", "deployment_primary_secondary", "deployment_preplot",
                   "deployment_single_node_map", "deployment_water_depth"],
    "bbox_qc": ["bbox_qc_gnss", "bbox_qc_motion", "deployment_vs_bbox"],
    "source": ["source_summary"], "recovery": ["recovery_qc_package"],
}



# SWL_EOL_VESSELS_V5
def project_vessels_text(read_optional):
    """Current project's fleet display; use legacy list only as fallback."""
    def clean(v):
        if v is None or pd.isna(v):
            return ""
        return " ".join(str(v).split())

    def read_rows(table):
        # Fixed table names; read_optional uses the read-only SQLite connection.
        frame=read_optional("SELECT * FROM "+table)
        return [{str(k).casefold():v for k,v in row.items()}
                for row in frame.to_dict("records")]

    def name(row):
        return clean(row.get("vessel_name")) or clean(row.get("name"))

    def role(row):
        for key in ("purpose","vessel_purpose","vessel_type","role","description"):
            v=clean(row.get(key))
            if v:
                return v
        return ""

    current=read_rows("project_fleet")
    legacy=read_rows("project_vessels")
    old_roles={}
    for row in legacy:
        n,p=name(row),role(row)
        if n and p:
            old_roles[n.casefold()]=p
    current=[row for row in current if name(row)]
    selected=current if current else legacy
    grouped={}
    for row in selected:
        n=name(row)
        if not n:
            continue
        key=n.casefold()
        role_text=role(row) or old_roles.get(key,"")
        vessel=grouped.setdefault(key,{"name":n,"roles":{}})
        if role_text:
            vessel["roles"].setdefault(role_text.casefold(),role_text)
    if not grouped:
        return "No vessels configured"
    lines=[]
    for key in sorted(grouped):
        v=grouped[key]
        purposes=", ".join(v["roles"].values()) or "Purpose not specified"
        lines.append(v["name"]+" – "+purposes)
    return "\n".join(lines)


def text(value):
    if value is None or (not isinstance(value, (list, dict, tuple)) and pd.isna(value)):
        return "—"
    if isinstance(value, (float, np.floating)):
        return f"{value:.3f}".rstrip("0").rstrip(".") if math.isfinite(value) else "—"
    return str(value)


def esc(value):
    return escape(text(value)).replace("\n", "<br/>")


def _fonts():
    # DejaVu ships with Matplotlib, including on Windows. It supports Greek
    # sigma/delta, unicode dash and non-ASCII project/operator names.
    folder = Path(matplotlib.get_data_path()) / "fonts" / "ttf"
    for name, file in (("SWL-Regular", "DejaVuSans.ttf"), ("SWL-Bold", "DejaVuSans-Bold.ttf")):
        if name not in pdfmetrics.getRegisteredFontNames():
            pdfmetrics.registerFont(TTFont(name, str(folder / file)))
    pdfmetrics.registerFontFamily("SWL-Regular", normal="SWL-Regular", bold="SWL-Bold",
                                  italic="SWL-Regular", boldItalic="SWL-Bold")


def _styles():
    _fonts()
    return {
        "heading": ParagraphStyle("section", fontName="SWL-Bold", fontSize=17, leading=22,
                                  textColor=NAVY, spaceAfter=9, keepWithNext=True),
        "continued": ParagraphStyle("continued", fontName="SWL-Bold", fontSize=14, leading=18,
                                    textColor=NAVY, spaceAfter=8, keepWithNext=True),
        "body": ParagraphStyle("body", fontName="SWL-Regular", fontSize=9, leading=14,
                               textColor=GRAY, spaceAfter=7, splitLongWords=True),
        "cell": ParagraphStyle("cell", fontName="SWL-Regular", fontSize=7.4, leading=10.2,
                               textColor=colors.HexColor("#24394A"), splitLongWords=True),
        "th": ParagraphStyle("th", fontName="SWL-Bold", fontSize=7.4, leading=10.2,
                             textColor=colors.white, splitLongWords=True),
        "cover": ParagraphStyle("cover", fontName="SWL-Bold", fontSize=29, leading=36,
                                textColor=NAVY, spaceAfter=15),
        "sub": ParagraphStyle("sub", fontName="SWL-Regular", fontSize=12, leading=19,
                              textColor=GRAY, spaceAfter=12),
    }


class ReportDoc(BaseDocTemplate):
    def __init__(self, path, metadata, paper, styles):
        self.meta = metadata
        self.st = styles
        super().__init__(str(path), pagesize=paper, leftMargin=MARGIN, rightMargin=MARGIN,
                         topMargin=TOP, bottomMargin=BOTTOM, title=metadata["title"],
                         author=metadata.get("prepared_by", ""), allowSplitting=1)
        for name, dims in (("portrait", paper), ("landscape", landscape(paper))):
            w, h = dims
            frame = Frame(MARGIN, BOTTOM, w-2*MARGIN, h-TOP-BOTTOM,
                          leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)
            self.addPageTemplates(PageTemplate(id=name, frames=[frame], pagesize=dims,
                                               onPage=self.page_header))

    def page_header(self, c, doc):
        w, h = c._pagesize
        c.saveState()
        c.setFillColor(PALE)
        c.rect(0, h-13*mm, w, 13*mm, fill=1, stroke=0)
        c.setStrokeColor(TEAL)
        c.line(0, h-13*mm, w, h-13*mm)
        logo = self.meta.get("logo")
        if logo:
            try:
                ir = ImageReader(str(logo))
                iw, ih = ir.getSize()
                ratio = min(26*mm/iw, 9*mm/ih)
                c.drawImage(ir, MARGIN, h-11*mm, width=iw*ratio, height=ih*ratio, mask="auto")
            except Exception:
                LOG.warning("Cannot render TGS logo", exc_info=True)
        c.setFillColor(NAVY)
        c.setFont("SWL-Bold", 10)
        c.drawCentredString(w/2, h-8.7*mm, "End Of Line Report")
        c.drawRightString(w-MARGIN, h-8.7*mm, f"RL {self.meta['line']}")
        c.setStrokeColor(colors.HexColor("#C5D9E3"))
        c.line(MARGIN, 12*mm, w-MARGIN, 12*mm)
        project = self.meta.get("project", "")
        # Bound the footer text to avoid colliding with page number.
        while pdfmetrics.stringWidth(project, "SWL-Regular", 7.5) > w*0.66:
            project = project[:-4] + "…" if len(project)>5 else ""
        c.setFont("SWL-Regular", 7.5)
        c.setFillColor(GRAY)
        c.drawString(MARGIN, 7.6*mm, project)
        if self.meta.get("page_numbers", True):
            c.drawRightString(w-MARGIN, 7.6*mm, f"Page {doc.page}")
        c.restoreState()

    def afterFlowable(self, flowable):
        entry = getattr(flowable, "toc_entry", None)
        if entry:
            title, key = entry
            self.canv.bookmarkPage(key)
            self.canv.addOutlineEntry(title, key, level=0, closed=False)
            self.notify("TOCEntry", (0, escape(title), self.page, key))


def render_document(path, metadata, sections, *, page_size="A4", auto_orientation=True):
    """Render trusted section dicts; contents are rows, notes or locally generated images."""
    st = _styles()
    paper = LETTER if str(page_size).lower() == "letter" else A4
    doc = ReportDoc(path, metadata, paper, st)
    story = []
    orientation = "portrait"
    first = True

    def page(target="portrait"):
        nonlocal first, orientation
        if not first:
            story.extend([NextPageTemplate(target), PageBreak()])
        elif target != "portrait":
            # The first page is the cover (portrait) in the standard report.
            raise ValueError("A report must begin in portrait orientation.")
        orientation = target
        first = False

    def width_height():
        w,h = landscape(paper) if orientation=="landscape" else paper
        return w-2*MARGIN,h-TOP-BOTTOM

    page()
    story.extend([Spacer(1, 24*mm), Paragraph(esc(metadata["project"]), st["sub"]),
                  Paragraph("End of Line Report", st["cover"]),
                  Paragraph(f"Receiver line {esc(metadata['line'])}", st["sub"]),
                  Spacer(1, 12*mm)])
    cover_rows = [("Client", metadata.get("client")), ("Vessels", metadata.get("vessels")),
                  ("Prepared by", metadata.get("prepared_by")), ("Generated (UTC)", metadata.get("generated"))]
    for label, value in cover_rows:
        if value:
            story.append(Paragraph(f"<b>{escape(label)}</b>: {esc(value)}",st["body"]))
    page()
    story.append(Paragraph("Table of contents", st["heading"]))
    toc = TableOfContents()
    toc.levelStyles = [ParagraphStyle("TOC", fontName="SWL-Regular", fontSize=10, leading=19,
                                     textColor=NAVY)]
    story.append(toc)
    for index, section in enumerate(sections, 1):
        title = f"{index}. {section['title']}"
        target = section.get("orientation", "portrait") if auto_orientation else "portrait"
        if target not in ("portrait", "landscape"):
            target = "portrait"
        page(target)
        heading = Paragraph(esc(title), st["heading"])
        heading.toc_entry = (title, f"section-{index}")
        story.append(heading)
        for note in section.get("notes", []):
            story.append(Paragraph(esc(note), st["body"]))
        headers = section.get("headers") or []
        rows = section.get("rows") or []
        if headers:
            w, h = width_height()
            cols = len(headers)
            if cols == 2:
                widths = [w*.43, w*.57]
            elif cols == 6 and headers[0] in {"Metric (m)", "Comparison (m)"}:
                widths = [w*.34] + [w*.132]*5
            elif cols == 9 and headers[0] == "Station":
                widths = [w*x for x in (.067,.105,.075,.175,.105,.12,.10,.075,.178)]
            else:
                widths = [w/cols]*cols
            data = [[Paragraph(esc(v), st["th"]) for v in headers]]
            for row in rows:
                values = list(row)[:cols]
                values += [""]*(cols-len(values))
                data.append([Paragraph(esc(v), st["cell"]) for v in values])
            if not rows:
                data.append([Paragraph("No data available", st["cell"])] +
                            [Paragraph("", st["cell"])]*(cols-1))
            tab = LongTable(data, colWidths=widths, repeatRows=1, hAlign="LEFT", splitByRow=1)
            tab.setStyle(TableStyle([
                ("BACKGROUND",(0,0),(-1,0),NAVY),
                ("ROWBACKGROUNDS",(0,1),(-1,-1),[colors.white, colors.HexColor("#F2F7FA")]),
                ("VALIGN",(0,0),(-1,-1),"TOP"), ("GRID",(0,0),(-1,-1),.35,colors.HexColor("#D3E0E8")),
                ("LEFTPADDING",(0,0),(-1,-1),5),("RIGHTPADDING",(0,0),(-1,-1),5),
                ("TOPPADDING",(0,0),(-1,-1),4),("BOTTOMPADDING",(0,0),(-1,-1),4),
            ]))
            story.append(tab)
        for j, raw in enumerate(section.get("images") or []):
            p = Path(raw)
            if not p.is_file():
                story.append(Paragraph(f"Chart unavailable: {esc(p.name)}", st["body"]))
                continue
            # Image-only sections start with a dedicated page; further plots get
            # their own page. Tables and notes never consume chart fitting space.
            inline = j==0 and bool(headers) and len(rows)<=5 and len(section.get("notes",[]))<=2
            if not inline and (j or headers or section.get("notes")):
                page(target)
                story.append(Paragraph(esc(f"{title} ({j+1}/{len(section['images'])})"), st["continued"]))
            iw,ih = ImageReader(str(p)).getSize()
            w,h = width_height()
            budget = (h*.48 if inline else h-48)
            scale = min(w/iw, budget/ih)
            if inline: story.append(Spacer(1,8*mm))
            story.append(Image(str(p), width=iw*scale, height=ih*scale, hAlign="CENTER"))
        if not headers and not section.get("notes") and not section.get("images"):
            story.append(Paragraph("No data available for this section.", st["body"]))
    doc.multiBuild(story)


def numeric(df, col):
    if col not in df:
        return pd.Series(np.nan,index=df.index,dtype=float)
    return pd.to_numeric(df[col], errors="coerce").replace([np.inf,-np.inf],np.nan)


def pair(df, x, y):
    a,b=numeric(df,x),numeric(df,y)
    ok=a.notna() & b.notna() & (a!=0) & (b!=0)
    return a.where(ok),b.where(ok)


def offsets(df, start, end):
    e1,n1=pair(df,*start); e2,n2=pair(df,*end)
    de,dn=e2-e1,n2-n1
    return de,dn,np.hypot(de,dn)


def stats(series):
    values = pd.to_numeric(series,errors="coerce").dropna()
    if values.empty: return [0,"—","—","—","—"]
    return [len(values),values.mean(),values.median(),values.quantile(.95),values.max()]


def times(df, col):
    if col not in df: return pd.Series(pd.NaT,index=df.index,dtype="datetime64[ns, UTC]")
    raw=df[col].astype("string").str.strip()
    dayfirst=raw.str.match(r"^\d{1,2}[/\-]\d{1,2}[/\-]\d{4}",na=False)
    out=pd.Series(pd.NaT,index=df.index,dtype="datetime64[ns, UTC]")
    for mask,flag in ((dayfirst,True),(~dayfirst,False)):
        if mask.any():
            out.loc[mask]=pd.to_datetime(raw.loc[mask],format="mixed",dayfirst=flag,utc=True,errors="coerce")
    return out


class EOLReportLabGenerator:
    def __init__(self, db_path, request_user=None, options=None):
        self.db_path=Path(db_path)
        self.options=options or {}
        self.run_dir=Path(self.options["reports_dir"])/"EOL_ReportLab"/(
            datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")+"_"+uuid.uuid4().hex[:8])
        self.run_dir.mkdir(parents=True,exist_ok=False)
        self.request_user=request_user

    def read(self, sql, params=()):
        # sqlite connection read-only: report generation must not alter production data.
        from contextlib import closing
        with closing(sqlite3.connect(self.db_path.resolve().as_uri()+"?mode=ro",uri=True)) as conn:
            return pd.read_sql_query(sql,conn,params=params)

    def optional(self, sql, params=()):
        try: return self.read(sql,params)
        except (sqlite3.Error,pd.errors.DatabaseError) as e:
            if "no such table" in str(e).lower(): return pd.DataFrame()
            raise

    def metadata(self,line):
        main=self.optional("SELECT * FROM project_main WHERE id=1")
        m=main.iloc[0].to_dict() if not main.empty else {}
        logo=None
        if self.options.get("include_tgs_logo",True):
            try:
                from django.contrib.staticfiles import finders
                logo=finders.find("baseproject/images/2024_TGS_logo_blue.png")
            except Exception: pass
        return dict(title=f"EOL Report - Line {line}",line=line,
                    project=self.options.get("project_name") or m.get("name") or "Project",
                    client=self.options.get("client_name") or m.get("client") or "",
                    vessel=self.options.get("vessel_name") or "",
                    vessels=project_vessels_text(self.optional),
                    prepared_by=self.options.get("prepared_by") or "",
                    generated=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
                    logo=logo,page_numbers=self.options.get("include_page_numbers",True))

    def selected(self):
        items=self.options.get("sections") or []
        picked={x for x in items if isinstance(x,str)}
        for key,children in PARENTS.items():
            if key in picked and not picked.intersection(children):
                picked.update(children)
        return [k for k in TITLES if k in picked]

    def build_zip_for_lines(self,lines):
        files=[self.build_line_report(line) for line in lines]
        out=self.run_dir/"EOL_Reports.zip"
        with zipfile.ZipFile(out,"w",zipfile.ZIP_DEFLATED) as z:
            for f in files: z.write(f,Path(f).name)
        return str(out)

    def build_line_report(self,line):
        line=str(line).strip()
        if not re.fullmatch(r"-?\d+",line):
            raise ValueError("Receiver line must be an integer")
        chosen=self.selected()
        if not chosen: raise ValueError("No report sections selected")
        df=self.read("SELECT * FROM DSR WHERE Line=? ORDER BY Station",(int(line),))
        # Coordinates are filtered per pair; raw data remain unchanged in SQLite.
        data=df.copy()
        for x,y in (("PreplotEasting","PreplotNorthing"),("PrimaryEasting","PrimaryNorthing"),
                    ("SecondaryEasting","SecondaryNorthing"),("PrimaryEasting1","PrimaryNorthing1"),
                    ("SecondaryEasting1","SecondaryNorthing1")):
            data[x],data[y]=pair(data,x,y)
        metadata=self.metadata(line)
        out=self.run_dir/f"EOL_Line_{line}.pdf"
        with tempfile.TemporaryDirectory(prefix="plots_",dir=self.run_dir) as temp:
            sections=self.build_content(line,data,chosen,Path(temp))
            partial=Path(temp)/"result.pdf"
            render_document(partial,metadata,sections,page_size=self.options.get("page_size","A4"),
                            auto_orientation=self.options.get("auto_orientation",True))
            partial.replace(out)
        return str(out)

    def build_content(self,line,df,chosen,folder):
        from rov.reports.dsr_line_graphics_matplotlib import DSRLineGraphicsMatplotlib
        g=DSRLineGraphicsMatplotlib(str(self.db_path))
        station=numeric(df,"Station")
        dep=times(df,"TimeStamp"); rec=times(df,"TimeStamp1")
        pp=("PreplotEasting","PreplotNorthing")
        pri=("PrimaryEasting","PrimaryNorthing")
        sec=("SecondaryEasting","SecondaryNorthing")
        recovery=("PrimaryEasting1","PrimaryNorthing1")
        dx,dy,rad=offsets(df,pp,pri); sx,sy,srad=offsets(df,pri,sec)
        _,_,rrad=offsets(df,pp,recovery); _,_,shift=offsets(df,pri,recovery)
        planned=self.optional("SELECT * FROM RPPreplot WHERE Line=?",(int(line),))
        planned_count=planned["Point"].nunique() if "Point" in planned else None
        depcount=station[dep.notna()].nunique(); reccount=station[rec.notna()].nunique()
        processed=self.optional("SELECT Point,REC_X,REC_Y FROM REC_DB WHERE Line=?",(int(line),))
        fx,fy=pair(processed,"REC_X","REC_Y")
        proc_count=processed.loc[fx.notna()&fy.notna(),"Point"].nunique() if "Point" in processed else 0
        def pct(n): return f"{100*n/planned_count:.1f}%" if planned_count else "—"
        def timing(t): return [t.min(),t.max(),(t.max()-t.min()).total_seconds()/3600] if t.notna().any() else ["—"]*3
        def rovs(field,mask): return ", ".join(map(str,df.loc[mask,field].dropna().unique())) if field in df else ""
        groups=None; bb_error=None
        def get_groups():
            nonlocal groups,bb_error
            if groups is not None:return groups
            groups=[]
            try:
                if self.read("SELECT name FROM sqlite_master WHERE type='table' AND name='BlackBox'").empty:
                    return groups
                # Load only days with node activity. Prefix ranges work with
                # the existing timestamp index and both ISO and DD/MM/YYYY.
                event=pd.concat([dep,rec]).dropna()
                days=set(event.dt.floor("D").tolist())
                days.update((event-pd.Timedelta(minutes=10)).dt.floor("D").tolist())
                days.update((event+pd.Timedelta(minutes=10)).dt.floor("D").tolist())
                prefixes=sorted({d.strftime(fmt) for d in days for fmt in ("%Y-%m-%d","%d/%m/%Y","%d-%m-%Y")})
                if not prefixes:return groups
                frames=[]
                for i in range(0,len(prefixes),75):
                    pprefix=prefixes[i:i+75]
                    where=" OR ".join("bb.TimeStamp >= ? AND bb.TimeStamp < ?" for _ in pprefix)
                    args=[x for prefix in pprefix for x in (prefix,prefix+"~")]
                    frames.append(self.read("SELECT bb.*, bf.Config_FK AS SWL_Config_FK, "
                         "cfg.Vessel_name, cfg.rov1_name, cfg.rov2_name, cfg.gnss1_name, cfg.gnss2_name "
                         "FROM BlackBox bb LEFT JOIN BlackBox_Files bf ON bf.ID=bb.File_FK "
                         "LEFT JOIN BBox_Configs_List cfg ON cfg.ID=bf.Config_FK WHERE "+where,args))
                if not frames:return groups
                bb=pd.concat(frames,ignore_index=True)
                bb["T"]=times(bb,"TimeStamp").dt.tz_localize(None)
                bb=bb.dropna(subset=["T"]).sort_values("T")
                d=df.copy()
                d["TimeStamp"]=dep.dt.tz_localize(None)
                d["TimeStamp1"]=rec.dt.tz_localize(None)
                for cfgid,part in bb.groupby("SWL_Config_FK",dropna=False):
                    if part.empty:continue
                    cfg=part.iloc[0].to_dict()
                    lo,hi=part["T"].min()-pd.Timedelta(seconds=2),part["T"].max()+pd.Timedelta(seconds=2)
                    available_days=set(part["T"].dt.floor("D"))
                    active=(d["TimeStamp"].between(lo,hi)&d["TimeStamp"].dt.floor("D").isin(available_days)) | (d["TimeStamp1"].between(lo,hi)&d["TimeStamp1"].dt.floor("D").isin(available_days))
                    subset=d.loc[active].copy()
                    if subset.empty:continue
                    for key in ("Vessel_name","rov1_name","rov2_name","gnss1_name","gnss2_name"):
                        if pd.isna(cfg.get(key)):cfg[key]=None
                    c=g._prepare_bbox_common_dataset(part,subset,cfg)
                    groups.append((cfgid,c,part))
            except Exception as e:
                LOG.warning("BlackBox data unavailable for line %s",line,exc_info=True)
                bb_error=str(e)
            return groups
        def deployment_blackbox(gs):
            rows=[]
            candidates=[]
            if "ROV" not in df:return pd.DataFrame()
            for cid,c,raw in gs:
                if pd.isna(cid):continue
                for slot in (1,2):
                    label=c.get(f"rov{slot}_label")
                    actual=c.get("cfg_row",{}).get(f"rov{slot}_name")
                    if not actual or not label:continue
                    selected=df["ROV"].fillna("").astype(str).str.strip().str.casefold()==str(actual).strip().casefold()
                    keys=["ROV"+str(slot)+"_"+suffix for suffix in ("INS_Easting","INS_Northing","USBL_Easting","USBL_Northing")]
                    left=pd.DataFrame({"row":df.index,"T":dep.dt.tz_localize(None),"station":station,
                        "de":df["PrimaryEasting"],"dn":df["PrimaryNorthing"],
                        "se":df["SecondaryEasting"],"sn":df["SecondaryNorthing"]})
                    left=left.loc[selected].dropna(subset=["T"]).sort_values("T")
                    if left.empty:continue
                    right=pd.DataFrame({"BT":raw["T"]})
                    right["be"],right["bn"]=pair(raw,keys[0],keys[1])
                    right["ue"],right["un"]=pair(raw,keys[2],keys[3])
                    right=right.dropna(subset=["BT"]).sort_values("BT")
                    right=right.loc[~right["BT"].duplicated(keep=False)]
                    if right.empty:continue
                    matched=pd.merge_asof(left,right,left_on="T",right_on="BT",direction="nearest",
                                          tolerance=pd.Timedelta(seconds=2)).dropna(subset=["BT"])
                    if matched.empty:continue
                    matched["gap"]=(matched["T"]-matched["BT"]).abs().dt.total_seconds()
                    matched["primary"]=np.hypot(matched["de"]-matched["be"],matched["dn"]-matched["bn"])
                    matched["secondary"]=np.hypot(matched["se"]-matched["ue"],matched["sn"]-matched["un"])
                    candidates.append(matched)
            if not candidates:return pd.DataFrame()
            allm=pd.concat(candidates,ignore_index=True)
            nearest=allm.groupby("row")["gap"].transform("min")
            allm=allm.loc[allm["gap"]==nearest]
            return allm.loc[~allm["row"].duplicated(keep=False)].set_index("row")
        def image_call(fn,*args,**kw):
            _,path=fn(*args,**kw,save_dir=str(folder),close=True,dpi=180,is_show=False)
            return [path]
        def table(title,headers,rows,orientation="portrait",notes=None):
            return dict(title=title,headers=headers,rows=rows,orientation=orientation,notes=notes or [])
        def images(title,paths,orientation="landscape",notes=None):
            return dict(title=title,images=paths,orientation=orientation,notes=notes or ([] if paths else ["No data available."]))
        def localplot(key,series,ylabel):
            fig,ax=plt.subplots(figsize=(11,5.3),layout="constrained")
            try:
                plotted=False
                for label,values in series:
                    if values.notna().any():
                        ax.plot(station,values,marker=".",linewidth=.9,label=label); plotted=True
                if not plotted:return []
                ax.set(xlabel="Station",ylabel=ylabel,title=f"Line {line}")
                ax.grid(alpha=.25);ax.legend()
                path=folder/f"{key}.png";fig.savefig(path,dpi=180);return [str(path)]
            finally:plt.close(fig)
        results=[]
        for key in chosen:
            title=TITLES[key]
            try:
                if key=="line_summary":
                    d0,d1,dh=timing(dep);r0,r1,rh=timing(rec)
                    rows=[("Receiver line",line),("Planned unique stations",planned_count),
                          ("Unique DSR stations",station.nunique()),("DSR records",len(df)),
                          ("Deployed stations (timestamp present)",depcount),("Deployment progress",pct(depcount)),
                          ("Recovered stations (timestamp present)",reccount),("Recovery progress",pct(reccount)),
                          ("First-break stations with valid XY",proc_count if not processed.empty else "—"),
                          ("Deployment ROVs",rovs("ROV",dep.notna())),("Recovery ROVs",rovs("ROV1",rec.notna())),
                          ("First / last deployment (UTC)",f"{text(d0)} / {text(d1)}"),("Deployment duration (h)",dh),
                          ("First / last recovery (UTC)",f"{text(r0)} / {text(r1)}"),("Recovery duration (h)",rh)]
                    result=table(title,["Item","Value"],rows,notes=["Station counts are unique within the receiver line. Timestamp-present counts exclude invalid timestamps; they are not a positioning QC pass count."])
                elif key=="dsr_info_table":
                    cols=["Station","Node","ROV","TimeStamp","PrimaryEasting","PrimaryNorthing","PrimaryElevation","ROV1","TimeStamp1"]
                    display=df.reindex(columns=cols).copy()
                    display["TimeStamp"]=dep.map(lambda t: t.isoformat(sep=" ").replace("+00:00","") if pd.notna(t) else "")
                    display["TimeStamp1"]=rec.map(lambda t: t.isoformat(sep=" ").replace("+00:00","") if pd.notna(t) else "")
                    result=table(title,["Station","Node","Deploy ROV","Deploy time (UTC)","Easting (m)","Northing (m)","Elevation (m)","Rec ROV","Rec time (UTC)"],
                                 display.itertuples(index=False,name=None),"landscape")
                    result["rows"]=list(result["rows"])
                elif key=="project_map":
                    rp=self.optional("SELECT Line,Point,X,Y FROM RPPreplot WHERE X IS NOT NULL AND Y IS NOT NULL")
                    if rp.empty: result=images(title,[],notes=["Receiver preplot not available."])
                    else:
                        rp["X"],rp["Y"]=pair(rp,"X","Y");rp=rp.dropna(subset=["X","Y"])
                        result=images(title,image_call(g.plot_project_map,rp,dsr_df=df,selected_line=int(line),
                                                      show_all_dsr=False,show_shapes=False,show_layers=False,
                                                      orientation="landscape",file_name="project_map.png"))
                elif key=="deployment_summary_statistic":
                    result=table(title,["Metric (m)","N","Mean","Median","P95","Max"],
                                 [["Primary vs preplot radial",*stats(rad)],["Primary vs secondary radial",*stats(srad)]],
                                 notes=["Statistics use finite, non-zero coordinate pairs, not rounded database ranges."])
                elif key=="deployment_primary_secondary":
                    obj=df.copy();obj["dX_primary"]=dx;obj["dY_primary"]=dy
                    obj["dX_secondary"],obj["dY_secondary"],_=offsets(df,pp,sec)
                    paths=image_call(g.dxdy_primary_secondary_with_hists,obj,title=f"Line {line}: primary and secondary vs preplot",
                                     file_name="primary_secondary.png") if rad.notna().any() else []
                    result=images(title,paths,"portrait")
                elif key=="deployment_preplot":
                    result=images(title,image_call(g.deployment_offsets_vs_preplot,df,line=line,file_name="deployment_preplot.png") if rad.notna().any() else [])
                elif key=="deployment_water_depth":
                    if numeric(df,"PrimaryElevation").notna().any() and numeric(df,"SecondaryElevation").notna().any():
                        result=images(title,image_call(g.two_series_vs_station_with_diff_bar,df,
                          series1_col="PrimaryElevation",series2_col="SecondaryElevation",
                          series1_label="Primary elevation",series2_label="Secondary elevation",
                          title=f"Line {line}: measured elevations",y_label="Elevation (m)",
                          diff_y_label="Primary − secondary (m)",file_name="water_depth.png"))
                    else: result=images(title,[])
                elif key in {"bbox_qc_gnss","bbox_qc_motion","deployment_single_node_map","deployment_vs_bbox"}:
                    gs=get_groups()
                    if not gs:
                        result=images(title,[],notes=["No BlackBox data available for this line."+(f" ({bb_error})" if bb_error else "")])
                    elif key=="deployment_vs_bbox":
                        match=deployment_blackbox(gs)
                        if match.empty:
                            result=images(title,[],notes=["No unambiguous ROV-name and time matches within 2 seconds of the DSR deployment fixes."])
                        else:
                            ap=match["primary"].reindex(df.index);as_=match["secondary"].reindex(df.index)
                            result=table(title,["Comparison (m)","N","Mean","Median","P95","Max"],
                              [["DSR primary vs BB INS radial",*stats(ap)],["DSR secondary vs BB USBL radial",*stats(as_)]],
                              notes=["Nearest sample within ±2 s UTC, matched by configured ROV name. Ambiguous time matches, zero and empty coordinate pairs excluded.",
                                     f"Matched DSR records: {len(match)} of {int(dep.notna().sum())}; separate valid-pair counts shown below."])
                            result["images"]=localplot(key,[("Primary / INS",ap),("Secondary / USBL",as_)],"Radial offset (m)")
                    else:
                        paths=[]
                        for k,(cid,c,raw) in enumerate(gs,1):
                            prefix=f"{key}_config_{k}"
                            if key=="deployment_single_node_map":
                                p=g.plot_whole_line_node_pages_fast(int(line),str(folder/prefix),common=c,
                                                                  dpi=160,page_size=self.options.get("page_size","A4"))
                            else:
                                fn=g.plot_bbox_gnss_qc_for_line_paged if key=="bbox_qc_gnss" else g.plot_bbox_motion_qc_for_line_paged_combined
                                p=fn(int(line),common=c,hours_per_page=self.options.get("bbox_hours_per_page",24),
                                     save_dir=str(folder),file_prefix=prefix,dpi=160,use_multiprocess=False)
                            paths.extend(p)
                        result=images(title,paths,"portrait" if key=="deployment_single_node_map" else "landscape")
                elif key=="source_summary":
                    t=self.optional("SELECT FirstSL,LastSL,LNum,Tier FROM project_template WHERE RLine=? ORDER BY Tier,FirstSL",(int(line),))
                    result=table(title,["First source line","Last source line","Planned source lines","Tier"],t.values.tolist(),
                                 notes=["Planned receiver/source associations from Project Template. Source completion and shot QC are not calculated in this pilot."])
                elif key=="recovery_qc_package":
                    result=table(title,["Metric (m)","N","Mean","Median","P95","Max"],
                                 [["Recovery vs preplot radial",*stats(rrad)],["Recovery vs deployment radial",*stats(shift)]],
                                 notes=["Recovery ROV: "+(rovs("ROV1",rec.notna()) or "not available")])
                    result["images"]=localplot(key,[("Recovery vs preplot",rrad),("Recovery vs deployment",shift)],"Radial offset (m)")
                elif key=="final_comparison":
                    # Match first breaks only where there is a unique REC_DB
                    # solution for a station; ambiguous duplicates are excluded.
                    fb=pd.Series(np.nan,index=df.index,dtype=float)
                    if not processed.empty and "Point" in processed:
                        good=processed.loc[~processed["Point"].duplicated(keep=False)].copy()
                        good["REC_X"],good["REC_Y"]=pair(good,"REC_X","REC_Y")
                        lookup=good.set_index("Point")
                        temp=df.copy()
                        temp["FB_X"]=station.map(lookup["REC_X"]);temp["FB_Y"]=station.map(lookup["REC_Y"])
                        _,_,fb=offsets(temp,pp,("FB_X","FB_Y"))
                    result=table(title,["Comparison (m)","N","Mean","Median","P95","Max"],
                                 [["Deployment vs preplot",*stats(rad)],["Recovery vs preplot",*stats(rrad)],
                                  ["Recovery vs deployment",*stats(shift)],["First break vs preplot",*stats(fb)]],
                                 notes=["First break joined by line/station only when REC_DB has one record for that station. Duplicate solutions are excluded."])
                    result["images"]=localplot(key,[("Deploy vs preplot",rad),("Recover vs preplot",rrad),("First break vs preplot",fb)],"Radial offset (m)")
                elif key=="comments": result=dict(title=title,notes=[self.options.get("comments_text") or "No comments provided."])
                else: result=dict(title=title,notes=["Section unavailable."])
            except Exception as e:
                LOG.exception("EOL ReportLab section %s failed for line %s",key,line)
                result=dict(title=title,notes=[f"Section generation failed: {type(e).__name__}: {e}"])
            results.append(result)
        return results
