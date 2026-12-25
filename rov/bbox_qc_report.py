"""Standalone selected-file BlackBox QC. Reads a consistent SQLite snapshot.
Statistics use all valid timestamped rows; charts retain extrema in time bins.
No project database or input files are modified.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html import escape
from io import BytesIO
import json
import math
from pathlib import Path
import re
import sqlite3
from tempfile import SpooledTemporaryFile
from zipfile import ZipFile, ZIP_DEFLATED

import numpy as np
import pandas as pd

SECTIONS = {
    "gnss": "GNSS positioning and quality",
    "rov": "ROV INS / USBL positioning",
    "depth": "ROV depth and sensor comparison",
    "motion": "Vessel / ROV motion and MRU",
}
COLORS = ["#174F8A", "#D06B28", "#25856D", "#8863A5", "#C34364", "#577589"]
MAX_FILES = 100

class ReportError(ValueError):
    pass

def options(payload):
    ids = payload.get("ids")
    if not isinstance(ids, list) or not ids or len(ids)>MAX_FILES or any(type(i) is not int or not 0<i<2**63 for i in ids):
        raise ReportError(f"Select 1–{MAX_FILES} valid Black Box files.")
    ids = list(dict.fromkeys(ids))
    mode = payload.get("mode", "combined")
    fmt = payload.get("format", "html")
    if mode not in ("combined", "individual") or fmt not in ("html","pdf","both"):
        raise ReportError("Invalid report mode or format.")
    sections = payload.get("sections", list(SECTIONS))
    if not isinstance(sections,list) or any(not isinstance(s,str) or s not in SECTIONS for s in sections):
        raise ReportError("Invalid report sections.")
    sections = list(dict.fromkeys(sections))
    if not sections: raise ReportError("Select at least one QC section.")
    convention = payload.get("depth_convention","elevation")
    enabled = payload.get("depth_filter",True)
    if convention not in ("elevation","positive_depth") or type(enabled) is not bool:
        raise ReportError("Invalid depth settings.")
    def num(key, default, lo, hi):
        try: val=float(payload.get(key,default))
        except (ValueError,TypeError): raise ReportError(f"Invalid {key}.") from None
        if not math.isfinite(val) or not lo<=val<=hi: raise ReportError(f"Invalid {key}: allowed {lo}–{hi}.")
        return val
    return ids,mode,fmt,dict(sections=sections,convention=convention,
                            minimum=num("minimum_depth",20,0.01,12000) if enabled else None,
                            gap=num("gap_seconds",2,0.01,86400),
                            radial=num("radial_limit",3,0.01,100000))

def utc_times(values):
    # Canonicalise day/month/year before mixed ISO parsing; no US-date guessing.
    text=values.astype("string").str.strip().str.replace(
        r"^(\d{1,2})[/-](\d{1,2})[/-](\d{4})(?=\s|T|$)",
        lambda m:f"{m[3]}-{int(m[2]):02d}-{int(m[1]):02d}", regex=True)
    try:
        t=pd.to_datetime(text,format="mixed",errors="coerce",utc=True)
        if t.notna().any() or not text.notna().any(): return t
    except (TypeError,ValueError): pass
    return pd.to_datetime(text.map(lambda x:pd.to_datetime(x,errors="coerce",utc=True)),errors="coerce",utc=True)

def stamp(ms):
    if ms is None: return "—"
    return pd.Timestamp(ms,unit="ms",tz="UTC").isoformat(timespec="milliseconds").replace("+00:00","Z")

def fmt(v,precision=2):
    if v is None: return "—"
    if isinstance(v,(float,np.floating)): return f"{v:,.{precision}f}"
    if isinstance(v,(int,np.integer)): return f"{v:,}"
    return str(v)

def slug(s):
    return re.sub(r"[^A-Za-z0-9_-]+","_",str(s)).strip("_")[:85] or "BlackBox"

def colnames(conn,table):
    return {r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')}

def expected_fields():
    out=["TimeStamp","VesselEasting","VesselNorthing","VesselElevation","VesselHDG","VesselSOG","VesselCOG","Barometer","Crane_Depth","Crane_Easting","Crane_Northing"]
    for n in (1,2):
        out += [f"GNSS{n}_{k}" for k in ("Easting","Northing","Elevation","NOS","DiffAge","FixQuality","HDOP","PDOP","VDOP")]
        out += [f"ROV{n}_{k}" for k in ("INS_Easting","INS_Northing","USBL_Easting","USBL_Northing","Depth","Depth1","Depth2","TMS_Depth","HDG","SOG","COG","PITCH","ROLL","TMS_Easting","TMS_Northing","INS_Depth","USBL_Depth")]
    out += [f"Vessel_MRU{n}_{k}" for n in (1,2,3) for k in ("HDG","PITCH","ROLL")]
    return out

@dataclass
class Trace:
    file_id: int
    label: str
    t: np.ndarray
    y: np.ndarray

@dataclass
class Panel:
    title: str
    unit: str
    reference: float | None = None
    down: bool = False
    traces: list = field(default_factory=list)
    stats: list = field(default_factory=list)

@dataclass
class Group:
    name: str
    config: dict
    files: list = field(default_factory=list)
    panels: dict = field(default_factory=dict)
    filters: list = field(default_factory=list)
    pairs: dict = field(default_factory=dict)

PAIR_HEADER=["File ID","Pairs","Mean ΔE (m)","Mean ΔN (m)","STD ΔE","STD ΔN","2D RMS (m)","P95 range (m)","Max range (m)","95% SMA (m)","95% SMI (m)","> ref N","> ref %"]

@dataclass
class PairFile:
    file_id:int
    t:np.ndarray
    first:np.ndarray
    second:np.ndarray
    de:np.ndarray
    dn:np.ndarray
    ellipse:np.ndarray
    mean:np.ndarray
    hist:tuple
    ecdf:tuple
    row:list

@dataclass
class Pair:
    title:str
    first_name:str
    second_name:str
    reference:float|None
    files:list=field(default_factory=list)

def joint_indices(c,limit):
    n=len(c)
    if n<=limit:return np.arange(n)
    # Jointly retain actual sample rows, extrema of each coordinate and the
    # difference vector/range, plus uniformly spaced context points.
    measures=np.column_stack((c,c[:,0]-c[:,2],c[:,1]-c[:,3],np.hypot(c[:,0]-c[:,2],c[:,1]-c[:,3])))
    step=max(1,int(math.ceil(n/max(1,limit//(2*measures.shape[1]+1)))))
    ix=[0,n-1]
    for start in range(0,n,step):
        block=measures[start:start+step]
        ix.extend((start+block.argmin(axis=0)).tolist())
        ix.extend((start+block.argmax(axis=0)).tolist())
        ix.append(start)
    return np.unique(ix)

def record_pair(g,key,title,first_name,second_name,fid,t,c,keep,limit,reference=None):
    p=g.pairs.setdefault(key,Pair(title,first_name,second_name,reference))
    c=c[keep];t=t[keep];n=len(t)
    if not n:
        p.files.append(PairFile(fid,t,c[:,:2],c[:,2:],np.array([]),np.array([]),np.empty((0,2)),np.array([np.nan,np.nan]),(np.array([]),np.array([])),(np.array([]),np.array([])),[fid,0]+[None]*11))
        return
    diff=c[:,:2]-c[:,2:]
    de,dn=diff.T;rad=np.hypot(de,dn);mean=diff.mean(axis=0)
    sma=smi=None; ellipse=np.empty((0,2))
    if n>=3:
        covariance=np.cov(diff,rowvar=False,ddof=1)
        eigen,vec=np.linalg.eigh(covariance);axes=np.sqrt(np.maximum(eigen,0)*5.991464547)
        smi,sma=float(axes[0]),float(axes[1])
        theta=np.linspace(0,2*np.pi,100)
        ellipse=mean+(vec@np.diag(axes)@np.vstack([np.cos(theta),np.sin(theta)])).T
    count=int((rad>reference).sum()) if reference is not None else None
    row=[fid,n,float(mean[0]),float(mean[1]),float(np.std(de)),float(np.std(dn)),float(np.sqrt(np.mean(rad**2))),float(np.percentile(rad,95)),float(rad.max()),sma,smi,count,100*count/n if count is not None else None]
    # Exact full-sample histogram (count converted to percent in rendering);
    # empirical CDF sampled by rank for display; P95 in table is exact.
    hist,edges=np.histogram(rad,bins=40,range=(0,max(float(rad.max()),.01)))
    ranks=np.unique(np.linspace(0,n-1,min(600,n),dtype=int));ordered=np.sort(rad)
    ecdf=(ordered[ranks],(ranks+1)*100/n)
    ix=joint_indices(c,limit)
    p.files.append(PairFile(fid,t[ix],c[ix,:2],c[ix,2:],de[ix],dn[ix],ellipse,mean,(edges,hist*100/n),ecdf,row))

def inventory(conn,ids):
    if not {"ID","FileName","Config_FK"}<=colnames(conn,"BlackBox_Files"):
        raise ReportError("BlackBox_Files schema is missing required columns.")
    args=",".join("?" for _ in ids)
    rows=conn.execute(f"SELECT ID,FileName,Config_FK FROM BlackBox_Files WHERE ID IN ({args})",ids).fetchall()
    found={r["ID"]:dict(r) for r in rows}
    if len(found)!=len(ids): raise ReportError("One or more selected files no longer exist. Refresh the file list.")
    configs={}
    if "ID" in colnames(conn,"BBox_Configs_List"):
        configs={r["ID"]:dict(r) for r in conn.execute("SELECT * FROM BBox_Configs_List")}
    groups={}
    for i in ids:
        f=found[i]; c=configs.get(f["Config_FK"])
        # Unidentified configs: never assume the same equipment.
        key=("cfg",f["Config_FK"]) if c else ("file",i)
        if key not in groups:
            c=c or {}
            name=f"{c.get('Vessel_name') or 'Unknown vessel'} / {c.get('Name') or 'Unknown configuration'}"
            name+=f" (config {f['Config_FK']})" if c else f" (file {i})"
            groups[key]=Group(name,c)
        groups[key].files.append(f)
    return list(groups.values())

def decimate(t,y,limit):
    """Preserve min/max per contiguous time-ordered bucket and endpoint samples."""
    n=len(y)
    if n<=limit: return t,y
    buckets=max(1,(limit-2)//2)
    # Equal-count bins, not equal-time interpolation; empty times are never filled.
    width=int(math.ceil(n/buckets))
    whole=n//width
    matrix=y[:whole*width].reshape(whole,width)
    base=np.arange(whole)*width
    ix=np.r_[0,base+matrix.argmin(axis=1),base+matrix.argmax(axis=1),n-1]
    if whole*width<n:
        last=y[whole*width:]
        ix=np.r_[ix,whole*width+last.argmin(),whole*width+last.argmax()]
    ix=np.unique(ix)
    return t[ix],y[ix]

def statistics(v,limit):
    if not len(v): return [0,None,None,None,None,None,None,None,None,None]
    return [len(v),float(v.min()),float(v.max()),float(v.mean()),float(v.std()),
            float(np.sqrt(np.mean(v*v))),float(np.percentile(np.abs(v),95)),
            float(np.max(np.abs(v))), int(np.sum(np.abs(v)>limit)) if limit is not None else None,
            float(100*np.mean(np.abs(v)>limit)) if limit is not None else None]

def analyse_file(conn,g,f,opts,available):
    fields=[k for k in expected_fields() if k in available]
    sql="SELECT "+",".join(f'"{k}"' for k in fields)+" FROM BlackBox WHERE File_FK=?"
    raw=pd.read_sql_query(sql,conn,params=(f["ID"],))
    n=len(raw); times=utc_times(raw["TimeStamp"]); ok=times.notna().to_numpy()
    # Convert datetime to float milliseconds for Bokeh and Matplotlib.
    t=times[ok].astype("datetime64[ns, UTC]").astype("int64").to_numpy(dtype=np.float64)/1e6
    order=np.argsort(t,kind="stable"); t=t[order]
    dif=np.diff(t)/1000
    gaps=dif[dif>opts["gap"]]
    f.update(rows=n,valid=int(ok.sum()),start=float(t[0]) if len(t) else None,
             end=float(t[-1]) if len(t) else None,duplicates=int((dif==0).sum()),
             max_gap=float(dif.max()) if len(dif) else None,gaps=len(gaps),
             gap_total=float(gaps.sum()),invalid=n-int(ok.sum()))
    data={}
    def val(k):
        if k not in data:
            if k not in raw: a=np.full(len(t),np.nan)
            else: a=pd.to_numeric(raw[k],errors="coerce").to_numpy(dtype=float,na_value=np.nan)[ok][order]
            data[k]=np.where(np.isfinite(a)&(np.abs(a)<1e20),a,np.nan)
        return data[k]
    def device(key,fallback): return str(g.config.get(key) or fallback)
    limit=max(120,min(4000,24000//max(1,len(g.files))))
    def add(key,title,unit,label,y,reference=None,down=False,custom_t=None):
        x=t if custom_t is None else custom_t
        if len(x)!=len(y): raise RuntimeError("Mismatched QC series.")
        p=g.panels.setdefault(key,Panel(title,unit,reference,down))
        valid=np.isfinite(y)&np.isfinite(x)
        yy=y[valid]; xx=x[valid]
        p.stats.append([f["ID"],label,*statistics(yy,reference)])
        if len(yy):
            sx,sy=decimate(xx,yy,limit)
            p.traces.append(Trace(f["ID"],label,sx,sy))
    def coords(keys):
        a=np.column_stack([val(k) for k in keys])
        return a,np.isfinite(a).all(axis=1)&(a!=0).all(axis=1)
    def depth(k):
        a=val(k)*(-1 if opts["convention"]=="elevation" else 1)
        return np.where(np.abs(a)<=12000,a,np.nan)
    def heading_delta(a,b): return (a-b+180)%360-180
    add("gap","Sampling interval","s","Time since previous sample",dif,opts["gap"],custom_t=t[1:])
    if "gnss" in opts["sections"]:
        gn=[device("gnss1_name","GNSS1"),device("gnss2_name","GNSS2")]
        for suffix,title,unit in (("NOS","Satellites","count"),("DiffAge","Correction age","s"),
                                  ("FixQuality","Fix quality (raw code)","code"),("HDOP","HDOP",""),
                                  ("PDOP","PDOP",""),("VDOP","VDOP","")):
            for i in (1,2):
                v=val(f"GNSS{i}_{suffix}")
                add("gnss_"+suffix,"GNSS "+title,unit,f"GNSS{i} / {gn[i-1]}",np.where(v>=0,v,np.nan))
        c,keep=coords([f"GNSS{i}_{k}" for i in (1,2) for k in ("Easting","Northing")])
        de=np.where(keep,c[:,0]-c[:,2],np.nan)
        dn=np.where(keep,c[:,1]-c[:,3],np.nan)
        for key,title,v in (("e","Easting",de),("n","Northing",dn),("r","Horizontal separation",np.hypot(de,dn))):
            add("gnss_"+key,"GNSS1 − GNSS2 / "+title,"m",f"{gn[0]} / {gn[1]}",v)
        z1,z2=val("GNSS1_Elevation"),val("GNSS2_Elevation")
        add("gnss_z","GNSS1 − GNSS2 elevation","m",f"{gn[0]} / {gn[1]}",np.where(keep,z1-z2,np.nan))
        # Absolute positions use valid XY per sensor; paired comparisons use all four.
        for i in (1,2):
            a,valid=coords([f"GNSS{i}_Easting",f"GNSS{i}_Northing"])
            for j,k in enumerate(("Easting","Northing")):
                add("gnss_abs_"+k,"GNSS "+k+" vs time","m",f"GNSS{i} / {gn[i-1]}",np.where(valid,a[:,j],np.nan))
            add("gnss_abs_elev","GNSS elevation vs time","m",f"GNSS{i} / {gn[i-1]}",np.where(valid,val(f"GNSS{i}_Elevation"),np.nan))
        record_pair(g,"gnss","GNSS1 − GNSS2",gn[0],gn[1],f["ID"],t,c,keep,limit)

    for i in (1,2):
        pre=f"ROV{i}_"; label=f"ROV{i} / "+device(f"rov{i}_name",f"ROV{i}")
        if "rov" in opts["sections"]:
            c,coord_ok=coords([pre+k for k in ("INS_Easting","INS_Northing","USBL_Easting","USBL_Northing")])
            dep=depth(pre+"Depth")
            missing=coord_ok & ~np.isfinite(dep) if opts["minimum"] is not None else np.zeros(len(t),bool)
            shallow=coord_ok & np.isfinite(dep) & (dep<opts["minimum"]) if opts["minimum"] is not None else np.zeros(len(t),bool)
            keep=coord_ok & ~missing & ~shallow
            de=np.where(keep,c[:,2]-c[:,0],np.nan); dn=np.where(keep,c[:,3]-c[:,1],np.nan)
            g.filters.append([f["ID"],label,n,int(n-len(t)),int((~coord_ok).sum()),int(missing.sum()),int(shallow.sum()),int(keep.sum())])
            for key,title,v,ref in (("de","ΔE",de,None),("dn","ΔN",dn,None),("r","2D range",np.hypot(de,dn),opts["radial"])):
                add(pre+key,label+" / USBL − INS "+title,"m",label,v,ref)
            for j,source in ((0,"INS"),(2,"USBL")):
                for k,coord in enumerate(("Easting","Northing")):
                    add(pre+"abs_"+coord,label+" / "+coord+" (INS & USBL)","m",source,np.where(keep,c[:,j+k],np.nan))
            record_pair(g,pre+"pair",label+" / USBL − INS","USBL","INS",f["ID"],t,c[:,[2,3,0,1]],keep,limit,opts["radial"])

        if "depth" in opts["sections"]:
            for k,nm in (("Depth","Main depth"),("Depth1",device("Depth1_name","Depth1")),
                         ("Depth2",device("Depth2_name","Depth2")),("TMS_Depth","TMS depth"),("INS_Depth","INS depth"),("USBL_Depth","USBL depth")):
                add(pre+"depth",label+" / Depth comparison","m",k+" / "+nm,depth(pre+k),down=True)
            add(pre+"dd",label+" / Depth1 − Depth2","m",label,depth(pre+"Depth1")-depth(pre+"Depth2"))
            if pre+"USBL_Depth" in available and pre+"INS_Depth" in available:
                add(pre+"ins_usbl_depth",label+" / USBL − INS depth","m",label,depth(pre+"USBL_Depth")-depth(pre+"INS_Depth"))
        if "motion" in opts["sections"]:
            add("sog","Speed over ground","kn",label,np.where(val(pre+"SOG")>=0,val(pre+"SOG"),np.nan))
            for k in ("HDG","COG"):
                a=val(pre+k);add(pre+"heading",label+" / Heading and course","deg",k,np.where((a>=0)&(a<=360),a,np.nan))
            h,cog=val(pre+"HDG"),val(pre+"COG")
            add(pre+"drift",label+" / COG − HDG","deg","Drift",np.where((h>=0)&(h<=360)&(cog>=0)&(cog<=360),heading_delta(cog,h),np.nan))
            add(pre+"att",label+" / Pitch and roll","deg","Pitch",val(pre+"PITCH"))
            add(pre+"att",label+" / Pitch and roll","deg","Roll",val(pre+"ROLL"))
    if "motion" in opts["sections"]:
        name=device("Vessel_name","Vessel")
        a=val("VesselSOG");add("sog","Speed over ground","kn",name,np.where(a>=0,a,np.nan))
        h,c=val("VesselHDG"),val("VesselCOG")
        h=np.where((h>=0)&(h<=360),h,np.nan);c=np.where((c>=0)&(c<=360),c,np.nan)
        add("vessel_heading",name+" / Heading and course","deg","HDG",h)
        add("vessel_heading",name+" / Heading and course","deg","COG",c)
        add("drift",name+" / COG − HDG (wrapped)","deg","Drift",heading_delta(c,h))
        for k in ("HDG","PITCH","ROLL"):
            arr=[]
            for j in (1,2,3):
                a=val(f"Vessel_MRU{j}_{k}");arr.append(a)
                add("mru_"+k,"Vessel MRU "+k,"deg",f"MRU{j} / "+device(f"mru{j}_name",f"MRU{j}"),a)
            for j in (1,2):
                delta=heading_delta(arr[0],arr[j]) if k=="HDG" else arr[0]-arr[j]
                add("mru_d"+k,"Vessel MRU differences / "+k,"deg",f"MRU1 − MRU{j+1}",delta)
        add("baro","Barometer","logged units","Barometer",val("Barometer"))
        add("elevation",name+" / Elevation","m","Vessel elevation",val("VesselElevation"))
        vessel_xy,valid=coords(["VesselEasting","VesselNorthing"])
        for j,k in enumerate(("Easting","Northing")):
            add("vessel_"+k,name+" / "+k,"m",name,np.where(valid,vessel_xy[:,j],np.nan))
        add("crane_depth","Crane depth","m","Crane",depth("Crane_Depth"),down=True)

def load_report(conn,ids,opts):
    available=colnames(conn,"BlackBox")
    if not {"TimeStamp","File_FK"}<=available: raise ReportError("BlackBox table has no timestamp or file link.")
    groups=inventory(conn,ids)
    for g in groups:
        for f in g.files:
            analyse_file(conn,g,f,opts,available)
        g.files.sort(key=lambda f:(f["start"] is None,f["start"] or 0,f["ID"]))
    return groups

FILE_HEADER=["ID","File","Start UTC","End UTC","Rows","Valid time","Invalid time","Duplicate t","Max gap (s)","Gaps > ref"]
STAT_HEADER=["File ID","Series","N","Min","Max","Mean","STD","RMS","P95 |x|","Max |x|","> limit N","> limit %"]
FILTER_HEADER=["File ID","ROV","Rows","Invalid time","Invalid E/N","Missing depth","Too shallow","Used"]

def file_rows(g):
    return [[f["ID"],f["FileName"],stamp(f["start"]),stamp(f["end"]),f["rows"],f["valid"],f["invalid"],f["duplicates"],f["max_gap"],f["gaps"]] for f in g.files]

def overlaps(g, gap_limit):
    result=[]; prev=None
    for f in g.files:
        if f["start"] is None: continue
        if prev is not None and f["start"]<=prev["end"]:
            result.append(f'File {f["ID"]} overlaps/touches file {prev["ID"]}; samples retained separately.')
        elif prev is not None and (f["start"]-prev["end"])/1000>gap_limit:
            result.append(f'Selected-file coverage gap: {(f["start"]-prev["end"])/1000:,.1f} s between file {prev["ID"]} and file {f["ID"]}. Other unselected files may cover this interval.')
        if prev is None or f["end"]>prev["end"]:prev=f
    return result

def notes(opts):
    scope="All depths" if opts["minimum"] is None else f"ROV positioning: depth ≥ {opts['minimum']:g} m"
    sign="negative elevations converted to positive-down depth" if opts["convention"]=="elevation" else "logged depths treated as positive-down"
    return [scope+"; "+sign+". Depth plots retain surface intervals; depth sensor channels use the same selected sign convention.",
            "Horizontal comparison excludes non-finite or zero coordinate components; no maximum offset cutoff. USBL − INS; GNSS1 − GNSS2 (antenna separation may be expected).",
            f"Gap reference: {opts['gap']:g} s within each file. ROV radial reference: {opts['radial']:g} m. References are user-selected, not acceptance certification.",
            "Statistics: all valid timestamped samples per file, population STD, uncentered RMS and P95 of absolute value. Invalid timestamps excluded; repeated times and overlapping files retained. No interpolation or bridging between files.",
            "Plots use extrema-preserving display sampling, not statistical sampling. No data means the channel is unavailable or has no valid samples. GNSS fix-quality codes are shown as logged. Naive timestamps assumed UTC."]

def html_table(headers,rows):
    tr=lambda cells,tag:"<tr>"+"".join(f"<{tag}>{escape(fmt(c))}</{tag}>" for c in cells)+"</tr>"
    return '<div class="tablewrap"><table><thead>'+tr(headers,"th")+"</thead><tbody>"+"".join(tr(row,"td") for row in rows)+"</tbody></table></div>"

def generate(db_path,project,payload,prepared_by=""):
    from .bbox_qc_report_layout import render_html,render_pdf,project_metadata
    ids,mode,fmt,opts=options(payload)
    db=Path(db_path).resolve()
    if not db.is_file():raise ReportError("Project database not found. Reconnect the project folder.")
    conn=sqlite3.connect(db.as_uri()+"?mode=ro",uri=True,timeout=10)
    conn.row_factory=sqlite3.Row
    try:
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        metadata=project_metadata(conn,db,project,prepared_by)
        # Check all selected IDs before generating any file.
        inventory(conn,ids)
        if mode=="combined" or len(ids)==1:
            jobs=[(f"BlackBox_QC_{slug(project)}" if len(ids)>1 else f"BlackBox_QC_{ids[0]}",ids)]
        else:jobs=[(f"BlackBox_QC_{i}",[i]) for i in ids]
        formats=["html","pdf"] if fmt=="both" else [fmt]
        bundle=len(jobs)*len(formats)>1
        spool=SpooledTemporaryFile(max_size=16*1024*1024,mode="w+b")
        try:
            with ZipFile(spool,mode="w",compression=ZIP_DEFLATED,compresslevel=3) if bundle else _NoZip() as z:
                for prefix,selection in jobs:
                    groups=load_report(conn,selection,opts)
                    if len(selection)==1:
                        prefix+= "_"+slug(groups[0].files[0]["FileName"])
                    for ext in formats:
                        content=render_html(metadata,groups,opts) if ext=="html" else render_pdf(metadata,groups,opts)
                        filename=prefix+"."+ext
                        if bundle:z.writestr(filename,content)
                        else:spool.write(content)
                        del content
                    del groups
            spool.seek(0)
            return spool,("BlackBox_QC_Reports.zip" if bundle else filename)
        except BaseException:
            spool.close()
            raise
    finally:conn.close()

class _NoZip:
    def __enter__(self):return None
    def __exit__(self,*args):return False
