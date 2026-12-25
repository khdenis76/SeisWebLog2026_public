"""Advanced, read-only QC for the HTML EOL report. Independent of the PDF engine."""
from collections import OrderedDict
# SWL_EOL_HTML_PERFORMANCE_V7
from .html_qc_performance import add_event_markers
import math
import html
import numpy as np
import pandas as pd
import plotly.graph_objects as go
from . import reportlab_base_v1 as b
from . import unified_reportlab as u

# HTML chapter grouping; existing report keys and PDF order remain intact.
CHAPTERS=[
 ("summary","Executive QC summary",[
  ("executive_summary","Production overview"),("qc_compliance","QC compliance"),("qc_dashboard","Positioning dashboard")]),
 ("line","Receiver line and production statistics",[
  ("line_summary","Line summary"),("project_map","Project map"),("dsr_info_table","DSR information"),
  ("deployment_summary_statistic","Deployment statistics"),("source_summary","Source summary"),("recovery_qc_package","Recovery summary")]),
 ("position","Node positioning comparison",[
  ("position_statistics","Position comparison statistics"),("position_table","Node position table"),("deployment_primary_secondary","Primary vs secondary"),("deployment_preplot","Deployment vs preplot"),
  ("final_comparison","Final comparison"),("xy_preplot","XY offsets vs preplot"),("xy_cross","Inter-coordinate XY offsets"),
  ("station_offsets","Station offsets"),("il_xl_radial","Inline / crossline / radial"),("recdb_cross","First Break vs deployment / recovery")]),
 ("depth","Depth and vertical positioning",[
  ("deployment_water_depth","Primary / secondary elevation"),("position_diagnostics","Depth and offset diagnostics")]),
 ("statistics","Statistical analysis",[
  ("cdf_boxplots","ECDF and boxplots"),("heatmaps","Offset heatmaps"),("directional","Directional analysis"),("polar","Polar offsets")]),
 ("map","Receiver line map",[("deployment_single_node_map","Interactive receiver line map")]),
 ("events","Per-node positioning and navigation QC",[("node_event_qc","Per-node event QC"),("deployment_vs_bbox","DSR fixes vs BlackBox")]),
 ("rov","ROV INS / USBL QC",[("rov_ins_usbl","Linked INS / USBL time series"),("rov_depth_motion","Depth and ROV motion QC")]),
 ("vessel","Vessel GNSS and sensor QC",[("vessel_sensor_qc","GNSS differences and motion"),("bbox_qc_gnss","GNSS quality"),("bbox_qc_motion","Vessel and ROV motion")]),
 ("availability","BlackBox data continuity",[("bbox_continuity","Availability and time gaps")]),
 ("exceptions","QC exceptions",[("qc_exceptions","Out-of-limit measurements and incomplete checks")]),
 ("notes","Comments and conclusions",[("comments","Comments")]),
]
HTML_SECTIONS=OrderedDict((key,(f"{i}.{j}",title)) for i,(_,_,items) in enumerate(CHAPTERS,1) for j,(key,title) in enumerate(items,1))
NEW_KEYS=set(HTML_SECTIONS)-set(u.SECTIONS)
BBOX_KEYS={"qc_compliance","node_event_qc","rov_ins_usbl","rov_depth_motion","vessel_sensor_qc","bbox_continuity","qc_exceptions"}
ADVANCED_KEYS=NEW_KEYS
SPECS=[
 ("dep_pp","Deployment − Preplot","dep","pp","preplot"),
 ("rcv_pp","Recovery − Preplot","rcv","pp","preplot"),
 ("rec_pp","First Break − Preplot","fb","pp","preplot"),
 ("dep_rcv","Recovery − Deployment","rcv","dep","inter"),
 ("fb_dep","First Break − Deployment","fb","dep","inter"),
 ("fb_rcv","First Break − Recovery","fb","rcv","inter"),
 ("sec_dep","Secondary − Primary deployment","sec","dep","inter"),
 ("sec_rcv","Secondary − Primary recovery","sec_r","rcv","inter"),
]
COLORS={"pp":"#808080","dep":"#2563eb","sec":"#9333ea","rcv":"#e67e22","sec_r":"#16a34a","fb":"#dc2626"}
BLUE="#2563eb"; ORANGE="#e67e22"; RED="#b42337"
def clean_selection(values):
    old=u.clean_selection(values)
    selected=set(old)|({x for x in values if isinstance(x,str) and x in NEW_KEYS} if isinstance(values,(list,tuple)) else set())
    return [k for k in HTML_SECTIONS if k in selected]

def parse_options(payload):
    def number(key, default, lo, hi, integer=False):
        raw=payload.get(key,default)
        if raw in ("",None):return None if default is None else default
        try:
            v=float(raw)
            if not math.isfinite(v) or not lo<=v<=hi or (integer and v!=int(v)):raise ValueError
        except (ValueError,TypeError,OverflowError):
            raise ValueError(f"{key.replace('_',' ')} must be between {lo} and {hi}.")
        return int(v) if integer else v
    out={
      "qc_inter_limit":number("qc_inter_limit",None,.001,100000),
      "qc_nav_limit":number("qc_nav_limit",None,.001,100000),
      "qc_depth_limit":number("qc_depth_limit",None,.001,100000),
      "qc_gnss_limit":number("qc_gnss_limit",None,.001,100000),
      "qc_gap_limit":number("qc_gap_limit",None,.001,3600),
      "qc_min_depth":number("qc_min_depth",None,0,15000),
      "qc_max_depth":number("qc_max_depth",None,0,15000),
      "qc_event_window":number("qc_event_window",60,5,600,True),
      "qc_rolling_window":number("qc_rolling_window",60,5,600,True),
      "qc_depth_reference":str(payload.get("qc_depth_reference") or "unverified"),
      "qc_gnss_reference":str(payload.get("qc_gnss_reference") or "antenna"),
      "qc_depth_sign":str(payload.get("qc_depth_sign") or "positive"),
    }
    if out["qc_depth_reference"] not in {"unverified","common"}:raise ValueError("Invalid ROV depth reference.")
    if out["qc_gnss_reference"] not in {"antenna","common"}:raise ValueError("Invalid GNSS reference.")
    if out["qc_depth_sign"] not in {"positive","negative"}:raise ValueError("Invalid BlackBox depth sign.")
    if out["qc_min_depth"] is not None and out["qc_max_depth"] is not None and out["qc_min_depth"]>out["qc_max_depth"]:
        raise ValueError("Minimum depth cannot exceed maximum depth.")
    return out

def fmt(v):
    if v is None or pd.isna(v):return "—"
    if isinstance(v,(float,np.floating)):return f"{v:.3f}" if np.isfinite(v) else "—"
    return str(v)
def val(v):
    return None if pd.isna(v) else float(v)
def rms(x):
    return np.sqrt(np.mean(np.square(x))) if len(x) else np.nan
def station_id(x):return str(int(x)) if float(x).is_integer() else format(float(x),".12g")
def norm(s):return "" if pd.isna(s) else str(s).strip()
def dt(x):return x.isoformat(timespec="milliseconds")+"Z" if pd.notna(x) else ""
def text_dt(x):return x.strftime("%Y-%m-%d %H:%M:%S.%f").rstrip("0").rstrip(".") if pd.notna(x) else "—"
def n(df,col):return b.numeric(df,col)
def zvalid(x):
    return x.where(x.notna()&(x!=0))
def pos_frame(f,df):
    f=f.copy()
    d=df.copy();d["Station"]=n(d,"Station");d=d.loc[d.Station.notna()&~d.Station.duplicated(keep=False)].set_index("Station").reindex(f.Station)
    d.index=f.index
    for a,cols,z in (("sec",("SecondaryEasting","SecondaryNorthing"),"SecondaryElevation"),
                      ("sec_r",("SecondaryEasting1","SecondaryNorthing1"),"SecondaryElevation1")):
        f[a+"_x"],f[a+"_y"]=b.pair(d,*cols);f[a+"_z"]=zvalid(n(d,z)).where(f[a+"_x"].notna())
    # The pre-existing DSR elevations are assumed to be negative (depth below MSL).
    for prefix in ("dep","rcv","fb","sec","sec_r"):
        f[prefix+"_depth"]=(-f[prefix+"_z"]).where(f[prefix+"_z"]<0)
    plan=f.dropna(subset=["pp_x","pp_y"])
    vec=(plan.pp_x.iloc[-1]-plan.pp_x.iloc[0],plan.pp_y.iloc[-1]-plan.pp_y.iloc[0]) if len(plan)>1 else (0,0)
    ll=np.hypot(*vec);ux,uy=(vec[0]/ll,vec[1]/ll) if ll>0 else (np.nan,np.nan)
    for k,_,a,c,_ in SPECS:
        x=f[a+"_x"]-f[c+"_x"];y=f[a+"_y"]-f[c+"_y"]
        f[k+"_dx"]=x;f[k+"_dy"]=y;f[k+"_dr"]=np.hypot(x,y);f[k+"_il"]=x*ux+y*uy;f[k+"_xl"]=-x*uy+y*ux
        f[k+"_dz"]=f[a+"_depth"]-f[c+"_depth"] if c!="pp" else np.nan
    return f,d

def status(values,limit,expected=None):
    v=pd.Series(values,dtype=float).dropna();count=len(v)
    if not count:return "NO DATA",0,0
    if limit is None:return "NOT EVALUATED",count,0
    bad=int((np.abs(v)>limit).sum())
    return ("FAIL" if bad else "WARNING" if expected is not None and count<expected else "PASS"),count,bad

def ellipse(x,y):
    if len(x)<3:return [np.nan]*3
    a=np.cov(np.array([x,y]));vals,vecs=np.linalg.eigh(a)
    if not np.isfinite(vals).all():return [np.nan]*3
    major,minor=np.sqrt(5.991*np.maximum(vals[::-1],0))
    vec=vecs[:,-1]
    return major,minor,(np.degrees(np.arctan2(vec[0],vec[1]))+360)%180 if major>0 and not np.isclose(major,minor) else np.nan

def metrics(x,y,z=None):
    ok=x.notna()&y.notna();x=x[ok];y=y[ok];r=np.hypot(x,y)
    zz=pd.Series(dtype=float) if z is None else z.dropna()
    return [len(r),x.mean(),y.mean(),x.std(),y.std(),rms(x),rms(y),rms(r),r.mean(),r.median(),r.quantile(.95),r.quantile(.99),r.max(),*ellipse(x,y),len(zz),zz.mean(),rms(zz)]

def table(title,headers,rows):return dict(title=title,headers=headers,rows=rows)

class AdvancedQC:
    def __init__(self,g,f,df,groups,limit,plot,trace,pair,planned=None,need_bbox=True):
        self.g=g;self.o=parse_options(g.options);self.limit=limit;self.plot=plot;self.trace=trace;self.pair=pair
        self.f,self.d=pos_frame(f,df)
        self.expected=max(len(self.f),int(planned or 0));self.excluded_dsr=len(df)-len(self.f);self.events=[];self.streams=[];self.vessels=[];self.notes=[];self.matches=[]
        for phase,tcol,rcol in (("Deployment","TimeStamp","ROV"),("Recovery","TimeStamp1","ROV1")):
            ts=b.times(self.d,tcol).dt.tz_localize(None)
            for i,t in ts.items():
                if pd.notna(t):
                    self.events.append(dict(i=i,station=station_id(self.f.Station.iloc[i]),phase=phase,t=t,rov=norm(self.d[rcol].iloc[i]) if rcol in self.d else ""))
        self.events.sort(key=lambda e:e["t"])
        if need_bbox:self.load_streams(groups);self.make_matches()
    def plimit(self,kind):return self.limit if kind=="preplot" else self.o["qc_inter_limit"]
    def windows(self,events):
        # Each phase/day is bounded by first/last recorded event ± event window.
        # Merge overlapping windows, but do not include inactive dates.
        buckets={}
        for e in events:buckets.setdefault((e["phase"],e["t"].floor("D")),[]).append(e["t"])
        w=pd.Timedelta(seconds=self.o["qc_event_window"])
        ranges=sorted((min(v)-w,max(v)+w) for v in buckets.values())
        merged=[]
        for a,z in ranges:
            if merged and a<=merged[-1][1]:merged[-1]=(merged[-1][0],max(z,merged[-1][1]))
            else:merged.append((a,z))
        return merged
    def scope(self,raw,events):
        windows=self.windows(events)
        if raw.empty or not windows:return raw.iloc[:0].copy()
        window_id=pd.Series(-1,index=raw.index)
        for j,(a,z) in enumerate(windows):window_id.loc[raw.T_utc.between(a,z)]=j
        result=raw.loc[window_id>=0].copy()
        result["qc_window"]=window_id.loc[result.index]
        return result.reset_index(drop=True)
    def load_streams(self,groups):
        for cid,c in groups:
            raw=c.get("qc_raw",c["bbdata"]).copy()
            if raw.empty:continue
            raw=raw.loc[:,~raw.columns.duplicated()]
            raw["T_utc"]=raw["T"]
            raw=raw.dropna(subset=["T_utc"]).sort_values("T_utc").reset_index(drop=True)
            cfg=c.get("cfg_row") or {}
            if pd.isna(cid):
                self.notes.append("BlackBox rows with unknown configuration excluded from named ROV checks.")
                continue
            names=[norm(cfg.get(f"rov{i}_name")) for i in (1,2)]
            all_ev=[e for e in self.events if e["rov"] and e["rov"].casefold() in [v.casefold() for v in names if v]]
            vraw=self.scope(raw,all_ev)
            if not vraw.empty:
                self.vessels.append(dict(cid=str(cid),name=norm(cfg.get("Vessel_name")) or c["vessel_label"],cfg=cfg,raw=vraw,events=all_ev))
            for i,rov in enumerate(names,1):
                if not rov:continue
                if sum(v.casefold()==rov.casefold() for v in names)>1:
                    self.notes.append(f"Config {cid}: duplicate ROV name {rov}; excluded from matching.");continue
                ev=[e for e in self.events if e["rov"].casefold()==rov.casefold()]
                p=self.scope(raw,ev)
                if p.empty:continue
                pre=f"ROV{i}_"
                q=pd.DataFrame({"t":p.T_utc})
                dup=p.T_utc.duplicated(keep=False);q["duplicate"]=dup
                ie,inn=b.pair(p,pre+"INS_Easting",pre+"INS_Northing");ue,un=b.pair(p,pre+"USBL_Easting",pre+"USBL_Northing")
                q["ins_x"]=ie;q["ins_y"]=inn;q["usbl_x"]=ue;q["usbl_y"]=un
                q["depth"]=self.depth(p,pre+"Depth").where(~dup)
                q["d1"]=self.depth(p,pre+"Depth1").where(~dup);q["d2"]=self.depth(p,pre+"Depth2").where(~dup)
                gate=pd.Series(True,index=q.index)
                if self.o["qc_min_depth"] is not None or self.o["qc_max_depth"] is not None:
                    gate=q.depth.notna()
                    if self.o["qc_min_depth"] is not None:gate&=q.depth>=self.o["qc_min_depth"]
                    if self.o["qc_max_depth"] is not None:gate&=q.depth<=self.o["qc_max_depth"]
                q["depth_filter"]=~gate
                q["dx"]=(ue-ie).where(gate&~dup);q["dy"]=(un-inn).where(gate&~dup);q["r"]=np.hypot(q.dx,q.dy)
                q["dz"]=(q.d1-q.d2).where(gate&~dup)
                q["sog"]=n(p,pre+"SOG").where(lambda s:s>=0).where(~dup)
                for name in ("HDG","COG","PITCH","ROLL"):q[name.lower()]=n(p,pre+name).where(~dup)
                ve,vn=b.pair(p,"VesselEasting","VesselNorthing");q["range"]=np.hypot(ie-ve,inn-vn).where(q.r.notna())
                q["gap"]=q.t.diff().dt.total_seconds()
                q["gap"]=q.gap.where((q.gap>0)&p.qc_window.eq(p.qc_window.shift()))
                # Vertical rate only over adjacent valid, unique observations, no large gaps.
                q["v_speed"]=q.depth.where(~dup).diff()/q.gap.where(q.gap<=max(10,3*(q.gap.median() if q.gap.notna().any() else 1)))
                ds=(norm(cfg.get("Depth1_name")) or "Depth1",norm(cfg.get("Depth2_name")) or "Depth2")
                self.streams.append(dict(cid=str(cid),rov=rov,vessel=norm(cfg.get("Vessel_name")) or c["vessel_label"],q=q,events=ev,depth_labels=ds))
    def depth(self,p,col):
        v=n(p,col)*(1 if self.o["qc_depth_sign"]=="positive" else -1)
        return v.where(v>0)
    def make_matches(self):
        w=pd.Timedelta(seconds=self.o["qc_event_window"])
        for e in self.events:
            candidates=[]
            for s in self.streams:
                if s["rov"].casefold()!=e["rov"].casefold():continue
                q=s["q"]
                lo=q.t.searchsorted(e["t"]-w,side="left")
                hi=q.t.searchsorted(e["t"]+w,side="right")
                p=q.iloc[lo:hi]
                if len(p):candidates.append((s,p))
            out={**e,"config":"","total":0,"valid":0,"rms":np.nan,"p95":np.nan,"max":np.nan,"dz":np.nan,"dzmax":np.nan,"nearest":np.nan,"notes":"No matching BlackBox window"}
            if len(candidates)>1:out["notes"]="Ambiguous overlapping BlackBox configurations"
            elif len(candidates)==1:
                s,p=candidates[0];r=p.r.dropna();out.update(config=s["cid"],total=len(p),valid=len(r),notes="",
                   rms=rms(r),p95=r.quantile(.95),max=r.max(),dz=rms(p.dz.dropna()),dzmax=p.dz.abs().max(),nearest=(p.t-e["t"]).abs().dt.total_seconds().min())
                if not len(r):out["notes"]="No valid INS / USBL pairs in window"
                elif out["nearest"]>2:out["notes"]="Nearest BlackBox observation is more than 2 s from event"
            self.matches.append(out)
    def pos_tables(self):
        rows=[]
        for k,label,a,c,kind in SPECS:
            z=self.f[k+"_dz"];x=self.f[k+"_dx"];y=self.f[k+"_dy"];s=self.f[k+"_dr"];lim=self.plimit(kind)
            state,count,bad=status(s,lim,self.expected)
            rows.append([label,*map(fmt,metrics(x,y,z)),fmt(lim),str(bad) if lim is not None and count else "—",fmt(100*bad/count) if lim is not None and count else "—",state])
        return [table("Positioning statistics (metres unless noted)",["Comparison","Matched N","Mean ΔE","Mean ΔN","STD ΔE","STD ΔN","RMS ΔE","RMS ΔN","2D RMS","Mean radial","P50","P95","P99","Max","95% SMA","95% SMI","Azimuth °","Depth N","Mean ΔDepth","RMS ΔDepth","Limit","Above limit","Above %","Status"],rows)]
    def stream_rows(self):
        rows=[]
        for s in self.streams:
            q=s["q"];ok=q.r.notna();x=q.dx[ok];y=q.dy[ok];r=q.r[ok];dz=q.dz.dropna()
            state,c,bad=status(r,self.o["qc_nav_limit"],len(q))
            rows.append([s["vessel"],s["rov"],s["cid"],len(q),int(q.duplicate.sum()),int(q.depth_filter.sum()),len(r),len(q)-len(r),fmt(100*len(r)/len(q)),*map(fmt,[x.mean(),y.mean(),x.std(),y.std(),rms(x),rms(y),rms(r),r.quantile(.95),r.quantile(.99),r.max()]),len(dz),fmt(dz.mean()),fmt(rms(dz)),fmt(q.gap.max()),str(bad) if self.o["qc_nav_limit"] is not None and c else "—",fmt(100*bad/c) if self.o["qc_nav_limit"] is not None and c else "—",state])
        return table("ROV BlackBox statistics (full resolution)",["Vessel","ROV","Config","Observed rows","Duplicate-time rows","Depth gate excluded","Valid XY","Rejected XY","Valid observed %","Mean ΔE","Mean ΔN","STD ΔE","STD ΔN","RMS ΔE","RMS ΔN","2D RMS","P95","P99","Max","Depth N","Mean ΔDepth","RMS ΔDepth","Max observed gap (s)","Above limit","Above %","Status"],rows)
    def event_rows(self):
        if hasattr(self,"_events_table"):return self._events_table
        rows=[]
        for e in self.matches:
            i=e["i"];dep=e["phase"]=="Deployment";k="dep_pp" if dep else "rcv_pp";fb="fb_dep" if dep else "fb_rcv"
            a=self.f.loc[i,k+"_dr"];z=self.f.loc[i,fb+"_dr"]
            vals=[(a,self.limit),(z,self.o["qc_inter_limit"]),(e["max"],self.o["qc_nav_limit"])]
            if self.o["qc_depth_reference"]=="common":vals.append((e["dzmax"],self.o["qc_depth_limit"]))
            assessed=[(v,l) for v,l in vals if l is not None and pd.notna(v)]
            bad=any(v>l for v,l in assessed)
            state="FAIL" if bad else "NO DATA" if not any(pd.notna(v) for v,l in vals) else "NOT EVALUATED" if not assessed else "WARNING" if len(assessed)<len(vals) or e["valid"]<e["total"] or e["nearest"]>2 else "PASS"
            comment=norm(self.d.get("Comments" if dep else "Comments1",pd.Series("",index=self.d.index)).iloc[i])
            rows.append([e["station"],e["phase"],state,text_dt(e["t"]),e["rov"] or "—",e["config"] or "—",fmt(a),fmt(z),e["total"],e["valid"],fmt(e["rms"]),fmt(e["p95"]),fmt(e["max"]),fmt(e["dz"]),fmt(e["dzmax"]),fmt(e["nearest"]),e["notes"],comment])
        self._events_table=rows
        return rows
    def add_time_meta(self,z,start,end,s=None):
        z.update_layout(meta=dict(swl_time=True,start=dt(start),end=dt(end),rov=s.get("rov","") if s else "",config=s.get("cid","") if s else ""))
    def timeplot(self,s,part,specs,title,events):
        # All panels share UTC x axis. Raw stats are not downsampled.
        z=self.plot(title,len(specs),1,None,True,height=max(460,len(specs)*151+125))
        for row,(label,series,limit) in enumerate(specs,1):
            for name,values,colour in series:
                before=len(z.data)
                self.trace(z,part.t,values,name,row,show=not any(t.legendgroup==html.escape(str(name)) for t in z.data),group=name,mode="lines",time=True,limit_points=6000)
                if len(z.data)>before:z.data[-1].line.color=colour;z.data[-1].marker.color=colour
            if limit:
                z.add_hline(y=limit,line_dash="dash",line_color=RED,row=row,col=1)
                if label.startswith("Δ"):z.add_hline(y=-limit,line_dash="dash",line_color=RED,row=row,col=1)
            z.update_yaxes(title_text=label,row=row,col=1)
        if part.empty:return z
        start,end=part.t.min(),part.t.max()
        # Station label on first panel and lines on every panel; cap labels only.
        e=[e for e in events if start<=e["t"]<=end]
        add_event_markers(z,e,labels=True)
        z.update_xaxes(title_text="Timestamp (UTC)",row=len(specs),col=1)
        z.update_layout(hovermode="x unified",legend=dict(orientation="h",y=-.10),margin=dict(l=88,r=40,t=75,b=95))
        self.add_time_meta(z,start,end,s)
        return z
    def pages(self,q):
        # Page at fixed UTC day/hour boundaries, avoiding huge time-series payloads.
        hours=max(1,min(int(self.g.options.get("bbox_hours_per_page",24)),168))
        if q.empty:return
        origin=q.t.min().floor("D");bucket=(q.t-origin)//pd.Timedelta(hours=hours)
        for _,p in q.groupby(bucket,sort=True):
            if not p.empty:yield p.reset_index(drop=True)
    def nav_plots(self,depth=False):
        charts=[]
        for s in self.streams:
            q=s["q"]
            period=self.o["qc_rolling_window"]
            if not depth:
                q=q.copy()
                step=q.gap.median() if q.gap.notna().any() else 1
                split=(q.gap.isna()|(q.gap>max(10,6*step))).cumsum()
                for _,part in q.groupby(split):
                    idx=pd.DatetimeIndex(part.t)
                    for name in ("dx","dy"):
                        v=pd.Series(part[name].values,index=idx)
                        q.loc[part.index,name+"_mean"]=v.rolling(f"{period}s",min_periods=3).mean().values
                        q.loc[part.index,name+"_std"]=v.rolling(f"{period}s",min_periods=3).std().values
                    v=pd.Series(part.r.values**2,index=idx)
                    q.loc[part.index,"running_rms"]=np.sqrt(v.rolling(f"{period}s",min_periods=3).mean().values)
            for p in self.pages(q):
                title=f'{s["rov"]} · {s["vessel"]} · config {s["cid"]} · {p.t.min():%d %b %H:%M} UTC'
                d1,d2=s["depth_labels"];ds=[(d1+" · Depth1",p.d1,BLUE),(d2+" · Depth2",p.d2,ORANGE),("ROV depth",p.depth,"#557d6e")]
                depth_limit=self.o["qc_depth_limit"] if self.o["qc_depth_reference"]=="common" else None
                if not depth:
                    specs=[("ΔE (m)",[("USBL − INS",p.dx,BLUE)],None),
                           ("ΔN (m)",[("USBL − INS",p.dy,BLUE)],None),
                           ("2D offset (m)",[("Radial",p.r,RED)],self.o["qc_nav_limit"]),
                           ("Depth (m)",ds,None),("ΔDepth (m)",[("Depth1 − Depth2",p.dz,ORANGE)],depth_limit),
                           ("SOG (kn)",[("ROV SOG",p.sog,"#557d6e")],None)]
                    charts.append(self.timeplot(s,p,specs,title+" · INS / USBL",s["events"]))
                    specs=[("Mean ΔE/N (m)",[("ΔE mean",p.dx_mean,BLUE),("ΔN mean",p.dy_mean,ORANGE)],None),
                        ("STD ΔE/N (m)",[("ΔE STD",p.dx_std,BLUE),("ΔN STD",p.dy_std,ORANGE)],None),
                        ("Rolling RMS (m)",[("2D RMS",p.running_rms,RED)],self.o["qc_nav_limit"])]
                    charts.append(self.timeplot(s,p,specs,title+f" · {period} s rolling statistics",s["events"]))
                else:
                    specs=[("Depth (m)",ds,None),("ΔDepth (m)",[("Depth1 − Depth2",p.dz,ORANGE)],depth_limit),
                        ("Vertical rate (m/s)",[("Positive down",p.v_speed,BLUE)],None),
                        ("SOG (kn)",[("ROV SOG",p.sog,ORANGE)],None),
                        ("HDG / COG (°)",[("HDG",p.hdg,BLUE),("COG",p.cog,ORANGE)],None),
                        ("Pitch / roll (°)",[("Pitch",p.pitch,BLUE),("Roll",p.roll,ORANGE)],None)]
                    charts.append(self.timeplot(s,p,specs,title+" · depth and motion",s["events"]))
        return charts
    def vessel_values(self,s):
        if "_qc_values" in s:return s["_qc_values"]
        raw=s["raw"];q=pd.DataFrame({"t":raw.T_utc});dup=raw.T_utc.duplicated(keep=False)
        a,b1=b.pair(raw,"GNSS1_Easting","GNSS1_Northing");c,d=b.pair(raw,"GNSS2_Easting","GNSS2_Northing")
        q["dx"]=(c-a).where(~dup);q["dy"]=(d-b1).where(~dup);q["r"]=np.hypot(q.dx,q.dy)
        q["z1"]=n(raw,"GNSS1_Elevation").where(~dup);q["z2"]=n(raw,"GNSS2_Elevation").where(~dup);q["dz"]=q.z2-q.z1
        def get(col):return n(raw,col).where(~dup)
        for j in (1,2):
            for key in ("NOS","DiffAge","HDOP","FixQuality"):q[f"g{j}_{key}"]=get(f"GNSS{j}_{key}").where(lambda x:x>=0)
        for j in (1,2,3):
            for key in ("HDG","PITCH","ROLL","HEAVE"):q[f"m{j}_{key}"]=get(f"Vessel_MRU{j}_{key}")
        for key in ("HDG","COG","SOG","Elevation"):q[key]=get("Vessel"+key)
        for a,c in ((1,2),(1,3),(2,3)):
            for k in ("HDG","PITCH","ROLL","HEAVE"):
                x=q[f"m{c}_{k}"]-q[f"m{a}_{k}"]
                q[f"diff{a}{c}_{k}"]=(x+180)%360-180 if k=="HDG" else x
        s["_qc_values"]=q
        return q
    def vessel_plots(self):
        charts=[];rows=[];common=self.o["qc_gnss_reference"]=="common";limit=self.o["qc_gnss_limit"] if common else None
        for s in self.vessels:
            q=self.vessel_values(s);state,c,bad=status(q.r,limit,len(q))
            rows.append([s["name"],s["cid"],len(q),*map(fmt,metrics(q.dx,q.dy,q.dz)),fmt(limit),bad if limit and c else "—",state])
            g1=norm(s["cfg"].get("gnss1_name")) or "GNSS1";g2=norm(s["cfg"].get("gnss2_name")) or "GNSS2"
            for p in self.pages(q):
                pref=f'{s["name"]} · config {s["cid"]} · {p.t.min():%d %b %H:%M} UTC'
                specs=[("ΔE (m)",[(f"{g2} − {g1}",p.dx,BLUE)],None),("ΔN (m)",[(f"{g2} − {g1}",p.dy,BLUE)],None),
                      ("2D distance (m)",[("Horizontal separation",p.r,RED)],limit),
                      ("Elevation (m)",[(g1,p.z1,BLUE),(g2,p.z2,ORANGE)],None),("ΔElevation (m)",[("GNSS2 − GNSS1",p.dz,BLUE)],None)]
                charts.append(self.timeplot(s,p,specs,pref+(" · common-reference GNSS" if common else " · raw GNSS antenna separation"),s["events"]))
                specs=[(label,[(g1,p[f"g1_{k}"],BLUE),(g2,p[f"g2_{k}"],ORANGE)],None) for k,label in (("NOS","Satellites"),("DiffAge","Differential age (s)"),("HDOP","HDOP"),("FixQuality","Fix quality code"))]
                charts.append(self.timeplot(s,p,specs,pref+" · GNSS quality",s["events"]))
                specs=[]
                for k,label in (("HDG","Heading (°)"),("PITCH","Pitch (°)"),("ROLL","Roll (°)"),("HEAVE","Heave (m)")):
                    series=[(f"MRU{j}",p[f"m{j}_{k}"],color) for j,color in ((1,BLUE),(2,ORANGE),(3,"#16a34a")) if p[f"m{j}_{k}"].notna().any()]
                    if series:specs.append((label,series,None))
                    ds=[(f"MRU{c} − MRU{a}",p[f"diff{a}{c}_{k}"],color) for (a,c),color in zip(((1,2),(1,3),(2,3)),(BLUE,ORANGE,"#16a34a")) if p[f"diff{a}{c}_{k}"].notna().any()]
                    if ds:specs.append(("Δ"+label,ds,None))
                specs.extend([("Vessel SOG (kn)",[("SOG",p.SOG,BLUE)],None),("Vessel heading/course (°)",[("HDG",p.HDG,BLUE),("COG",p.COG,ORANGE)],None)])
                charts.append(self.timeplot(s,p,specs,pref+" · vessel / MRU",s["events"]))
        return charts,table("GNSS agreement / antenna separation",["Vessel","Config","Observed rows","N","Mean ΔE","Mean ΔN","STD ΔE","STD ΔN","RMS ΔE","RMS ΔN","2D RMS","Mean","P50","P95","P99","Max","95% SMA","95% SMI","Azimuth °","Elevation N","Mean ΔElevation","RMS ΔElevation","Limit","Above","Status"],rows)
    def diagnostics(self):
        f=self.f;charts=[]
        z=self.plot("Water depth and signed depth differences",2,1,["Depth below datum (m)","First source minus second (m)"],True)
        for a,title in (("dep","Deployment"),("sec","Secondary deployment"),("rcv","Recovery"),("sec_r","Secondary recovery"),("fb","First Break")):
            pre=len(z.data);self.trace(z,f.Station,f[a+"_depth"],title,1)
            if len(z.data)>pre:z.data[-1].line.color=COLORS[a];z.data[-1].marker.color=COLORS[a]
        for k,label,a,c,kind in SPECS:
            if c!="pp":self.trace(z,f.Station,f[k+"_dz"],label,2)
        z.update_yaxes(title="Depth (m)",autorange="reversed",row=1,col=1);z.update_yaxes(title="ΔDepth (m)",row=2,col=1);z.update_xaxes(title="Station",row=2,col=1);charts.append(z)
        for k,label,a,c,kind in SPECS:
            r=f[k+"_dr"];valid=r.notna()
            if not valid.any():continue
            z=self.plot(label+" · offset distributions",1,3,["ΔE","ΔN","Radial"],height=410)
            for j,(key,colour) in enumerate((("dx",BLUE),("dy",ORANGE),("dr",RED)),1):
                v=f[k+"_"+key].dropna()
                z.add_trace(go.Histogram(x=v.tolist(),histnorm="percent",name=key,marker_color=colour,showlegend=False),row=1,col=j)
                z.add_vline(x=v.mean(),line_dash="dash",line_color="#202020",row=1,col=j)
                if len(v)>1:
                    for xx in (v.mean()-v.std(),v.mean()+v.std()):z.add_vline(x=xx,line_dash="dot",line_color="#64748b",row=1,col=j)
                z.update_xaxes(title_text="m",row=1,col=j);z.update_yaxes(title_text="Observations (%)",row=1,col=j)
            charts.append(z)
        z=self.plot("Radial offset vs measured water depth")
        for k,label,a,c,kind in SPECS:
            depth=f[a+"_depth"] if a!="fb" else f.dep_depth
            ok=f[k+"_dr"].notna()&depth.notna()
            if ok.any():z.add_trace(go.Scatter(x=depth[ok].tolist(),y=f.loc[ok,k+"_dr"].tolist(),customdata=f.loc[ok,"Station"].tolist(),mode="markers",name=label+(" (deployment depth)" if a=="fb" else ""),hovertemplate="Station %{customdata}<br>Depth %{x:.2f} m<br>Offset %{y:.2f} m<extra>%{fullData.name}</extra>"))
        z.update_xaxes(title="Depth (m)");z.update_yaxes(title="Radial offset (m)");charts.append(z)
        # Compare measured radial offsets by named ROV and geographic location.
        z=self.plot("Radial positioning offsets by ROV",height=490)
        for k,label,a,c,kind in SPECS:
            rovcol="ROV1" if a in ("rcv","sec_r") or c in ("rcv","sec_r") else "ROV"
            for rov,part in f.loc[f[k+"_dr"].notna()].groupby(f[rovcol].fillna("Unknown").astype(str)):
                z.add_trace(go.Box(x=[label]*len(part),y=part[k+"_dr"].tolist(),name=html.escape(rov),legendgroup=rov,showlegend=not any(t.legendgroup==rov for t in z.data),boxmean=True,boxpoints="outliers"))
        z.update_layout(boxmode="group");z.update_yaxes(title="Radial (m)");charts.append(z)
        z=self.plot("Spatial pattern of preplot radial offsets",1,3,["Deployment","Recovery","First Break"],height=540)
        for j,(k,label,a,c,kind) in enumerate(SPECS[:3],1):
            ok=f[k+"_dr"].notna()&f.pp_x.notna()&f.pp_y.notna()
            if ok.any():
                z.add_trace(go.Scatter(x=f.loc[ok,"pp_x"].tolist(),y=f.loc[ok,"pp_y"].tolist(),mode="markers",customdata=np.column_stack([f.loc[ok,"Station"].tolist(),f.loc[ok,k+"_dr"].tolist()]),marker=dict(size=9,color=f.loc[ok,k+"_dr"].tolist(),coloraxis="coloraxis"),name=label,showlegend=False,hovertemplate="Station %{customdata[0]}<br>Offset %{customdata[1]:.3f} m<extra></extra>"),row=1,col=j)
            z.update_xaxes(title_text="Easting (m)",row=1,col=j);z.update_yaxes(title_text="Northing (m)",scaleanchor="x"+(str(j) if j>1 else ""),scaleratio=1,row=1,col=j)
        z.update_layout(coloraxis=dict(colorscale="Viridis",cmin=0,colorbar=dict(title="Radial (m)")));charts.append(z)
        # Local along-line depth gradient, not a full 2D seabed slope.
        z=self.plot("Node offset vs local along-line depth gradient")
        d=np.hypot(f.pp_x.diff(),f.pp_y.diff());slope=np.degrees(np.arctan2(f.dep_depth.diff().abs(),d.where(d>0)))
        for k,label,a,c,kind in SPECS[:3]:
            ok=slope.notna()&f[k+"_dr"].notna()
            if ok.any():z.add_trace(go.Scatter(x=slope[ok].tolist(),y=f.loc[ok,k+"_dr"].tolist(),customdata=f.loc[ok,"Station"].tolist(),mode="markers",name=label,hovertemplate="Station %{customdata}<br>Along-line gradient %{x:.2f}°<br>Radial %{y:.2f} m<extra>%{fullData.name}</extra>"))
        z.update_xaxes(title="Local along-line depth gradient (°)");z.update_yaxes(title="Radial offset (m)");charts.append(z)
        return charts
    def nav_relationships(self):
        figures=[]
        for s in self.streams:
            q=s["q"];z=self.plot(s["rov"]+" · navigation residual relationships",1,3,["Water depth","Horizontal vessel–INS distance","ROV speed"],height=430)
            for j,(k,label) in enumerate((("depth","Depth (m)"),("range","Horizontal distance (m)"),("sog","Speed (kn)")),1):
                ok=q.r.notna()&q[k].notna()
                # time-series QC preserves extrema; these optional scatter plots use evenly spaced points.
                p=q.loc[ok].iloc[::max(1,math.ceil(ok.sum()/6000))]
                if len(p):z.add_trace(go.Scatter(x=p[k].tolist(),y=p.r.tolist(),customdata=[text_dt(t) for t in p.t],mode="markers",marker=dict(size=4,opacity=.55),name=label,showlegend=False,hovertemplate="%{customdata} UTC<br>%{x:.2f}<br>Radial %{y:.3f} m<extra></extra>"),row=1,col=j)
                z.update_xaxes(title_text=label,row=1,col=j);z.update_yaxes(title_text="2D offset (m)",row=1,col=j)
            figures.append(z)
        return figures
    def event_plots(self):
        z=self.plot("Per-station BlackBox residuals",3,1,["2D RMS / P95 / maximum","Valid observations (%)","Depth difference RMS"],True)
        for phase in ("Deployment","Recovery"):
            es=sorted([e for e in self.matches if e["phase"]==phase],key=lambda e:float(e["station"]))
            x=[float(e["station"]) for e in es]
            for name,k in (("RMS","rms"),("P95","p95"),("Max","max")):self.trace(z,x,[e[k] for e in es],phase+" "+name,1)
            self.trace(z,x,[100*e["valid"]/e["total"] if e["total"] else np.nan for e in es],phase,2)
            self.trace(z,x,[e["dz"] for e in es],phase+" ΔDepth RMS",3)
        if self.o["qc_nav_limit"]:z.add_hline(y=self.o["qc_nav_limit"],line_dash="dash",line_color=RED,row=1,col=1)
        z.update_yaxes(title="m",row=1,col=1);z.update_yaxes(title="%",row=2,col=1);z.update_yaxes(title="m",row=3,col=1);z.update_xaxes(title="Station",row=3,col=1)
        c=self.plot("Node positioning vs local navigation quality",1,2,["Deployment / recovery vs preplot","First Break vs event position"],height=470)
        for phase in ("Deployment","Recovery"):
            es=[e for e in self.matches if e["phase"]==phase and pd.notna(e["rms"])]
            for j,k in enumerate(("dep_pp" if phase=="Deployment" else "rcv_pp","fb_dep" if phase=="Deployment" else "fb_rcv"),1):
                vals=[(e,self.f.loc[e["i"],k+"_dr"]) for e in es];vals=[(e,v) for e,v in vals if pd.notna(v)]
                if vals:c.add_trace(go.Scatter(x=[e["rms"] for e,v in vals],y=[v for e,v in vals],customdata=[e["station"] for e,v in vals],mode="markers",name=phase,legendgroup=phase,showlegend=j==1,hovertemplate="Station %{customdata}<br>Navigation RMS %{x:.3f} m<br>Node offset %{y:.3f} m<extra>%{fullData.name}</extra>"),row=1,col=j)
                c.update_xaxes(title_text="INS / USBL RMS (m)",row=1,col=j);c.update_yaxes(title_text="Node offset (m)",row=1,col=j)
        return [z,c]
    def continuity(self):
        charts=[];rows=[]
        for s in self.streams:
            q=s["q"];valid=q.r.notna();gap=q.gap.dropna();state,count,bad=status(gap,self.o["qc_gap_limit"])
            rows.append([s["vessel"],s["rov"],s["cid"],len(q),int(q.duplicate.sum()),int(valid.sum()),fmt(100*valid.mean()),fmt(gap.median()),fmt(gap.max()),bad if self.o["qc_gap_limit"] is not None and count else "—",state])
            for p in self.pages(q):
                specs=[("Valid XY (0/1)",[("INS and USBL pair valid",p.r.notna().astype(int),BLUE)],None),("Depth gate (0/1)",[("Excluded by depth",p.depth_filter.astype(int),ORANGE)],None),
                       ("Gap (s)",[("Previous observation interval",p.gap,RED)],self.o["qc_gap_limit"]),
                       ("Duplicates (0/1)",[("Duplicate timestamp",p.duplicate.astype(int),ORANGE)],None)]
                charts.append(self.timeplot(s,p,specs,s["rov"]+" · navigation availability",s["events"]))
        return charts,table("Observed data continuity",["Vessel","ROV","Config","Observed rows","Duplicate-time rows","Valid XY","Valid observed %","Median interval (s)","Maximum gap (s)","Gaps above limit","Status"],rows)
    def checks(self):
        if hasattr(self,"_checks"):return self._checks
        rows=[]
        def add(name,source,values,lim,expected=None):
            state,c,bad=status(values,lim,expected);rows.append([name,source,c,fmt(lim),bad if lim is not None and c else "—",fmt(100*bad/c) if lim is not None and c else "—",state])
        for k,label,a,c,kind in SPECS:add(label,"Horizontal radial (m)",self.f[k+"_dr"],self.plimit(kind),self.expected)
        for k,label,a,c,kind in SPECS:
            if c!="pp":add(label,"Absolute ΔDepth (m)",self.f[k+"_dz"],self.o["qc_depth_limit"],self.expected)
        for s in self.streams:
            name=s["rov"]+" · config "+s["cid"];q=s["q"]
            add(name,"INS / USBL radial (m)",q.r,self.o["qc_nav_limit"],len(q))
            add(name,"Depth1 − Depth2 (m)",q.dz,self.o["qc_depth_limit"] if self.o["qc_depth_reference"]=="common" else None,len(q))
            add(name,"Observed data gap (s)",q.gap,self.o["qc_gap_limit"])
        for s in self.vessels:
            q=self.vessel_values(s);add(s["name"]+" · config "+s["cid"],"GNSS2 − GNSS1 radial (m)",q.r,self.o["qc_gnss_limit"] if self.o["qc_gnss_reference"]=="common" else None,len(q))
        for phase in ("Deployment","Recovery"):
            es=[e for e in self.matches if e["phase"]==phase]
            valid=sum(e["valid"]>0 for e in es)
            rows.append([phase+" event coverage",f"Valid matched BlackBox windows (of {len(es)} events)",valid,"—",len(es)-valid if es else "—",fmt(100*(len(es)-valid)/len(es)) if es else "—","NO DATA" if not valid else "WARNING" if valid<len(es) else "PASS"])
        if not self.streams:rows.append(["BlackBox ROV navigation","No named matched observations",0,"—","—","—","NO DATA"])
        if not self.vessels:rows.append(["Vessel GNSS","No named matched observations",0,"—","—","—","NO DATA"])
        self._checks=rows
        return rows
    def section(self,key):
        s={"figures":[],"tables":[],"notes":[]}
        if key=="position_statistics":
            s["tables"]=self.pos_tables()
            s["notes"]=["One unambiguous row per station; first source minus second; 95% covariance ellipse assumes bivariate normal errors; major-axis azimuth clockwise from grid north, modulo 180°. DSR elevations are negative below datum; FB vertical comparisons require the selected verified REC_Z convention. Preplot radial limit is separate from inter-solution limit.",f"Expected stations: {self.expected}; ambiguous / invalid DSR rows excluded: {self.excluded_dsr}."]
        elif key=="position_diagnostics":
            s["figures"]=self.diagnostics();s["notes"]=["Depth source references must agree for meaningful ΔDepth. FB depth shown only when its vertical convention is confirmed. Histogram black dashed line = mean; dotted lines = mean ± sample STD. Spatial plots use one observed radial color range. Along-line gradient is a local proxy based on adjacent deployment depths and planned spacing, not a measured 2D seabed slope."]
        elif key=="qc_compliance":
            rows=self.checks()
            s["cards"]=[(k,sum(r[-1]==k for r in rows)) for k in ("PASS","WARNING","FAIL","NO DATA","NOT EVALUATED")]
            s["headers"]=["Check","Metric","Valid N","Limit","Issues","Issue %","Status"];s["rows"]=rows
            s["notes"]=["PASS = all available measurements within configured limit and full expected matched count where known; WARNING = incomplete matching; FAIL = any above limit; NO DATA = no valid samples; NOT EVALUATED = no verified limit. Issues = above limit or missing matching event windows. These are individual report checks, not client acceptance. Position expected count uses planned or unambiguous DSR stations, whichever is larger. BlackBox observed availability is not expected sampling coverage."]
        elif key=="node_event_qc":
            s["headers"]=["Station","Phase","Status","Timestamp UTC","ROV","Config","Event − PP (m)","FB − event (m)","BB rows","Valid XY","2D RMS","P95","Max","ΔDepth RMS","Max |ΔDepth|","Nearest BB (s)","QC note","DSR comments"]
            s["rows"]=self.event_rows();s["event_data"]=[dict(station=e["station"],phase=e["phase"],timestamp=dt(e["t"]),rov=e["rov"],config=e["config"],window=self.o["qc_event_window"]) for e in self.matches]
            s["figures"]=self.event_plots()
            s["notes"]=[f'BlackBox statistics use ±{self.o["qc_event_window"]} s around each actual event matched by configured ROV name. Overlapping configs are ambiguous, not averaged. Click a station to focus the line map and relevant BlackBox charts (if selected). Depth compliance uses maximum absolute channel difference, not RMS. No interpolation or invented fixes.']
        elif key=="rov_ins_usbl":
            s["tables"]=[self.stream_rows()];s["figures"]=self.nav_plots()+self.nav_relationships()
            s["notes"]=["ΔE and ΔN = USBL minus INS; every valid large residual is retained. Time-series use shared UTC axes and event markers (D deployment, R recovery); min/max sampling affects display only. Relationship plots are optional sampled scatter diagnostics. Depth channels follow configuration labels, not assumed to be INS/USBL. Depth gate and duplicate exclusion affect paired QC metrics."]
        elif key=="rov_depth_motion":
            s["figures"]=self.nav_plots(True)
            s["notes"]=["Depth1 and Depth2 use their project configuration labels. ΔDepth is Depth1 minus Depth2, positive down after the chosen sign convention. QC depth limit applies only with verified common reference. ROV vertical rate uses adjacent valid samples; no interpolated positions."]
        elif key=="vessel_sensor_qc":
            s["figures"],t=self.vessel_plots();s["tables"]=[t]
            s["notes"]=["GNSS2 minus GNSS1. Unless both solutions are explicitly confirmed as reduced to the same reference point, these plots are raw antenna separation, not positioning error, and no pass/fail limit is applied. MRU heading differences wrap to ±180°. Only available fields are plotted."]
        elif key=="bbox_continuity":
            s["figures"],t=self.continuity();s["tables"]=[t]
            s["notes"]=["Valid observed percentage is valid paired observations divided by observed rows; it is not coverage of the expected logging schedule. Gaps are calculated within active event windows from consecutive observations; no expected frequency assumed."]
        elif key=="qc_exceptions":
            rows=[]
            for k,label,a,c,kind in SPECS:
                lim=self.plimit(kind)
                if lim is not None:
                    for i,v in self.f[k+"_dr"].items():
                        if pd.notna(v) and v>lim:rows.append([station_id(self.f.Station.iloc[i]),label,fmt(v),fmt(lim),"FAIL"])
                dlim=self.o["qc_depth_limit"]
                if dlim is not None:
                    for i,v in self.f[k+"_dz"].items():
                        if pd.notna(v) and abs(v)>dlim:rows.append([station_id(self.f.Station.iloc[i]),label+" · ΔDepth",fmt(v),fmt(dlim),"FAIL"])
            s["tables"]=[table("Node positioning exceedances",["Station","Comparison","Value (m)","Limit (m)","Status"],rows),table("Checks needing review",["Check","Metric","Valid N","Limit","Above","Above %","Status"],[r for r in self.checks() if r[-1]!="PASS"]),table("Events needing review",["Station","Phase","Status","Timestamp UTC","ROV","Config","Event − PP (m)","FB − event (m)","BB rows","Valid XY","2D RMS","P95","Max","ΔDepth RMS","Max |ΔDepth|","Nearest BB (s)","QC note","DSR comments"],[r for r in self.event_rows() if r[2]!="PASS"])]
            s["notes"]=["An empty exceedance list does not establish compliance when data or limits are missing. Review the incomplete and unassessed checks."]
        if key in BBOX_KEYS:
            s["notes"].append(f"Scope: per configured ROV and activity phase/day, first to last DSR event ±{self.o['qc_event_window']} s; gaps between separate scope windows excluded from gap statistics. {self.excluded_dsr} DSR rows excluded for invalid or ambiguous station IDs.")
            s["notes"].extend(dict.fromkeys(self.notes))
            if not self.streams:s["notes"].append("No matched named ROV BlackBox data for this receiver line.")
        return s

def radial_summary(f,limit,inter_limit):
    rows=[]
    for key,label,_ in u.SPEC:
        v=f[key+"_dr"].dropna()
        lim=limit if key in ("dep_pp","rcv_pp","rec_pp") else inter_limit
        rows.append([label,len(v),u.fmt(v.mean()),u.fmt(v.quantile(.5)),u.fmt(v.quantile(.95)),u.fmt(v.max()),int((v>lim).sum()) if lim is not None and len(v) else "—"])
    return rows
