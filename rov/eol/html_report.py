"""Offline interactive companion to the unified EOL report.

Uses the same read-only queries, coordinate conventions and section keys as
the PDF. Data-native Plotly charts are embedded once and rendered on demand.
"""
from pathlib import Path
import base64
import html
import json
import math
import re
import tempfile
import zipfile
import numpy as np
import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from plotly.offline import get_plotlyjs
from . import unified_reportlab as u
from . import reportlab_base_v1 as b
from .line_map import build_line_map, wrap_map, CSS_LINE_MAP, SCRIPT_LINE_MAP

# SWL_EOL_LINE_MAP_V4
# SWL_EOL_ADVANCED_HTML_V6
# SWL_EOL_HTML_PERFORMANCE_V7
# SWL_EOL_GRAPHICS_V8
from .html_graphics import graphics_options, check_bokeh, pick_backend, bokeh_scripts, graphics_script
from time import perf_counter
from .html_qc_performance import sample_time_series, add_event_markers
from . import html_qc as qc
from .html_qc_ui import CSS_QC, SCRIPT_QC

COLORS=u.COLORS
BLUE="#002060"
PP=("PreplotEasting","PreplotNorthing")
DEP=("PrimaryEasting","PrimaryNorthing")
SEC=("SecondaryEasting","SecondaryNorthing")
REC=("PrimaryEasting1","PrimaryNorthing1")
METRICS=[("dx","ΔE"),("dy","ΔN"),("il","In-line"),("xl","Cross-line"),("dr","Radial")]

def esc(x):return html.escape(b.text(x),quote=True)
def js(x):return json.dumps(x,ensure_ascii=False,allow_nan=False).replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
def safe_plot_json(fig):return fig.to_json().replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
def clean(s):return b.numeric(pd.DataFrame({"v":s}),"v")
def pair(df,cols):return b.pair(df,*cols)
def label_station(s):return str(int(s)) if pd.notna(s) and s==int(s) else str(s)

def chart(title,rows=1,cols=1,subtitles=None,shared=False,height=None,polar=False):
    if polar: f=go.Figure()
    else:f=make_subplots(rows=rows,cols=cols,subplot_titles=subtitles,shared_xaxes=shared,vertical_spacing=min(.08,.22/max(rows,1)))
    f.update_layout(title=dict(text=html.escape(title),font=dict(size=18,color=BLUE)),
       template="plotly_white",height=height or max(390,rows*245+130),margin=dict(l=60,r=36,t=68,b=68),
       colorway=COLORS,font=dict(family="Arial, sans-serif",size=12,color="#263b54"),
       legend=dict(orientation="h",y=-.16,x=0,groupclick="togglegroup"),hovermode="closest",
       paper_bgcolor="white",plot_bgcolor="white",autosize=True)
    return f

def line_trace(fig,x,y,name,row=1,col=1,group=None,show=True,stations=None,mode="lines+markers",time=False,limit_points=0):
    x=pd.Series(x).reset_index(drop=True);y=pd.Series(y).reset_index(drop=True)
    if len(y)==0 or not y.notna().any():return
    name=html.escape(str(name));group=html.escape(str(group or name))
    if time:
        x,y,sampled=sample_time_series(x,y,limit_points)
        # Keep compact ISO timestamps and the V6 JSON list format for offline Plotly.
        x=np.char.rstrip(np.char.rstrip(np.datetime_as_string(x,unit="ns"),"0"),".").tolist()
        y=y.tolist()
        if sampled:name+=" (min/max sampled)"
    source_color={"Preplot":"#808080","Primary":"#2563eb","Deployment":"#2563eb","Primary deployment":"#2563eb","Secondary":"#9333ea","Secondary deployment":"#9333ea","Recovery":"#e67e22","Primary recovery":"#e67e22","Secondary recovery":"#16a34a","First break":"#dc2626","First Break":"#dc2626"}
    matching=next((t for t in fig.data if t.legendgroup==group and hasattr(t,"line") and t.line.color),None)
    color=matching.line.color if matching is not None else source_color.get(name,COLORS[len({t.legendgroup for t in fig.data})%len(COLORS)])
    fig.add_trace(go.Scatter(x=x,y=y,name=name,legendgroup=group,showlegend=show,
        mode=mode,marker=dict(size=5,color=color),line=dict(width=1.5,color=color),
        connectgaps=False,customdata=stations,hovertemplate="%{x}<br>%{y:.3f}<extra>%{fullData.name}</extra>"),row=row,col=col)

def xy_trace(fig,x,y,name,station=None,row=1,col=1,mode="markers",size=7,showlegend=True,group=None):
    x=pd.Series(x);y=pd.Series(y);ok=x.notna()&y.notna()
    if not ok.any():return
    vals=None if station is None else pd.Series(station,index=x.index)[ok].astype(str)
    fig.add_trace(go.Scatter(x=x[ok],y=y[ok],mode=mode,name=html.escape(str(name)),legendgroup=group or str(name),
      showlegend=showlegend,marker=dict(size=size),line=dict(width=1),customdata=vals,
      hovertemplate=("Station %{customdata}<br>" if station is not None else "")+"E / ΔE: %{x:.3f} m<br>N / ΔN: %{y:.3f} m<extra>%{fullData.name}</extra>"),row=row,col=col)

def equal(fig,row=1,col=1,cols=1):
    idx=(row-1)*cols+col
    fig.update_yaxes(scaleanchor="x"+(str(idx) if idx>1 else ""),scaleratio=1,row=row,col=col)

def qc_circle(fig,limit,row=1,col=1):
    if limit:fig.add_shape(type="circle",x0=-limit,y0=-limit,x1=limit,y1=limit,line=dict(color="#b33847",dash="dash"),row=row,col=col)

def station_panels(f,specs,metrics,title,limit=None):
    z=chart(title,len(metrics),1,[name for _,name in metrics],True)
    for row,(m,name) in enumerate(metrics,1):
        for k,label,_ in specs:
            line_trace(z,f.Station,f[k+"_"+m],label,row,show=row==1)
        if m=="dr" and limit:z.add_hline(y=limit,line_dash="dash",line_color="#b33847",row=row,col=1)
        z.update_yaxes(title_text=name+" (m)",row=row,col=1,zeroline=True)
    z.update_xaxes(title_text="Station",row=len(metrics),col=1)
    z.update_layout(hovermode="x unified");return z

def scatter_comparison(f,k,title,rovcol,limit):
    z=chart(title)
    v=f.dropna(subset=[k+"_dx",k+"_dy"])
    for rov,part in v.groupby(v[rovcol].fillna("Unknown").astype(str)):
        xy_trace(z,part[k+"_dx"],part[k+"_dy"],rov,part.Station)
    if len(v):
        mx,my=v[k+"_dx"].mean(),v[k+"_dy"].mean()
        z.add_trace(go.Scatter(x=[mx],y=[my],mode="markers",name="Mean offset",marker=dict(symbol="cross",size=13,color="#111827")),row=1,col=1)
        if len(v)>2:
            cov=np.cov(v[[k+"_dx",k+"_dy"]].to_numpy().T)
            if np.isfinite(cov).all():
                val,vec=np.linalg.eigh(cov);t=np.linspace(0,2*np.pi,181)
                ellipse=vec@np.diag(np.sqrt(5.991*np.maximum(val,0)))@np.array([np.cos(t),np.sin(t)])
                z.add_trace(go.Scatter(x=ellipse[0]+mx,y=ellipse[1]+my,mode="lines",name="95% covariance ellipse",line=dict(dash="dash")),row=1,col=1)
    qc_circle(z,limit);equal(z)
    z.update_xaxes(title="ΔE (m)");z.update_yaxes(title="ΔN (m)")
    return z

def cdf_box(f,k,title,limit):
    z=chart(title,1,2,["ECDF of absolute offsets","Signed offsets"],height=490)
    for i,(m,name) in enumerate(METRICS):
        vals=f[k+"_"+m].dropna().to_numpy()
        if not len(vals):continue
        a=np.sort(np.abs(vals));p=100*np.arange(1,len(a)+1)/len(a)
        z.add_trace(go.Scatter(x=a,y=p,mode="lines",line=dict(shape="hv",color=COLORS[i]),name=name,legendgroup=name),row=1,col=1)
        z.add_trace(go.Box(y=vals,name=name,legendgroup=name,showlegend=False,boxmean=True,boxpoints="outliers",marker_color=COLORS[i]),row=1,col=2)
    for p in (50,95):z.add_hline(y=p,line_dash="dot",line_color="#8c98a6",row=1,col=1)
    if limit:z.add_vline(x=limit,line_dash="dash",line_color="#b33847",row=1,col=1)
    z.update_xaxes(title_text="Absolute offset (m)",row=1,col=1);z.update_yaxes(title_text="Cumulative (%)",range=[0,102],row=1,col=1)
    z.update_yaxes(title_text="Offset (m)",row=1,col=2)
    return z

def directional(f,k,title):
    z=chart(title,polar=True,height=450);v=f.dropna(subset=[k+"_az",k+"_dr"])
    if len(v):
        bins=(v[k+"_az"]//10).astype(int)
        means=v.groupby(bins)[k+"_dr"].mean().reindex(range(36))
        counts=bins.value_counts().reindex(range(36),fill_value=0)
        z.add_trace(go.Barpolar(theta=np.arange(5,360,10),r=means.fillna(0),width=[10]*36,name="Mean offset",
          marker=dict(color=100*counts/len(v),colorscale="Blues",showscale=True,colorbar=dict(title="% nodes")),
          customdata=np.column_stack([counts,100*counts/len(v)]),hovertemplate="Sector %{theta}°<br>Mean %{r:.3f} m<br>Nodes %{customdata[0]} (%{customdata[1]:.1f}%)<extra></extra>"))
    z.update_layout(polar=dict(angularaxis=dict(direction="clockwise",rotation=90),radialaxis=dict(ticksuffix=" m")));return z

def polar_plot(f,k,title,rovcol):
    z=chart(title,polar=True,height=470);v=f.dropna(subset=[k+"_az",k+"_dr"])
    for rov,part in v.groupby(v[rovcol].fillna("Unknown").astype(str)):
        z.add_trace(go.Scatterpolar(theta=part[k+"_az"],r=part[k+"_dr"],mode="markers",name=html.escape(rov),
          customdata=part.Station,hovertemplate="Station %{customdata}<br>Azimuth %{theta:.1f}°<br>Radial %{r:.3f} m<extra>%{fullData.name}</extra>"))
    z.update_layout(polar=dict(angularaxis=dict(direction="clockwise",rotation=90),radialaxis=dict(ticksuffix=" m")));return z

class EOLHTMLReportGenerator(u.EOLUnifiedReportGenerator):
    def __init__(self,db_path,request_user=None,options=None):
        super().__init__(db_path,request_user,options)
        old=self.run_dir;self.run_dir=old.parent.parent/"EOL_HTML"/old.name;self.run_dir.mkdir(parents=True,exist_ok=False)
        old.rmdir()
    def selected(self):return qc.clean_selection(self.options.get('sections',[]))
    def build_zip_for_lines(self,lines):
        out=self.run_dir/"EOL_HTML_Reports.zip"
        with zipfile.ZipFile(out,"w",zipfile.ZIP_DEFLATED) as z:
            for line in lines:
                p=Path(self.build_line_report(line));z.write(p,p.name)
        return str(out)
    def bbox_groups(self,df):
        dep=b.times(df,"TimeStamp").dt.tz_localize(None);rec=b.times(df,"TimeStamp1").dt.tz_localize(None)
        ev=pd.concat([dep,rec]).dropna()
        if ev.empty:return []
        days=set(ev.dt.floor("D"))|set((ev-pd.Timedelta(minutes=10)).dt.floor("D"))|set((ev+pd.Timedelta(minutes=10)).dt.floor("D"))
        prefixes=sorted({d.strftime(fmt) for d in days for fmt in ("%Y-%m-%d","%d/%m/%Y","%d-%m-%Y")})
        if self.read("SELECT name FROM sqlite_master WHERE type='table' AND name='BlackBox'").empty:return []
        chunks=[]
        cfg_columns={str(v).casefold() for v in self.read("PRAGMA table_info(BBox_Configs_List)")["name"]}
        depth_select="".join(", cfg."+k if k.casefold() in cfg_columns else ", NULL AS "+k for k in ("Depth1_name","Depth2_name"))
        for i in range(0,len(prefixes),75):
            pp=prefixes[i:i+75];where=" OR ".join("bb.TimeStamp >= ? AND bb.TimeStamp < ?" for _ in pp)
            args=[x for prefix in pp for x in (prefix,prefix+"~")]
            chunks.append(self.read("SELECT bb.*, bf.Config_FK AS SWL_Config_FK, cfg.Vessel_name, cfg.rov1_name, cfg.rov2_name, cfg.gnss1_name, cfg.gnss2_name"+depth_select+" FROM BlackBox bb LEFT JOIN BlackBox_Files bf ON bf.ID=bb.File_FK LEFT JOIN BBox_Configs_List cfg ON cfg.ID=bf.Config_FK WHERE "+where,args))
        bb=pd.concat(chunks,ignore_index=True);bb["T"]=b.times(bb,"TimeStamp").dt.tz_localize(None);bb=bb.dropna(subset=["T"]).sort_values("T")
        from rov.reports.dsr_line_graphics_matplotlib import DSRLineGraphicsMatplotlib
        g=DSRLineGraphicsMatplotlib(str(self.db_path));d=df.copy();d["TimeStamp"]=dep;d["TimeStamp1"]=rec
        groups=[]
        for cid,part in bb.groupby("SWL_Config_FK",dropna=False):
            if part.empty:continue
            cfg=part.iloc[0].to_dict()
            for key in ("Vessel_name","rov1_name","rov2_name","gnss1_name","gnss2_name","Depth1_name","Depth2_name"):
                if pd.isna(cfg.get(key)):cfg[key]=None
            pad=pd.Timedelta(seconds=max(120,int(self.options.get("qc_event_window") or 60)))
            lo=part["T"].min()-pad;hi=part["T"].max()+pad
            active=dep.between(lo,hi)|rec.between(lo,hi)
            if active.any():
                common=g._prepare_bbox_common_dataset(part,d.loc[active],cfg)
                common["qc_raw"]=part
                groups.append((cid,common))
        return groups
    def bbox_matches(self,df,groups):
        dep=b.times(df,"TimeStamp").dt.tz_localize(None);candidates=[]
        for cid,c in groups:
            if pd.isna(cid):continue
            raw=c["bbdata"];cfg=c["cfg_row"]
            for i in (1,2):
                actual=cfg.get(f"rov{i}_name")
                if not actual:continue
                selected=df.get("ROV",pd.Series("",index=df.index)).fillna("").astype(str).str.strip().str.casefold()==str(actual).strip().casefold()
                left=pd.DataFrame({"row":df.index,"T":dep,"de":df[DEP[0]],"dn":df[DEP[1]],"se":df[SEC[0]],"sn":df[SEC[1]]}).loc[selected].dropna(subset=["T"]).sort_values("T")
                right=pd.DataFrame({"BT":raw["T"]});right["be"],right["bn"]=pair(raw,(f"ROV{i}_INS_Easting",f"ROV{i}_INS_Northing"));right["ue"],right["un"]=pair(raw,(f"ROV{i}_USBL_Easting",f"ROV{i}_USBL_Northing"));right=right.loc[~right.BT.duplicated(keep=False)].sort_values("BT")
                if left.empty or right.empty:continue
                m=pd.merge_asof(left,right,left_on="T",right_on="BT",direction="nearest",tolerance=pd.Timedelta(seconds=2)).dropna(subset=["BT"])
                m["gap"]=(m["T"]-m.BT).abs().dt.total_seconds()
                m["primary"]=np.hypot(m.de-m.be,m.dn-m.bn);m["secondary"]=np.hypot(m.se-m.ue,m.sn-m.un);candidates.append(m)
        if not candidates:return pd.DataFrame()
        m=pd.concat(candidates,ignore_index=True);m=m.loc[m.gap==m.groupby("row").gap.transform("min")]
        return m.loc[~m.row.duplicated(keep=False)].set_index("row")
    def bbox_charts(self,groups,key):
        out=[]
        for cid,c in groups:
            bb=c["bbdata"];d=c["dsr_df"];event=pd.concat([d.TimeStamp,d.TimeStamp1]).dropna()
            if event.empty or bb.empty:continue
            # Bucket at the same origin as the PDF; only intervals with activity.
            origin=bb["T"].min().floor("min");hours=max(1,min(int(self.options.get("bbox_hours_per_page",24)),168));span=pd.Timedelta(hours=hours)
            ids=sorted(set(int((t-origin)//span) for t in event if t>=origin))
            for n in ids:
                start=origin+n*span;end=start+span;part=bb.loc[(bb["T"]>=start)&(bb["T"]<end)]
                if part.empty:continue
                if key=="bbox_qc_gnss":
                    specs=[(label,[(f"GNSS1_{suffix}",c["gnss1_label"]),(f"GNSS2_{suffix}",c["gnss2_label"])]) for label,suffix in [("Satellites","NOS"),("Differential age (s)","DiffAge"),("HDOP","HDOP")]]
                else:
                    specs=[(label,[(f"Vessel{suffix}",c["vessel_label"]),(f"ROV1_{suffix}",c["rov1_label"]),(f"ROV2_{suffix}",c["rov2_label"])]) for label,suffix in [("Speed (kn)","SOG"),("Course (°)","COG"),("Heading (°)","HDG")]]
                    specs.extend([(f"MRU {label} (°)",[(f"Vessel_MRU1_{suffix}","MRU1"),(f"Vessel_MRU2_{suffix}","MRU2")]) for label,suffix in [("pitch","PITCH"),("roll","ROLL"),("heading","HDG")] if any(f"Vessel_MRU{i}_{suffix}" in part for i in (1,2))])
                z=chart(f"{c['vessel_label']} · {start:%d %b %H:%M}–{end:%d %b %H:%M} UTC",len(specs),1,[a for a,_ in specs],True)
                for row,(label,cols) in enumerate(specs,1):
                    for col,name in cols:
                        if col in part:line_trace(z,part["T"],b.numeric(part,col),name,row,show=not any(t.legendgroup==html.escape(str(name)) for t in z.data),group=name,mode="lines",time=True,limit_points=12000)
                    z.update_yaxes(title_text=label,row=row,col=1)
                # Add labelled events to first panel, with no implication of a GNSS fix.
                ev=d.loc[d.TimeStamp.between(start,end,inclusive="left")]
                add_event_markers(z,({"t":t,"color":"#bcc8d4"} for t in ev.TimeStamp))
                z.update_xaxes(title_text="UTC timestamp",row=len(specs),col=1);z.update_layout(hovermode="x unified")
                if len(z.data):out.append(z)
        return out
    def build_line_report(self,line):
        line=str(line).strip()
        if not re.fullmatch(r"-?\d+",line):raise ValueError("Receiver line must be an integer")
        started=perf_counter();timings={}
        chosen=self.selected()
        if not chosen:raise ValueError("No EOL sections selected.")
        df=self.read("SELECT * FROM DSR WHERE Line=? ORDER BY Station",(int(line),))
        for cols in (PP,DEP,SEC,REC,("SecondaryEasting1","SecondaryNorthing1")):df[cols[0]],df[cols[1]]=pair(df,cols)
        df["Station"]=b.numeric(df,"Station")
        # Current project preplot is authoritative when available. Do not silently
        # mix updated coordinates with stale/ambiguous DSR copies.
        pp_current=self.optional("SELECT Point,X,Y FROM RPPreplot WHERE Line=?",(int(line),))
        if not pp_current.empty:
            pp_current["Point"]=b.numeric(pp_current,"Point")
            good=pp_current.loc[pp_current.Point.notna()&~pp_current.Point.duplicated(keep=False)].copy()
            good["X"],good["Y"]=pair(good,("X","Y"))
            good=good.set_index("Point")
            df[PP[0]]=df.Station.map(good.X);df[PP[1]]=df.Station.map(good.Y)
            pp_source="Current RPPreplot by unique station; absent/ambiguous points omitted."
        else:
            pp_source="No current RPPreplot rows for the line; using DSR-stored preplot coordinates."
        fb=self.optional("SELECT * FROM REC_DB WHERE Line=?",(int(line),))
        f=u.position_frame(df,fb,self.options.get("fb_vertical_mode","omit"))
        limit=self.options.get("radial_limit_override")
        if not limit:
            q=self.optional("SELECT * FROM project_node_qc LIMIT 1")
            if not q.empty:
                val=b.numeric(q,"max_radial_offset").iloc[0]
                if pd.notna(val) and val>0:limit=float(val)
        inter_limit=qc.parse_options(self.options)["qc_inter_limit"]
        # Use identical PDF native table builders, with no PNG-producing section.
        table_keys=[k for k in chosen if k in {"line_summary","dsr_info_table","deployment_summary_statistic","source_summary","position_table","final_comparison","comments"}]
        tick=perf_counter()
        with tempfile.TemporaryDirectory() as t:
            native={s["key"]:s for s in super().build_content(line,df,table_keys,Path(t))} if table_keys else {}
        timings["native tables"]=perf_counter()-tick
        tick=perf_counter()
        groups=[];bb_error=""
        if set(chosen)&({"bbox_qc_gnss","bbox_qc_motion","deployment_single_node_map","deployment_vs_bbox"}|qc.BBOX_KEYS):
            try:groups=self.bbox_groups(df)
            except Exception as e:
                b.LOG.exception("BlackBox unavailable");bb_error=str(e)
        timings["BlackBox read"]=perf_counter()-tick
        tick=perf_counter()
        plan=pp_current;planned=b.numeric(plan,"Point").nunique() if "Point" in plan else 0
        dp=b.times(df,"TimeStamp");rp=b.times(df,"TimeStamp1")
        counts=[("Planned",planned),("Deployed",df.loc[dp.notna(),"Station"].nunique()),("Recovered",df.loc[rp.notna(),"Station"].nunique())]
        fx,fy=pair(fb,("REC_X","REC_Y"));counts.append(("First break",fb.loc[fx.notna()&fy.notna(),"Point"].nunique() if "Point" in fb else 0))
        advanced=qc.AdvancedQC(self,f,df,groups,limit,chart,line_trace,pair,planned,need_bbox=bool(set(chosen)&qc.BBOX_KEYS)) if set(chosen)&qc.ADVANCED_KEYS else None
        timings["full-resolution QC"]=perf_counter()-tick
        sections=[]
        for key in chosen:
            tick=perf_counter()
            s=native.get(key,{"key":key,"title":qc.HTML_SECTIONS[key][1]});s["figures"]=[]
            try:
                charts=s["figures"]
                if key in qc.ADVANCED_KEYS:
                    s.update(advanced.section(key))
                    charts=s["figures"]
                    if bb_error and key in qc.BBOX_KEYS:s["notes"].append("BlackBox load failed: "+bb_error)
                elif key=="executive_summary":
                    s["cards"]=counts
                    s["notes"]=["Counts of unique receiver stations; deployment/recovery require valid timestamps. First break requires valid XY."]
                    s["headers"]=["Comparison (m)","Valid N","Mean","P50","P95","Max","Above limit"];s["rows"]=qc.radial_summary(f,limit,inter_limit)
                elif key in ("qc_dashboard","final_comparison"):
                    if key=="qc_dashboard":
                        s["headers"]=["Comparison (m)","Valid N","Mean","P50","P95","Max","Above limit"];s["rows"]=qc.radial_summary(f,limit,inter_limit)
                    z=chart("Radial positioning statistics",height=420);labels=[a[1] for a in u.SPEC]
                    for stat,fn in (("Mean",lambda s:s.mean()),("P95",lambda s:s.quantile(.95)),("Maximum",lambda s:s.max())):
                        z.add_trace(go.Bar(x=labels,y=[fn(f[k+"_dr"].dropna()) for k,_,_ in u.SPEC],name=stat),row=1,col=1)
                    z.update_layout(barmode="group");z.update_yaxes(title_text="Radial (m)")
                    # Mixed comparisons use different limits; report these in the table, not one misleading reference line.
                    charts.append(z)
                elif key=="project_map":
                    p=self.optional("SELECT Line,Point,X,Y FROM RPPreplot WHERE X IS NOT NULL AND Y IS NOT NULL")
                    z=chart("Receiver preplot and measured positions",height=650)
                    if not p.empty:
                        p["X"],p["Y"]=pair(p,("X","Y"));other=p.loc[p.Line!=int(line)]
                        stride=max(1,math.ceil(len(other)/40000));other=other.iloc[::stride]
                        xy_trace(z,other.X,other.Y,"Other receiver lines"+(" (sampled)" if stride>1 else ""),other.Point,size=3)
                    for a,name in (("pp","Preplot"),("dep","Deployment"),("rcv","Recovery"),("fb","First break")):xy_trace(z,f[a+"_x"],f[a+"_y"],name,f.Station)
                    equal(z);z.update_xaxes(title="Easting (m)");z.update_yaxes(title="Northing (m)");charts.append(z)
                elif key=="deployment_primary_secondary":
                    dx,dy,_=b.offsets(df,PP,DEP);sx,sy,_=b.offsets(df,PP,SEC)
                    z=chart("Primary and secondary vs preplot",1,1,height=510)
                    xy_trace(z,dx,dy,"Primary",df.Station);xy_trace(z,sx,sy,"Secondary",df.Station);equal(z);qc_circle(z,limit)
                    z.update_xaxes(title="ΔE (m)");z.update_yaxes(title="ΔN (m)");charts.append(z)
                    z=chart("Easting and northing distributions",1,2,["ΔE","ΔN"],height=420)
                    for col,series in enumerate(((dx,sx),(dy,sy)),1):
                        for name,vals in zip(("Primary","Secondary"),series):z.add_trace(go.Histogram(x=vals.dropna(),name=name,legendgroup=name,showlegend=col==1,opacity=.6),row=1,col=col)
                    z.update_layout(barmode="overlay");charts.append(z)
                elif key=="deployment_preplot":
                    z=chart("Deployment vs preplot",2,1,["Easting offset (m)","Northing offset (m)"],True)
                    for name,cols in (("Primary",DEP),("Secondary",SEC)):
                        de,dn,_=b.offsets(df,PP,cols)
                        line_trace(z,df.Station,de,name,1);line_trace(z,df.Station,dn,name,2,show=False)
                    z.update_xaxes(title_text="Station",row=2,col=1);charts.append(z)
                elif key=="deployment_water_depth":
                    a=b.numeric(df,"PrimaryElevation").where(df[DEP[0]].notna());v=b.numeric(df,"SecondaryElevation").where(df[SEC[0]].notna())
                    a=a.where(a!=0);v=v.where(v!=0)
                    z=chart("Measured elevation and signed difference",2,1,["Primary − secondary (m)","Elevation (m)"],True)
                    z.add_trace(go.Bar(x=df.Station,y=a-v,name="ΔZ"),row=1,col=1)
                    line_trace(z,df.Station,a,"Primary",2);line_trace(z,df.Station,v,"Secondary",2)
                    z.update_xaxes(title_text="Station",row=2,col=1);charts.append(z)
                elif key in ("bbox_qc_gnss","bbox_qc_motion"):
                    charts.extend(self.bbox_charts(groups,key))
                    s["notes"]=["UTC timestamps; windows containing node activity only. Long time series preserve bin minima/maxima for display (legend indicates sampling); gaps are not joined."] if charts else ["No BlackBox data available for this line."+(" "+bb_error if bb_error else "")]
                elif key=="deployment_single_node_map":
                    pp=self.optional("SELECT Point,X,Y FROM RPPreplot WHERE Line=? ORDER BY Point",(int(line),))
                    fig,station_data=build_line_map(line,df,pp,fb,groups,limit)
                    if any(rec["x"] is not None for rec in station_data["stations"]) or any(t.meta and t.meta.get("kind") in {"preplot","dsr","track"} for t in fig.data):
                        charts.append(fig);s["line_map"]=station_data
                    s["notes"]=["Select a station to zoom on the single line map; Whole line restores the overview. Circles and zoom radius are display settings only. BlackBox tracks use the configured deployment ROV and ±2 minutes around each node; missing or invalid XY pairs are omitted."] if charts else ["No valid coordinates available for the receiver line."]
                elif key=="deployment_vs_bbox":
                    m=self.bbox_matches(df,groups)
                    if m.empty:s["notes"]=["No unambiguous ROV-name and time matches within ±2 s UTC."]
                    else:
                        a=m.primary.reindex(df.index);v=m.secondary.reindex(df.index)
                        s["headers"]=["Comparison (m)","N","Mean","Median","P95","Max"];s["rows"]=[["DSR primary vs BB INS",*b.stats(a)],["DSR secondary vs BB USBL",*b.stats(v)]]
                        s["notes"]=[f"Matched DSR records: {len(m)} of {int(dp.notna().sum())}; nearest sample within ±2 s UTC, configured ROV-name match."]
                        z=chart("Deployment vs BlackBox radial offset")
                        line_trace(z,df.Station,a,"Primary / INS");line_trace(z,df.Station,v,"Secondary / USBL");z.update_xaxes(title="Station");z.update_yaxes(title="Radial (m)");charts.append(z)
                elif key=="recovery_qc_package":
                    _,_,a=b.offsets(df,PP,REC);_,_,v=b.offsets(df,DEP,REC)
                    s["headers"]=["Comparison (m)","N","Mean","Median","P95","Max"];s["rows"]=[["Recovery vs preplot",*b.stats(a)],["Recovery vs deployment",*b.stats(v)]]
                    z=chart("Recovery radial offsets");line_trace(z,df.Station,a,"Recovery vs preplot");line_trace(z,df.Station,v,"Recovery vs deployment")
                    z.update_xaxes(title="Station");z.update_yaxes(title="Radial (m)");charts.append(z)
                elif key in ("xy_preplot","xy_cross"):
                    charts.extend(scatter_comparison(f,k,title,rov,limit if key=="xy_preplot" else inter_limit) for k,title,rov in (u.SPEC[:3] if key=="xy_preplot" else u.SPEC[3:]) if f[k+"_dr"].notna().any())
                elif key=="station_offsets":
                    z=station_panels(f,u.SPEC[:3],METRICS[:2],"Station coordinate offsets",limit);charts.append(z)
                    z=chart("Water depth (magnitude; no tidal correction)")
                    for col,name in (("dep_z","Deployment"),("rcv_z","Recovery"),("fb_z","First break")):line_trace(z,f.Station,f[col].abs(),name)
                    z.update_yaxes(title="Depth (m)");z.update_xaxes(title="Station");charts.append(z)
                elif key=="il_xl_radial":charts.append(station_panels(f,u.SPEC[:3],METRICS[2:],"In-line, cross-line and radial offsets",limit))
                elif key=="recdb_cross":
                    charts.append(station_panels(f,u.SPEC[4:],(METRICS[0],METRICS[1],METRICS[-1]),"First break vs deployment and recovery",inter_limit))
                    if f.fb_z.notna().any():
                        z=chart("First-break elevation differences");line_trace(z,f.Station,f.fb_z-f.dep_z,"FB − deployment");line_trace(z,f.Station,f.fb_z-f.rcv_z,"FB − recovery");z.update_yaxes(title="ΔZ (m)");z.update_xaxes(title="Station");charts.append(z)
                elif key=="cdf_boxplots":charts.extend(cdf_box(f,k,title,limit if k in ("dep_pp","rcv_pp","rec_pp") else inter_limit) for k,title,_ in u.SPEC if f[k+"_dr"].notna().any())
                elif key=="heatmaps":
                    z=chart("Radial offset by station",height=400)
                    z.add_trace(go.Heatmap(x=f.Station,y=[title for _,title,_ in u.SPEC],z=[f[k+"_dr"].tolist() for k,_,_ in u.SPEC],
                        colorscale="Viridis",zmin=0,colorbar=dict(title="m"),hovertemplate="Station %{x}<br>%{y}<br>%{z:.3f} m<extra></extra>"),row=1,col=1)
                    charts.append(z)
                    z=chart("Water depth profile");line_trace(z,f.Station,f.dep_z.abs(),"Deployment");line_trace(z,f.Station,f.rcv_z.abs(),"Recovery");line_trace(z,f.Station,f.fb_z.abs(),"First break");z.update_yaxes(title="Depth (m)");charts.append(z)
                    s["notes"]=["Heatmap uses the observed range, not one shared tolerance across different comparisons. Hover shows the original values."]
                elif key=="directional":charts.extend(directional(f,k,title) for k,title,_ in u.SPEC if f[k+"_az"].notna().any())
                elif key=="polar":charts.extend(polar_plot(f,k,title,rov) for k,title,rov in u.SPEC if f[k+"_az"].notna().any())
                # Don't display empty Plotly frames as if data existed.
                s["figures"]=[z for z in charts if any(trace_has_data(t) for t in z.data)]
                if charts and not s["figures"]:s.setdefault("notes",[]).append("No valid measurements available for the selected charts.")
                if not (s["figures"] or s.get("headers") or s.get("tables") or s.get("notes") or s.get("cards")):s["notes"]=["No valid data available for this section."]
            except Exception as e:
                b.LOG.exception("HTML EOL section %s failed",key);s["notes"]=[f"Section generation failed: {type(e).__name__}: {e}"];s["figures"]=[]
            sections.append(s)
            timings[key]=perf_counter()-tick
        tick=perf_counter()
        out=self.run_dir/f"EOL_Line_{line}.html"
        temp=out.with_suffix(".tmp");temp.write_text(render_html({**self.metadata(line),"qc_options":qc.parse_options(self.options),"preplot_source":pp_source,"graphics_options":graphics_options(self.options)},sections,limit),encoding="utf-8");temp.replace(out)
        timings["HTML render/write"]=perf_counter()-tick
        total=perf_counter()-started
        slow=", ".join(f"{k}={v:.2f}s" for k,v in sorted(timings.items(),key=lambda i:-i[1])[:8])
        b.LOG.info("EOL HTML line %s generated in %.2fs (%s)",line,total,slow)
        print(f"[EOL HTML] Line {line}: {total:.2f}s; {slow}",flush=True)
        return str(out)

def trace_has_data(t):
    # Ignore all-NaN arrays; preserve numeric zero offsets.
    for attr in (("x",) if t.type=="histogram" else ("y","r","z")):
        v=getattr(t,attr,None)
        if v is not None:
            try:return bool(pd.notna(np.asarray(v,dtype=object)).any())
            except (TypeError,ValueError):return len(v)>0
    return False

CSS="""
:root{--navy:#002060;--ink:#263b54;--muted:#64748b;--border:#d7e0ea;--bg:#f1f5f9}*{box-sizing:border-box}html{scroll-behavior:smooth}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 Arial,sans-serif}a{color:inherit;text-decoration:none}button,input{font:inherit}button{cursor:pointer;background:white;border:1px solid #c9d5e3;border-radius:5px;padding:6px 10px;color:var(--navy)}button:hover{background:#eaf2f8}.top{position:sticky;top:0;z-index:30;display:flex;align-items:center;gap:18px;padding:12px 24px;background:var(--navy);color:white;box-shadow:0 2px 6px #0002}.top strong{font-size:18px}.top .project{font-size:12px;opacity:.85;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.top .right{margin-left:auto;display:flex;gap:8px;flex-shrink:0}.shell{display:grid;grid-template-columns:275px minmax(0,1fr);max-width:1900px;margin:auto}.nav{position:sticky;top:62px;height:calc(100vh - 62px);overflow:auto;background:#fff;padding:22px 15px;border-right:1px solid var(--border)}.nav h2{font-size:13px;text-transform:uppercase;color:var(--navy);margin:0 0 12px}.nav a{display:block;font-size:13px;padding:6px 9px;border-radius:4px}.nav a.sub{padding-left:22px;font-size:12px;color:var(--muted)}.nav a:hover{background:#edf3fa;color:var(--navy)}main{min-width:0;padding:28px;max-width:1500px;width:100%;margin:auto}.cover,.section{background:white;border:1px solid var(--border);border-radius:9px;margin-bottom:22px;padding:24px;box-shadow:0 3px 10px #1f3a5510;scroll-margin-top:78px}.cover{border:2px solid var(--navy);text-align:center;padding:34px}.logo{max-height:76px;max-width:130px;object-fit:contain}.cover h1{color:var(--navy);font-size:30px;margin:10px 0 0}.cover p{margin:6px 0 24px;color:var(--muted)}.meta{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));text-align:left;max-width:850px;margin:auto;gap:0 20px}.meta div{border-bottom:1px solid #e3ebf3;padding:9px 4px;overflow-wrap:anywhere}.meta span{display:block;color:var(--muted);font-size:11px;text-transform:uppercase}.section h2{font-size:20px;color:var(--navy);margin:0 0 15px;border-bottom:1px solid var(--border);padding-bottom:11px}.note{background:#f6f8fb;padding:9px 12px;border-left:3px solid #9db3cc;color:#425870;white-space:pre-wrap}.cards{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:16px}.metric{background:#f8fafc;padding:17px;text-align:center;border:1px solid var(--border);border-radius:7px}.metric strong{display:block;font-size:26px;color:var(--navy)}.metric span{font-size:12px;color:var(--muted)}.tblwrap{overflow:auto;max-height:460px;border:1px solid var(--border);border-radius:5px;margin:8px 0 18px}.tablebar{display:flex;align-items:center;gap:8px;flex-wrap:wrap}.tablebar input{padding:7px 10px;border:1px solid var(--border);border-radius:5px;width:230px;max-width:100%}.tablebar small{margin-left:auto;color:var(--muted)}table{border-collapse:collapse;width:100%;font-size:12px;white-space:nowrap}th,td{padding:8px 10px;text-align:left;border-bottom:1px solid #e6edf4}th{position:sticky;top:0;background:#e8f0f8;color:var(--navy);cursor:pointer;z-index:1}tr:nth-child(even){background:#f8fafc}.plotwrap{border:1px solid #e1e8f0;border-radius:7px;margin:14px 0;background:white;overflow:hidden}.plotbar{display:flex;justify-content:flex-end;padding:7px 10px 0}.plot{min-height:360px;width:100%}.plotwrap:fullscreen{background:white;padding:18px;overflow:auto}.plotwrap:fullscreen .plot{height:calc(100vh - 95px)!important}.plotwrap details>summary{padding:12px;color:var(--navy);cursor:pointer;background:#f8fafc}.placeholder{color:#8292a4;padding:16px}.foot{text-align:center;color:var(--muted);font-size:12px;padding:10px 0 24px}.wide .shell{grid-template-columns:minmax(0,1fr)}.wide .nav{display:none}.wide main{max-width:none}.menu{display:none}@media(max-width:850px){.shell{grid-template-columns:minmax(0,1fr)}.nav{display:none}.cards{grid-template-columns:repeat(2,1fr)}main{padding:10px}.section{padding:14px}.cover{padding:18px}.top{padding:10px;gap:9px}.top .project{display:none}.menu{display:inline-block}.nav.open{display:block;position:fixed;left:0;top:52px;width:270px;height:calc(100vh - 52px);z-index:40;box-shadow:0 5px 20px #0003}.meta{grid-template-columns:1fr}}@media print{.nav,.top,.plotbar,.tablebar{display:none}.shell{display:block}body,main{background:white;padding:0}.section,.cover{box-shadow:none;border:1px solid #ccc;break-inside:avoid}.tblwrap{max-height:none;overflow:visible}.plotwrap{break-inside:avoid}}
"""
SCRIPT=r"""
(()=>{const cfg={responsive:true,displaylogo:false,scrollZoom:true,toImageButtonOptions:{format:'svg',filename:'EOL_plot'}};
function ensurePlotly(){if(window.Plotly)return;const inert=document.getElementById('swl-plotly-source');if(!inert)throw Error('Plotly runtime unavailable');const script=document.createElement('script');script.textContent=inert.textContent;document.head.appendChild(script);inert.remove();if(!window.Plotly)throw Error('Plotly runtime failed to initialize')}
async function draw(el){
 if(el.dataset.state)return;el.dataset.state='pending';const started=performance.now();
 try{
   const p=JSON.parse(el.nextElementSibling.textContent);el.dataset.originalHeight=String(p.layout.height||400);
   if(el.dataset.backend==='bokeh'){
     try{if(!window.SWLBokeh)throw Error('BokehJS unavailable');await window.SWLBokeh.draw(el,p,window.SWLGraphicsSettings.html_webgl);}
     catch(e){console.warn('Bokeh fallback: '+e.message);el.dataset.fallback=e.message;el.dataset.backend='plotly';delete el.swlBokeh;delete el.closest('.plotwrap').dataset.bound;el.style.minHeight=el.dataset.originalHeight+'px';}
   }
   if(el.dataset.backend!=='bokeh'){ensurePlotly();el.innerHTML='';await Plotly.newPlot(el,p.data,p.layout,cfg);}
   el.dataset.state='ready';el.dataset.renderMs=String(Math.round(performance.now()-started));
   if(window.SWLLineMap&&!el.swlBokeh)window.SWLLineMap.bind(el);
   if(window.SWLQC)window.SWLQC.bind(el);
   if(el.closest('.plotwrap')===document.fullscreenElement){if(el.swlBokeh)window.SWLBokeh.resize(el,true);else Plotly.relayout(el,{height:Math.max(400,innerHeight-95)});}
 }catch(e){el.textContent='Chart could not render: '+e.message;el.dataset.state='error';console.error(e);}
}
window.SWLDraw=draw;
window.SWLChartTimings=()=>Array.from(document.querySelectorAll('.plot[data-state="ready"]')).map(p=>({plot:p.id,title:p.swlBokeh?.layout.title?.text||p.layout?.title?.text||'',renderer:p.dataset.backend,render_ms:Number(p.dataset.renderMs),bokeh_backend:p.swlBokeh?[...new Set(p.swlBokeh.panels.map(z=>z.f.output_backend))].join(', '):'',fallback:p.dataset.fallback||''}));
const resizePlot=p=>{if(p.swlBokeh)window.SWLBokeh.resize(p,p.closest('.plotwrap')===document.fullscreenElement);else if(window.Plotly)Plotly.Plots.resize(p)};
if(window.SWLGraphicsSettings.html_lazy_charts!==false){
 const visible=new Set();let draining=false;
 async function drain(){if(draining)return;draining=true;try{while(visible.size){
   const el=[...visible].filter(p=>!p.dataset.state).sort((a,b)=>Math.abs(a.getBoundingClientRect().top)-Math.abs(b.getBoundingClientRect().top))[0];
   if(!el){visible.clear();break;}visible.delete(el);io.unobserve(el);await draw(el);await new Promise(r=>setTimeout(r,0));
 }}finally{draining=false;}}
 const io=new IntersectionObserver(entries=>{for(const e of entries){if(e.isIntersecting&&!e.target.dataset.state)visible.add(e.target);else visible.delete(e.target);}drain();},{rootMargin:'150px'});
 document.querySelectorAll('.plot').forEach(e=>io.observe(e));
}else{
 // Yield between charts so the browser can paint and handle user input.
 (async()=>{for(const el of document.querySelectorAll('.plot')){await draw(el);await new Promise(resolve=>setTimeout(resolve,0));}})();
}
document.querySelectorAll('details').forEach(d=>d.addEventListener('toggle',()=>{if(d.open){const p=d.querySelector('.plot');if(p){draw(p);if(p.dataset.state==='ready')resizePlot(p)}}}));
document.querySelectorAll('[data-expand]').forEach(b=>b.addEventListener('click',async()=>{const w=b.closest('.plotwrap'),p=w.querySelector('.plot');draw(p);try{if(document.fullscreenElement)await document.exitFullscreen();else if(w.requestFullscreen)await w.requestFullscreen();else w.classList.toggle('expanded')}catch(e){p.scrollIntoView({block:'center'})}}));
function resize(){document.querySelectorAll('.plot[data-state="ready"]').forEach(p=>{if(p.offsetWidth)resizePlot(p)})}
document.addEventListener('fullscreenchange',()=>setTimeout(()=>{
 document.querySelectorAll('.plot[data-state="ready"]').forEach(p=>{const w=p.closest('.plotwrap'),height=w===document.fullscreenElement?Math.max(400,innerHeight-(w.hasAttribute('data-line-map')?145:95)):Number(p.dataset.originalHeight||400);if(p.swlBokeh)window.SWLBokeh.resize(p,w===document.fullscreenElement);else if(p.layout.height!==height)Plotly.relayout(p,{height});});resize()
},80));document.getElementById('wide').addEventListener('click',()=>{document.body.classList.toggle('wide');setTimeout(resize,80)});
document.getElementById('menu').addEventListener('click',()=>document.querySelector('.nav').classList.toggle('open'));document.querySelectorAll('.nav a').forEach(a=>a.addEventListener('click',()=>document.querySelector('.nav').classList.remove('open')));
document.querySelectorAll('.tablebox').forEach(box=>{const table=box.querySelector('table'),body=table.tBodies[0],input=box.querySelector('input'),count=box.querySelector('small');
function filter(){const q=input.value.toLowerCase();let n=0;Array.from(body.rows).forEach(r=>{r.hidden=!r.textContent.toLowerCase().includes(q);if(!r.hidden)n++});count.textContent=n+' of '+body.rows.length+' rows'}
input.addEventListener('input',filter);filter();
table.querySelectorAll('th').forEach((h,i)=>h.addEventListener('click',()=>{const dir=h.dataset.dir==='asc'?-1:1;h.dataset.dir=dir===1?'asc':'desc';Array.from(body.rows).sort((a,b)=>{const x=a.cells[i].textContent.trim(),y=b.cells[i].textContent.trim(),nx=Number(x),ny=Number(y);return dir*(x&&y&&Number.isFinite(nx)&&Number.isFinite(ny)?nx-ny:x.localeCompare(y,undefined,{numeric:true}))}).forEach(r=>body.appendChild(r))}));
box.querySelector('[data-csv]').addEventListener('click',()=>{const safe=s=>{s=String(s);if(/^[=+@\-]/.test(s)&&!Number.isFinite(Number(s)))s="'"+s;return '"'+s.replaceAll('"','""')+'"'};const lines=[Array.from(table.tHead.rows[0].cells).map(c=>safe(c.textContent)).join(',')];Array.from(body.rows).filter(r=>!r.hidden).forEach(r=>lines.push(Array.from(r.cells).map(c=>safe(c.textContent)).join(',')));const url=URL.createObjectURL(new Blob([lines.join('\r\n')],{type:'text/csv;charset=utf-8'})),a=document.createElement('a');a.href=url;a.download='EOL_table.csv';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000)})});
})();
"""
def html_table(headers,rows,groups=None,title=None):
    hs=list(headers)
    if groups:
        for start,end,label in groups:
            for i in range(start,end+1):hs[i]=label+" · "+str(hs[i])
    return (f"<h3>{esc(title)}</h3>" if title else "")+'<div class="tablebox"><div class="tablebar"><input type="search" aria-label="Filter table" placeholder="Filter rows…"><button data-csv>Export visible CSV</button><small></small></div><div class="tblwrap"><table><thead><tr>'+''.join(f'<th title="Click to sort">{esc(h)}</th>' for h in hs)+'</tr></thead><tbody>'+''.join('<tr>'+''.join(f'<td>{esc(v)}</td>' for v in row)+'</tr>' for row in rows)+'</tbody></table></div></div>'

def render_html(meta,sections,limit):
    opts_graphics=graphics_options(meta.get("graphics_options",{}));check_bokeh(opts_graphics)
    nav=[];parts=[];n=0;last_chapter=-1;nbokeh=0
    plotly_source=get_plotlyjs()
    # In Bokeh mode delay parsing the large Plotly runtime until first use.
    # Code is already bundled locally, there is no network request.
    plotly_tag='<script id="swl-plotly-source" type="text/plain">'+plotly_source+'</script>' if opts_graphics["html_graphics_engine"]!="plotly" else '<script>'+plotly_source+'</script>'
    settings_js='window.SWLGraphicsSettings='+js(opts_graphics)+';'
    
    for s in sections:
        key=s["key"];num,title=qc.HTML_SECTIONS[key];heading=f"{num} {title}"
        chapter_idx=int(num.split(".")[0])-1
        if chapter_idx!=last_chapter:
            nav.append(f'<div class="chapter">{chapter_idx+1}. {esc(qc.CHAPTERS[chapter_idx][1])}</div>')
            last_chapter=chapter_idx
        nav.append(f'<a href="#{key}" class="{"sub" if "." in num else ""}">{esc(heading)}</a>')
        chunks=[f'<section class="section" id="{key}"><h2>{esc(heading)}</h2>']
        for note in s.get("notes",[]):chunks.append(f'<p class="note">{esc(note)}</p>')
        if s.get("cards"):chunks.append('<div class="cards">'+''.join(f'<div class="metric"><strong>{esc(v)}</strong><span>{esc(k)}</span></div>' for k,v in s["cards"])+'</div>')
        if s.get("event_data"):
            chunks.append('<div class="qc-focusbar"><span id="qc-event-status">Select a station to focus its line map and BlackBox time plots.</span><button id="qc-go-map" disabled>Go to map</button><button id="qc-go-nav" disabled>Go to time plots</button><button id="qc-reset-time">Reset time zoom</button></div><script type="application/json" class="qc-event-data">'+js(s["event_data"])+'</script>')
        if s.get("headers"):chunks.append(html_table(s["headers"],s.get("rows",[])))
        for table in s.get("tables",[]):chunks.append(html_table(table["headers"],table.get("rows",[]),table.get("groups"),table.get("title")))
        for figure in s.get("figures",[]):
            n+=1;payload=safe_plot_json(figure);title=figure.layout.title.text or f"Plot {n}"
            backend=pick_backend(figure,key,opts_graphics);nbokeh+=backend=="bokeh"
            plot_meta=html.escape(js(figure.layout.meta or {}),quote=True)
            content=f'<div class="plot" id="plot-{n}" data-backend="{backend}" data-plot-meta="{plot_meta}" style="min-height:{int(figure.layout.height or 400)}px"><div class="placeholder">Loading interactive plot…</div></div><script type="application/json">{payload}</script>'
            
            if s.get("line_map"):
                chunks.append(wrap_map(content,s["line_map"],js))
            else:
                content='<div class="plotbar"><button data-expand>Expand plot</button></div>'+content
                chunks.append(f'<div class="plotwrap">{content}</div>')
        chunks.append("</section>");parts.extend(chunks)
    logo=""
    if meta.get("logo"):
        try:logo='<img class="logo" alt="TGS" src="data:image/png;base64,'+base64.b64encode(Path(meta["logo"]).read_bytes()).decode()+'">'
        except OSError:pass
    metadata=[("Project",meta.get("project")),("Receiver line",meta.get("line")),("Location",meta.get("location")),("Area",meta.get("area")),("Client",meta.get("client")),("Contractor",meta.get("contractor")),("Vessels",meta.get("vessels")),("EPSG",meta.get("epsg")),("Prepared by",meta.get("prepared_by")),("Generated (UTC)",meta.get("generated")),("Radial QC limit",f"{limit:g} m" if limit else "Not configured")]
    # SWL_EOL_VESSELS_V5
    def cover_value(k,v):
        value=esc(v or "—")
        return value.replace("\n","<br>") if k=="Vessels" else value
    info=''.join(f'<div><span>{esc(k)}</span>{cover_value(k,v)}</div>' for k,v in metadata)
    info+=f'<div><span>Preplot reference</span>{esc(meta.get("preplot_source","—"))}</div>'
    opts=meta.get("qc_options",{})
    settings=[("Inter-solution radial limit",opts.get("qc_inter_limit"),"m"),("INS / USBL radial limit",opts.get("qc_nav_limit"),"m"),("Depth difference limit",opts.get("qc_depth_limit"),"m"),("GNSS limit (verified reference only)",opts.get("qc_gnss_limit"),"m"),("Maximum observation gap",opts.get("qc_gap_limit"),"s"),("ROV minimum depth",opts.get("qc_min_depth"),"m"),("ROV maximum depth",opts.get("qc_max_depth"),"m"),("Event half-window",opts.get("qc_event_window"),"s")]
    for k,v,unit in settings:info+=f'<div><span>{esc(k)}</span>{esc(f"{v:g} {unit}" if v is not None else "Not configured")}</div>'
    # Inline BokehJS only when at least one compatible plot is requested.
    library_tags=plotly_tag+(bokeh_scripts(opts_graphics["html_webgl"]) if nbokeh else "")
    renderers=graphics_script() if nbokeh else ""
    info+=f'<div><span>Graphics engine</span>{esc(opts_graphics["html_graphics_engine"].title())} · {nbokeh} Bokeh / {n-nbokeh} Plotly plots</div>'
    info+=f'<div><span>WebGL allowed / load on demand</span>{"On" if opts_graphics["html_webgl"] and nbokeh else "Off"} / {"On" if opts_graphics["html_lazy_charts"] else "Off"}</div>'
    # Plotly and BokehJS are local inline bundles; no CDN.
    
    return f'<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>EOL Report – Line {esc(meta["line"])}</title><style>{CSS}{CSS_LINE_MAP}{CSS_QC}.swl-bokeh-title{{font-size:16px;font-weight:600;color:#002060;margin:8px 14px}}.swl-bokeh-target{{width:100%;min-width:0}}.plot[data-backend="bokeh"]{{padding:8px;min-height:0}}.plotwrap:fullscreen .plot[data-backend="bokeh"]{{height:auto!important}}</style>{library_tags}</head><body><header class="top"><button class="menu" id="menu">Contents</button><strong>EOL REPORT</strong><span class="project">{esc(meta["project"])} · Line {esc(meta["line"])}</span><div class="right"><button id="wide">Toggle wide view</button></div></header><div class="shell"><nav class="nav"><h2>Contents</h2><a href="#cover">Report overview</a>{"".join(nav)}</nav><main><section class="cover" id="cover">{logo}<h1>END OF LINE REPORT</h1><p>Receiver positioning, deployment, source and recovery QC</p><div class="meta">{info}</div></section><p class="note">Interactive offline report. Zoom / pan with the plot toolbar, hover to inspect values, click legends to hide series, and expand individual plots. Horizontal comparisons use first coordinate source minus second; missing/zero XY and ambiguous duplicate stations excluded from advanced positioning comparisons. No automatic tidal correction.</p>{"".join(parts)}<div class="foot">SeisWebLog · EOL Report · {n} interactive plots</div></main></div><noscript>Enable JavaScript in your browser to view interactive charts. Tables remain available.</noscript><script>{settings_js}{renderers}{SCRIPT_LINE_MAP}{SCRIPT_QC}{SCRIPT}window.SWLQC.init();</script></body></html>'
