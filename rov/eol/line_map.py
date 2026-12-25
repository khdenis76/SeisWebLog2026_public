"""Single, offline Plotly receiver-line map for the EOL HTML report."""
import html
import math
import numpy as np
import pandas as pd
import plotly.graph_objects as go
from . import reportlab_base_v1 as b

PP=("PreplotEasting","PreplotNorthing")
SOURCES=[
    ("Primary deployment",("PrimaryEasting","PrimaryNorthing"),"ROV","TimeStamp","#2563eb","square"),
    ("Secondary deployment",("SecondaryEasting","SecondaryNorthing"),"ROV","TimeStamp","#9333ea","circle-open"),
    ("Primary recovery",("PrimaryEasting1","PrimaryNorthing1"),"ROV1","TimeStamp1","#e67e22","diamond"),
    ("Secondary recovery",("SecondaryEasting1","SecondaryNorthing1"),"ROV1","TimeStamp1","#16a34a","diamond-open"),
]
ROV_COLORS=[("#31884e","#c44349"),("#79b548","#e98b98"),("#00858c","#a85bc2"),("#5674b9","#c78a25")]

def station_id(v):
    if not pd.notna(v):return None
    v=float(v)
    if not math.isfinite(v):return None
    return str(int(v)) if v.is_integer() else format(v,".12g")

def h(v):
    return "" if v is None or pd.isna(v) else html.escape(str(v))

def utc(v):
    return v.strftime("%Y-%m-%d %H:%M:%S.%f").rstrip("0").rstrip(".")+" UTC" if pd.notna(v) else ""

def pair(df,cols):
    return b.pair(df,*cols)

def lookup_points(df,station_col,cols):
    """Map station ID to distinct valid coordinate pairs, not averaged."""
    x,y=pair(df,cols);s=b.numeric(df,station_col)
    points={}
    for st,e,n in zip(s,x,y):
        k=station_id(st)
        if k is not None and pd.notna(e) and pd.notna(n):
            p=(float(e),float(n));points.setdefault(k,set()).add(p)
    return points

def unique(points,k):
    p=points.get(k,set())
    return next(iter(p)) if len(p)==1 else None

def circle_xy(centres,radius):
    xx=[];yy=[];t=np.linspace(0,2*np.pi,49)
    for x,y in centres:
        xx.extend((x+radius*np.cos(t)).tolist()+[None])
        yy.extend((y+radius*np.sin(t)).tolist()+[None])
    return xx,yy

def build_line_map(line,df,preplot,fb,groups,limit):
    """Return a single map and its station index in project grid coordinates.

    Raw DSR fixes remain visible; choose one unambiguous station focus only.
    BlackBox uses the existing ±2 min deployment windows and ROV configuration.
    """
    plan=lookup_points(preplot,"Point",("X","Y"))
    dsr_plan=lookup_points(df,"Station",PP)
    primary=lookup_points(df,"Station",SOURCES[0][1])
    secondary=lookup_points(df,"Station",SOURCES[1][1])
    recover=lookup_points(df,"Station",SOURCES[2][1])
    recover2=lookup_points(df,"Station",SOURCES[3][1])
    first=lookup_points(fb,"Point",("REC_X","REC_Y"))
    stations={station_id(v) for series in (b.numeric(preplot,"Point"),b.numeric(df,"Station"),b.numeric(fb,"Point")) for v in series}
    stations.discard(None)
    centres={};preplot_centres={};records=[]
    for k in sorted(stations,key=float):
        # Official planned coordinates first; DSR preplot is a fallback only.
        pp=unique(plan,k) if k in plan else unique(dsr_plan,k)
        if pp:preplot_centres[k]=pp
        focus=pp;source="Preplot"
        if focus is None and len(plan.get(k,set()))<=1 and len(dsr_plan.get(k,set()))<=1:
            for candidates,label in ((primary,"Primary deployment"),(secondary,"Secondary deployment"),(recover,"Primary recovery"),(recover2,"Secondary recovery"),(first,"First break")):
                if len(candidates.get(k,set()))==1:
                    focus=unique(candidates,k);source=label;break
        if focus:centres[k]=focus
        records.append({"id":k,"x":focus[0] if focus else None,"y":focus[1] if focus else None,"source":source if focus else "Missing or ambiguous coordinates","planned":k in preplot_centres})
    fig=go.Figure()
    fig.update_layout(title=dict(text=f"Line Map: {html.escape(str(line))}",font=dict(size=18,color="#002060")),
        template="plotly_white",height=650,autosize=True,dragmode="pan",hovermode="closest",
        margin=dict(l=82,r=24,t=56,b=58),font=dict(family="Arial, sans-serif",size=12,color="#263b54"),
        legend=dict(x=.995,y=.995,xanchor="right",yanchor="top",bgcolor="rgba(255,255,255,.90)",bordercolor="#d7e0ea",borderwidth=1,
                    itemsizing="constant",groupclick="togglegroup",font=dict(size=11)),
        paper_bgcolor="white",plot_bgcolor="white",uirevision="eol-line-map")
    fig.update_xaxes(title_text="Easting (m)",tickformat=".2f",exponentformat="none",showexponent="none",zeroline=False)
    fig.update_yaxes(title_text="Northing (m)",tickformat=".2f",exponentformat="none",showexponent="none",zeroline=False,scaleanchor="x",scaleratio=1)
    # The official preplot is the marker/label source, including planned-only
    # stations. Conflicting points remain visible but cannot be auto-centred.
    allplan={k:plan[k] if k in plan else dsr_plan[k] for k in set(plan)|set(dsr_plan)}
    px=[];py=[];pk=[]
    for k in sorted(allplan,key=float):
        for x,y in sorted(allplan[k]):px.append(x);py.append(y);pk.append(k)
    def markers(name,x,y,meta,color,symbol="circle",size=7,kind="fixed",visible=True):
        if not x:return
        fig.add_trace(go.Scatter(x=x,y=y,name=html.escape(name),mode="markers",visible=visible,
            marker=dict(color=color,size=size,symbol=symbol,line=dict(width=1)),customdata=meta,
            meta={"kind":kind},hovertemplate="Station %{customdata[0]}<br>E %{x:.3f} m<br>N %{y:.3f} m<br>%{customdata[1]}<extra>%{fullData.name}</extra>"))
    markers("Preplot stations",px,py,[[k,"Planned position"] for k in pk],"#808080",size=6,kind="preplot")
    if preplot_centres:
        r=float(limit) if limit and math.isfinite(float(limit)) and float(limit)>0 else 5.0
        # User-adjustable measurement aid, not a change to project QC.
        cx,cy=circle_xy(preplot_centres.values(),r)
        fig.add_trace(go.Scatter(x=cx,y=cy,mode="lines",name="Preplot radius circles",line=dict(color="#5b9b4d",width=1),
            visible="legendonly",connectgaps=False,hoverinfo="skip",meta={"kind":"circles"}))
    else:r=float(limit) if limit and float(limit)>0 and math.isfinite(float(limit)) else 5.0
    # BlackBox tracks: keep gaps and windows separate, group all samples by
    # configured ROV name and method (with no fake transit between stations).
    track={}
    dep=b.times(df,"TimeStamp").dt.tz_localize(None)
    for _,c in groups:
        raw=c["bbdata"].sort_values("T")
        if raw.empty:continue
        cfg=c.get("cfg_row") or {};times=pd.to_datetime(raw["T"],errors="coerce")
        valid_time=times.notna();raw=raw.loc[valid_time].copy();times=times.loc[valid_time]
        if raw.empty:continue
        raw["_T"]=times;raw=raw.reset_index(drop=True)
        slots={}
        for slot in (1,2):
            name=cfg.get(f"rov{slot}_name")
            if name and pd.notna(name):slots.setdefault(str(name).strip().casefold(),[]).append((slot,str(name).strip()))
        # Do not assign ambiguous duplicate slot names to a node.
        vessel=str(c.get("vessel_label") or cfg.get("Vessel_name") or "Vessel")
        for i,(_,row) in enumerate(df.iterrows()):
            k=station_id(row.get("Station"));t=dep.iloc[i];rov=str(row.get("ROV") or "").strip().casefold()
            if k is None or pd.isna(t) or len(slots.get(rov,[]))!=1:continue
            slot,name=slots[rov][0]
            ta=t-pd.Timedelta(minutes=2);tb=t+pd.Timedelta(minutes=2)
            a=raw["_T"].searchsorted(ta,side="left");z=raw["_T"].searchsorted(tb,side="right")
            part=raw.iloc[a:z]
            if part.empty:continue
            for label,method,cols in ((name,"INS",(f"ROV{slot}_INS_Easting",f"ROV{slot}_INS_Northing")),
                                       (name,"USBL",(f"ROV{slot}_USBL_Easting",f"ROV{slot}_USBL_Northing")),
                                       (vessel,"Vessel track",("VesselEasting","VesselNorthing"))):
                x,y=pair(part,cols)
                if not x.notna().any():continue
                ent=track.setdefault((label,method),[[],[],[]]);diff=part["_T"].diff().dt.total_seconds()
                positive=diff[diff>0];gap=max(10,float(positive.median())*6) if not positive.empty else 10
                for j,(e,n,t2) in enumerate(zip(x,y,part["_T"])):
                    if j and diff.iloc[j]>gap:ent[0].append(None);ent[1].append(None);ent[2].append([k,""])
                    ent[0].append(float(e) if pd.notna(e) else None);ent[1].append(float(n) if pd.notna(n) else None);ent[2].append([k,utc(t2)])
                ent[0].append(None);ent[1].append(None);ent[2].append([k,""])
    rov_names=sorted({name for name,method in track if method!="Vessel track"})
    for (name,method),(x,y,meta) in sorted(track.items(),key=lambda v:(v[0][1]!="Vessel track",v[0][0],v[0][1])):
        color="#7396a6" if method=="Vessel track" else ROV_COLORS[rov_names.index(name)%len(ROV_COLORS)][0 if method=="INS" else 1]
        fig.add_trace(go.Scatter(x=x,y=y,name=html.escape(f"{name} {method}"),mode="lines+markers",connectgaps=False,
             marker=dict(size=3,color=color,symbol="triangle-up" if method=="INS" else "circle"),
             line=dict(color=color,width=1),customdata=meta,meta={"kind":"track"},
             hovertemplate="Station %{customdata[0]}<br>%{customdata[1]}<br>E %{x:.3f} m<br>N %{y:.3f} m<extra>%{fullData.name}</extra>"))
    # Actual point markers retain every valid DSR row (including repeats).
    # Connectors are built within a row only, never across repeated node fixes.
    geometry=[]
    for name,cols,rovcol,timecol,color,symbol in SOURCES:
        x,y=pair(df,cols);ts=b.times(df,timecol);xx=[];yy=[];meta=[]
        for i,(_,row) in enumerate(df.iterrows()):
            k=station_id(row.get("Station"))
            if k is None or pd.isna(x.iloc[i]) or pd.isna(y.iloc[i]):continue
            e,n=float(x.iloc[i]),float(y.iloc[i]);pp=preplot_centres.get(k)
            detail=[f"Node: {h(row.get('Node'))}",f"ROV: {h(row.get(rovcol))}",utc(ts.iloc[i])]
            if pp:detail.append(f"Offset to preplot: {math.hypot(e-pp[0],n-pp[1]):.3f} m")
            comment=row.get("Comments1" if timecol=="TimeStamp1" else "Comments")
            if comment is None:comment=row.get("Comment")
            if pd.notna(comment) and str(comment).strip():detail.append("Comment: "+h(comment))
            xx.append(e);yy.append(n);meta.append([k,"<br>".join(v for v in detail if v)])
        markers(name,xx,yy,meta,color,symbol,8,kind="dsr")
        geometry.append((x,y))
    # FB markers are independent raw solutions (not a coordinate comparison).
    x,y=pair(fb,("REC_X","REC_Y"));fs=b.numeric(fb,"Point");xx=[];yy=[];fm=[]
    for k,e,n in zip(fs,x,y):
        k=station_id(k)
        if k is None or pd.isna(e) or pd.isna(n):continue
        pp=preplot_centres.get(k)
        xx.append(float(e));yy.append(float(n));fm.append([k,"Offset to preplot: %.3f m"%math.hypot(e-pp[0],n-pp[1]) if pp else "First break"])
    markers("First break",xx,yy,fm,"#dc2626","cross",9,kind="dsr")
    for label,ia,ib,color,dash in (("Deployment primary ↔ secondary",0,1,"#7a82c1","solid"),
                                   ("Preplot ↔ primary deployment",None,0,"#755daa","dash"),
                                   ("Preplot ↔ secondary deployment",None,1,"#488cde","dot")):
        xx=[];yy=[]
        for i,k0 in enumerate(df["Station"] if "Station" in df else []):
            k=station_id(k0);pa=preplot_centres.get(k) if ia is None else (geometry[ia][0].iloc[i],geometry[ia][1].iloc[i])
            pb=(geometry[ib][0].iloc[i],geometry[ib][1].iloc[i])
            if pa is None or not all(pd.notna(v) for v in (*pa,*pb)):continue
            xx.extend([float(pa[0]),float(pb[0]),None]);yy.extend([float(pa[1]),float(pb[1]),None])
        if xx:fig.add_trace(go.Scatter(x=xx,y=yy,mode="lines",name=label,line=dict(color=color,width=1.2,dash=dash),connectgaps=False,hoverinfo="skip",meta={"kind":"connector"}))
    if centres:
        fig.add_trace(go.Scatter(x=[],y=[],mode="markers",name="Selected station",showlegend=False,
          marker=dict(color="#002060",size=17,symbol="circle-open",line=dict(width=2.5)),hoverinfo="skip",meta={"kind":"selection"}))
    data={"stations":records,"preplot":[list(p) for p in preplot_centres.values()],"radius":r,"zoom":max(20,min(10000,r*3))}
    return fig,data

CSS_LINE_MAP="""
.line-map-tools{display:flex;align-items:end;gap:10px;flex-wrap:wrap;padding:12px;background:#f7f9fc;border-bottom:1px solid #e2e8f0}
.line-map-tools label{display:flex;flex-direction:column;font-size:11px;color:#52647a;font-weight:bold;gap:3px}
.line-map-tools input[type=number]{width:88px;padding:6px;border:1px solid #c9d5e3;border-radius:4px;color:#263b54;background:white}
.line-map-tools button{min-height:36px}.line-map-tools button[aria-pressed=true]{color:#fff;background:#31734f;border-color:#31734f}
.line-map-main{display:grid;grid-template-columns:minmax(0,1fr) 154px;min-width:0}.line-map-panel{border-left:1px solid #e2e8f0;background:#fafcfe;padding:12px;min-width:0;display:flex;flex-direction:column;gap:8px}
.line-map-panel h3{font-size:13px;color:#002060;margin:0}.line-map-panel small{font-size:11px;color:#64748b}
.line-map-panel input,.line-map-panel select{font:inherit;width:100%;border:1px solid #c9d5e3;border-radius:4px;padding:6px;background:white;color:#263b54}
.line-map-panel select{height:480px;min-height:180px;flex:1 1 auto}.line-map-panel option{padding:5px 7px}.line-map-nav{display:flex;gap:5px}.line-map-nav button{flex:1;padding:5px 4px;font-size:12px}
.line-map-status{border-top:1px solid #e2e8f0;padding:9px 12px;font-size:12px;color:#425870;min-height:37px}.line-map-wrap:fullscreen .line-map-panel select{height:auto;max-height:calc(100vh - 190px)}.line-map-wrap:fullscreen .plot{height:auto!important}
@media(max-width:720px){.line-map-main{grid-template-columns:minmax(0,1fr)}.line-map-panel{border-left:0;border-top:1px solid #e2e8f0}.line-map-panel select{height:145px;min-height:145px}.line-map-tools{gap:7px}}
"""

def wrap_map(content,data,safe_json):
    """Keep plot JSON immediately after plot element for existing lazy renderer."""
    return f'''<div class="plotwrap line-map-wrap" data-line-map>
<div class="line-map-tools">
<button type="button" data-map-reset>Whole line</button>
<label>Zoom radius (m)<input data-map-zoom type="number" min="0.5" max="10000" step="any" value="{data['zoom']:g}"></label>
<label>Point size<input data-map-size type="number" min="2" max="25" step="1" value="8"></label>
<label>Preplot circle (m)<input data-map-radius type="number" min="0.01" max="10000" step="any" value="{data['radius']:g}"></label>
<button type="button" data-map-circles aria-pressed="false">Show circles</button>
<button type="button" data-map-labels aria-pressed="false">Show labels</button>
<button type="button" data-map-legend aria-pressed="true">Hide legend</button>
<button type="button" data-expand>Expand map</button>
</div><div class="line-map-main"><div>{content}</div>
<aside class="line-map-panel"><h3>Select station</h3><input data-map-search type="search" aria-label="Find station" placeholder="Find station…"><div class="line-map-nav"><button type="button" data-map-prev>◀ Prev</button><button type="button" data-map-next>Next ▶</button></div>
<select data-map-stations aria-label="Select station" size="18" disabled></select><small data-map-count></small></aside></div>
<div class="line-map-status" data-map-status role="status">Loading station index…</div><script type="application/json" class="line-map-data">{safe_json(data)}</script></div>'''

SCRIPT_LINE_MAP=r"""
window.SWLLineMap={bind(plot){
const wrap=plot.closest('[data-line-map]');if(!wrap||wrap.dataset.bound)return;wrap.dataset.bound='1';
const data=JSON.parse(wrap.querySelector('.line-map-data').textContent),q=x=>wrap.querySelector('[data-map-'+x+']'),
stations=data.stations,byId=new Map(stations.map(s=>[s.id,s])),list=q('stations'),search=q('search'),status=q('status');
const inds=kind=>plot.data.map((t,i)=>[t,i]).filter(([t])=>t.meta?.kind===kind).map(([,i])=>i);
let active=null,filtered=stations,labels=false,circles=false,legend=true;
function number(el,fallback){const v=Number(el.value);return el.value!==''&&el.checkValidity()&&Number.isFinite(v)?v:fallback}
function toggle(button,on,text){button.setAttribute('aria-pressed',String(on));button.textContent=text}
function refresh(){const term=search.value.trim().toLowerCase();filtered=stations.filter(s=>s.id.toLowerCase().includes(term));list.replaceChildren();for(const s of filtered){const opt=document.createElement('option');opt.value=s.id;opt.textContent=s.id+(s.x===null?' (no XY)':'');opt.disabled=s.x===null;list.appendChild(opt)}list.value=active||'';q('count').textContent=filtered.length+' of '+stations.length+' stations';q('prev').disabled=!filtered.some(s=>s.x!==null);q('next').disabled=q('prev').disabled}
function selection(s){const ix=inds('selection');if(ix.length)Plotly.restyle(plot,{x:[s?[s.x]:[]],y:[s?[s.y]:[]]},ix)}
function zoom(id){const s=byId.get(id);if(!s||s.x===null){status.textContent='No unambiguous coordinates for station '+id;return}active=id;list.value=id;
const r=number(q('zoom'),data.zoom);if(!q('zoom').checkValidity()){q('zoom').reportValidity();return}
const size=plot._fullLayout._size,ratio=Math.max(.05,size.w/Math.max(1,size.h)),rx=r*Math.max(1,ratio),ry=r*Math.max(1,1/ratio);
selection(s);Plotly.relayout(plot,{'xaxis.autorange':false,'yaxis.autorange':false,'xaxis.range':[s.x-rx,s.x+rx],'yaxis.range':[s.y-ry,s.y+ry]});
status.textContent='Station '+id+' · '+s.source+' · E '+s.x.toFixed(3)+' m · N '+s.y.toFixed(3)+' m · zoom ±'+r+' m (short axis)';
}
function move(step){const a=filtered.filter(s=>s.x!==null);if(!a.length)return;const i=a.findIndex(s=>s.id===active);const j=i<0?(step>0?0:a.length-1):Math.min(a.length-1,Math.max(0,i+step));zoom(a[j].id);const opt=list.options[list.selectedIndex];if(opt)opt.scrollIntoView({block:'nearest',inline:'nearest'});}
function reset(){active=null;list.value='';selection(null);Plotly.relayout(plot,{'xaxis.autorange':true,'yaxis.autorange':true});status.textContent=stations.length+' stations · select a station or click a map point to zoom.'}
function rings(){const ix=inds('circles');if(!ix.length)return;const v=number(q('radius'),data.radius);if(!q('radius').checkValidity()){q('radius').reportValidity();return}const x=[],y=[];for(const [e,n] of data.preplot){for(let i=0;i<=48;i++){const t=i*2*Math.PI/48;x.push(e+v*Math.cos(t));y.push(n+v*Math.sin(t))}x.push(null);y.push(null)}Plotly.restyle(plot,{x:[x],y:[y],visible:circles?true:'legendonly'},ix);toggle(q('circles'),circles,circles?'Hide circles':'Show circles')}
search.addEventListener('input',refresh);
list.addEventListener('change',()=>zoom(list.value));list.addEventListener('dblclick',()=>zoom(list.value));
q('prev').addEventListener('click',()=>move(-1));q('next').addEventListener('click',()=>move(1));q('reset').addEventListener('click',reset);
q('zoom').addEventListener('change',()=>{if(active)zoom(active)});
q('size').addEventListener('change',()=>{const v=number(q('size'),8);if(!q('size').checkValidity()){q('size').reportValidity();return}const ix=[...inds('dsr'),...inds('preplot')];if(ix.length)Plotly.restyle(plot,{'marker.size':v},ix)});
q('radius').addEventListener('change',rings);q('circles').disabled=!inds('circles').length;q('radius').disabled=q('circles').disabled;
q('circles').addEventListener('click',()=>{circles=!circles;rings()});
q('labels').addEventListener('click',()=>{labels=!labels;for(const i of inds('preplot')){Plotly.restyle(plot,{mode:labels?'markers+text':'markers',text:[plot.data[i].customdata.map(v=>v[0])],textposition:'top right',textfont:{size:10,color:'#394d63'}},[i])}toggle(q('labels'),labels,labels?'Hide labels':'Show labels')});
q('legend').addEventListener('click',()=>{legend=!legend;Plotly.relayout(plot,{showlegend:legend});toggle(q('legend'),legend,legend?'Hide legend':'Show legend')});
plot.on('plotly_restyle',()=>{const i=inds('circles')[0];if(i!==undefined){circles=plot.data[i].visible!==false&&plot.data[i].visible!=='legendonly';toggle(q('circles'),circles,circles?'Hide circles':'Show circles')}});
plot.on('plotly_click',e=>{const p=e.points?.[0],id=p?.customdata?.[0];if(id&&byId.has(id)){if(!filtered.some(s=>s.id===id)){search.value='';refresh()}zoom(id);const opt=list.options[list.selectedIndex];if(opt)opt.scrollIntoView({block:'nearest',inline:'nearest'})}});
// SWL_EOL_ADVANCED_HTML_V6
plot.swlSelectStation=id=>{if(!filtered.some(s=>s.id===id)){search.value='';refresh()}zoom(id);};
list.disabled=false;refresh();status.textContent=stations.length+' stations · select a station or click a map point to zoom.';
if(plot.dataset.pendingStation)plot.swlSelectStation(plot.dataset.pendingStation);
}};
"""
