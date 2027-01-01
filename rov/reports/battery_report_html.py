"""Self-contained, offline interactive Bokeh HTML. No server/CDN needed to open."""
from __future__ import annotations
from base64 import b64encode
from html import escape
from io import BytesIO
from bokeh.embed import components
from bokeh.resources import INLINE
from bokeh.layouts import column, row, gridplot
from bokeh.models import (ColumnDataSource, HoverTool, DataTable, TableColumn,
                          NumberFormatter, Select, TextInput, Div, CustomJS, Tabs, TabPanel, InlineStyleSheet,
                          NumeralTickFormatter, Button, Toggle, Range1d)
from bokeh.plotting import figure
from .battery_report import TYPES,RISKS,COLORS,model_types,marker_for,summary,distribution,activation_distribution,activation_audit,forecast,display,present_types,endurance_color,ENDURANCE_LABELS,ENDURANCE_COLORS
from .battery_report_pdf import logo_paths, logo_bytes

NODE_FIELDS=("line","station","node","kind","risk","days","age","cap","start","deploy","expiry","basis","buffer",
             "classification","remote","au","flags","x","y","color","marker","endurance_color")
LINE_FIELDS=("line","kind","total","minimum","mean","maximum","expired","critical","warning","normal","unknown","first_station","expiry")
ISSUE_FIELDS=("line","station","node","issue")

PANEL_CSS = """
:host{color:#173547;font-family:Arial,Helvetica,sans-serif}.bk-clearfix{display:block!important;width:100%!important}
.metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(125px,1fr));gap:12px;margin:14px 0 22px}
.metric{padding:14px;background:#f0f5f7;border-radius:6px;border-left:4px solid #14858b}
.metric span{display:block;color:#526879;font-size:12px;font-weight:600}.metric b{display:block;font-size:29px;margin-top:8px}
h2{font-size:19px;margin:16px 0 11px}h3{font-size:15px;margin:12px 0}
.scroll{overflow:auto}table{border-collapse:collapse;width:100%;font-size:13px}
th{background:#10354b;color:white;text-align:left;padding:10px;white-space:nowrap}td{padding:9px;border-bottom:1px solid #d7e1e8;white-space:nowrap}
tr:nth-child(even){background:#f1f6f8}.countgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px}
.note{font-size:12px;color:#526879}.method{display:grid;grid-template-columns:1fr 1.7fr;gap:20px;line-height:1.6}
.method div{background:#f2f6f8;padding:12px;border-radius:6px}
@media(max-width:700px){.method{grid-template-columns:1fr}}
"""
def pane(text):
    return Div(text=text,sizing_mode="stretch_width",stylesheets=[InlineStyleSheet(css=PANEL_CSS)])

def src(records,fields):
    return ColumnDataSource({k:[r.get(k) for r in records] for k in fields})

def fmtcols(fields):
    return [TableColumn(field=f,title=t,formatter=NumberFormatter(format="0.0") if dec else None)
            if dec else TableColumn(field=f,title=t) for f,t,dec in fields]

def datatable(source,fields,height=420):
    return DataTable(source=source,columns=fmtcols(fields),height=height,sizing_mode="stretch_width",
                     index_position=None,sortable=True,reorderable=True,selectable=True)

def legend_html():
    swatches="".join(
        f'<div style="min-width:48px;flex:1;text-align:center;font-size:11px"><span style="display:block;height:13px;background:{col};border-radius:2px;margin-bottom:4px"></span>{escape(label)}</div>'
        for label,col in zip(ENDURANCE_LABELS,ENDURANCE_COLORS))
    return '<p style="margin:8px 0 5px;font-weight:600">Days remaining — common 10-day colour groups</p><div style="display:flex;flex-wrap:wrap;gap:4px">'+swatches+'</div><p class="note">Positive fractional days use (0,10], (10,20], etc. Purple = expired (zero or negative); grey = unknown; above 130 uses the top colour without changing the estimate.</p>'

def figure_style(p):
    p.background_fill_color="#ffffff";p.border_fill_color="#ffffff";p.outline_line_color="#d0dce2"
    p.grid.grid_line_alpha=.18;p.title.text_color="#123b51";p.title.text_font_size="14px"
    p.axis.axis_label_text_color="#426072";p.axis.major_label_text_font_size="10px"
    return p

def summary_html(rep):
    sm=summary(rep);r=sm["risks"]
    tiles=[("Active records",sm["total"]),("Valid estimates",sm["known"]),("Expired",r["Expired"]),
           ("Critical",r["Critical"]),("Warning",r["Warning"]),("Unknown",r["Unknown"])]
    cards="".join(f'<div class="metric"><span>{escape(name)}</span><b style="color:{COLORS.get(name,"#113e54")}">{value:,}</b></div>' for name,value in tiles)
    headers=("Node type","Cap (d)","Active","Valid","Min left (d)","Mean left (d)","Max left (d)","Expired","Critical","Warning","Unknown")
    body="".join("<tr>"+"".join(f"<td>{escape(display(r[k]))}</td>" for k in ("kind","cap","total","known","minimum","mean","maximum","expired","critical","warning","unknown"))+"</tr>" for r in sm["types"])
    return '<div class="metrics">'+cards+'</div><h2>Node type summary</h2><div class="scroll"><table><thead><tr>'+''.join('<th>'+h+'</th>' for h in headers)+'</tr></thead><tbody>'+body+'</tbody></table></div>'

def generate_html(report):
    cfg=report["config"];sm=summary(report);nodes=[dict(n,endurance_color=endurance_color(n["days"])) for n in report["nodes"]];kinds=present_types(report,include_unknown=True)
    summarydiv=pane(summary_html(report))
    types=list(kinds)
    band_fields=[f"band_{i}" for i in range(len(ENDURANCE_LABELS))]
    vals=[distribution(report,t)[1] for t in types]
    ss=ColumnDataSource(dict(kind=types,**{f:[v[i] for v in vals] for i,f in enumerate(band_fields)}))
    bar=figure_style(figure(x_range=types,height=310,title="Remaining endurance by node type",tools="pan,wheel_zoom,box_zoom,reset,save",sizing_mode="stretch_width",y_axis_label="Nodes"))
    renderers=bar.vbar_stack(band_fields,x="kind",source=ss,width=.68,color=list(ENDURANCE_COLORS),line_color="#ffffff",line_width=.3)
    for field,label,renderer in zip(band_fields,ENDURANCE_LABELS,renderers):
        bar.add_tools(HoverTool(renderers=[renderer],tooltips=[("Type","@kind"),("Days left",label),("Nodes","@"+field)]))
    xx,yy=forecast(report,60);fore=figure_style(figure(height=310,title="Estimated expirations — cumulative forecast",sizing_mode="stretch_width",
                                                       x_axis_label="Days from snapshot",y_axis_label="Nodes",tools="pan,wheel_zoom,box_zoom,reset,save"))
    forecast_src=ColumnDataSource(dict(day=xx,count=yy))
    fore.step("day","count",source=forecast_src,mode="after",line_color="#067f88",line_width=3)
    fore.scatter("day","count",source=forecast_src,size=5,color="#067f88")
    fore.add_tools(HoverTool(tooltips=[("Days","@day"),("Expiry on/before","@count")]))
    overview=column(summarydiv,row(bar,fore,sizing_mode="stretch_width"),pane(legend_html()),
        Div(text=f'<p class="note">Critical: 0 &lt; remaining ≤ {cfg["critical"]} d · Warning: {cfg["critical"]}–{cfg["warning"]} d · Expired: ≤0 d. Forecast excludes unknown estimates.</p>',sizing_mode="stretch_width"),sizing_mode="stretch_width")
    plots=[]
    for typ in kinds:
        labels,counts=distribution(report,typ)
        ds=ColumnDataSource(dict(bin=labels,count=counts,fill=list(ENDURANCE_COLORS)))
        p=figure_style(figure(x_range=labels,height=300,title=f"{typ} · remaining days ({sum(counts):,} nodes)",sizing_mode="stretch_width",tools="pan,wheel_zoom,box_zoom,reset,save",y_axis_label="Nodes"))
        p.vbar(x="bin",top="count",source=ds,width=.8,color="fill")
        p.xaxis.major_label_orientation=.9;p.add_tools(HoverTool(tooltips=[("Days left","@bin"),("Nodes","@count")]))
        if not sum(counts): p.title.text += " — no deployed records"
        plots.append(p)
    agelabels,agecounts=activation_distribution(report)
    age_source=ColumnDataSource(dict(bin=agelabels,count=agecounts,fill=list(ENDURANCE_COLORS[1:])))
    ageplot=figure_style(figure(x_range=agelabels,height=300,title="Days since adjusted activation (all node types)",sizing_mode="stretch_width",tools="pan,wheel_zoom,box_zoom,reset,save",y_axis_label="Records"))
    ageplot.vbar(x="bin",top="count",source=age_source,width=.8,color="fill")
    ageplot.xaxis.major_label_orientation=.7
    ageplot.add_tools(HoverTool(tooltips=[("Activation age","@bin"),("Nodes","@count")]))
    groups=[("Days since start",agelabels,agecounts)]+[(t,*distribution(report,t)) for t in kinds]
    counts_html="<details><summary><b>Exact histogram counts</b></summary><div class='countgrid'>"
    for title,bins,values in groups:
        counts_html+="<div><h3>"+escape(title)+"</h3><table><thead><tr><th>Days</th><th>Count</th></tr></thead><tbody>"
        counts_html+="".join(f"<tr><td>{escape(label)}</td><td>{n:,}</td></tr>" for label,n in zip(bins,values))
        counts_html+=f"<tr><th>Total</th><th>{sum(values):,}</th></tr></tbody></table></div>"
    counts_html+="</div></details>"
    hist_grid=gridplot(plots,ncols=2 if len(plots)>1 else 1,sizing_mode="stretch_width",merge_tools=False) if plots else pane("<p>No deployed records.</p>")
    hist=column(pane("<h2>Remaining runtime distributions</h2>"+legend_html()),hist_grid,pane("<p class='note'>Activation age uses the same numeric day groups, not a remaining-life estimate. Age zero is included in the first group.</p>"),ageplot,pane(counts_html),sizing_mode="stretch_width")
    allsource=src(nodes,NODE_FIELDS);active=src(nodes,NODE_FIELDS)
    mp=figure_style(figure(height=475,sizing_mode="stretch_width",title="SM actual positions — remaining endurance",
                           x_axis_label="Easting (project grid)",y_axis_label="Northing (project grid)",
                           match_aspect=True,tools="pan,wheel_zoom,box_zoom,box_select,tap,reset,save",active_scroll="wheel_zoom"))
    mp.xaxis.formatter=NumeralTickFormatter(format="0");mp.yaxis.formatter=NumeralTickFormatter(format="0")
    plan=report.get("preplot",[])
    plan_source=report["meta"].get("preplot_source","Receiver preplot")
    map_plan_controls=[]
    if plan:
        # Draw the receiver grid first so batteries are always on top.
        pp=ColumnDataSource(dict(x=[xy[0] for xy in plan],y=[xy[1] for xy in plan]))
        planned=mp.scatter("x","y",source=pp,marker="circle",size=3,fill_color="#bcc8ce",
                           line_color=None,fill_alpha=.72,name="receiver_preplot")
        show_plan=Toggle(label="Show receiver preplot",active=True,button_type="default",width=188)
        show_plan.js_link("active",planned,"visible")
        map_plan_controls.append(show_plan)
        plan_note=f'<p class="note">Light-grey points: {len(plan):,} planned positions ({escape(plan_source)}). Battery markers are drawn above them.</p>'
    else:
        plan_note='<p class="note">Receiver preplot is unavailable. Showing actual SM positions only.</p>'
    renderer=mp.scatter("x","y",source=active,marker="marker",fill_color="endurance_color",line_color="#788894",
                        size=7,fill_alpha=.95,line_alpha=.9,line_width=.4,nonselection_fill_alpha=.18)
    hover_items=[("RL / STA","@line / @station"),("Node","@node"),("Type","@kind"),
                 ("Risk","@risk"),("Days left","@days{0.00}"),("Estimated expiry","@expiry"),("Start basis","@basis"),("X / Y","@x{0.00} / @y{0.00}")]
    mp.add_tools(HoverTool(renderers=[renderer],tooltips=hover_items))
    filters=[
        Select(title="Node type",value="All",options=["All",*kinds]),
        Select(title="Risk",value="All",options=["All",*RISKS]),
        TextInput(title="Receiver line / station / node",placeholder="Search identifiers",value=""),
    ]
    count=Div(text=f"<b>{len(nodes):,} records</b> selected by filters")
    filt=CustomJS(args=dict(full=allsource,active=active,typ=filters[0],risk=filters[1],search=filters[2],count=count), code="""
    const d=full.data, keys=Object.keys(d), out={}; for(const k of keys)out[k]=[];
    const q=search.value.trim().toLowerCase();
    for(let i=0;i<d.line.length;i++){
      if(typ.value!=="All" && d.kind[i]!==typ.value)continue;
      if(risk.value!=="All" && d.risk[i]!==risk.value)continue;
      if(q && ![d.line[i],d.station[i],d.node[i]].some(v=>String(v).toLowerCase().includes(q)))continue;
      for(const k of keys)out[k].push(d[k][i]);
    }
    active.selected.indices=[];active.data=out;active.change.emit();
    count.text='<b>'+out.line.length.toLocaleString()+' records</b> selected by filters ('+out.x.filter(v=>v!==null && Number.isFinite(v)).length.toLocaleString()+' mapped)';""")
    for widget in filters:widget.js_on_change("value",filt)
    reset=Button(label="Reset filters",button_type="default",width=120)
    reset.js_on_click(CustomJS(args=dict(typ=filters[0],risk=filters[1],search=filters[2]),code='typ.value="All";risk.value="All";search.value="";'))
    download=Button(label="Download filtered CSV",button_type="primary",width=180)
    download.js_on_click(CustomJS(args=dict(source=active),code=r"""
    const keys=['line','station','node','kind','risk','days','age','cap','start','deploy','expiry','basis','buffer','classification','remote','au','flags','x','y'];
    const safe=v=>{let s=v===null||v===undefined?'':String(v);if(typeof v==='string'&&/^[=+@\-]/.test(s))s="'"+s;return '"'+s.replaceAll('"','""')+'"';};
    const data=source.data, lines=[keys.join(',')];for(let i=0;i<data.line.length;i++)lines.push(keys.map(k=>safe(data[k][i])).join(','));
    const u=URL.createObjectURL(new Blob([lines.join('\n')],{type:'text/csv;charset=utf-8;'}));
    const a=document.createElement('a');a.href=u;a.download='SM_battery_filtered.csv';a.click();setTimeout(()=>URL.revokeObjectURL(u),500);
    """))
    node_columns=[("line","RL",False),("station","STA",False),("node","Node",False),("kind","Type",False),("risk","Risk",False),
                  ("days","Days left",True),("age","Started (d)",True),("start","Start UTC",False),("expiry","Expiry UTC",False),
                  ("basis","Time basis",False),("buffer","Buffer (d)",False),("flags","QC flags",False),("classification","Class basis",False)]
    maptab=column(pane("<h2>Map & node records</h2>"+legend_html()+plan_note+"<p>Markers: "+escape(", ".join(f"{t}: {marker_for(t,cfg)}" for t in kinds))+".</p>"),
                  row(*filters,reset,sizing_mode="stretch_width"),row(count,*map_plan_controls,download,sizing_mode="stretch_width"),
                  mp,datatable(active,node_columns),Div(text="<p class='note'>Select points on the map or rows in the table to cross-highlight them. Filters affect this map and table; the overview is always the full report snapshot. All points use the fixed remaining-days scale; the risk filter and exact risk labels remain available.</p>"),sizing_mode="stretch_width")
    # Separate maps only for node types actually occurring in the snapshot.
    mapped=[n for n in nodes if n["x"] is not None and n["y"] is not None]
    map_plots=[]
    shared={}
    if mapped:
        xs=[n["x"] for n in mapped];ys=[n["y"] for n in mapped]
        pad=max(20,max(max(xs)-min(xs),max(ys)-min(ys))*.06)
        shared=dict(x_range=Range1d(min(xs)-pad,max(xs)+pad),y_range=Range1d(min(ys)-pad,max(ys)+pad))
    for typ in kinds:
        selected=[n for n in mapped if n["kind"]==typ]
        source=src(selected,NODE_FIELDS)
        plot=figure_style(figure(height=380,title=f"{typ} | {len(selected):,} mapped",sizing_mode="stretch_width",
            x_axis_label="Actual X (project grid)",y_axis_label="Actual Y (project grid)",
            match_aspect=True,tools="pan,wheel_zoom,box_zoom,reset,save",**shared))
        plot.xaxis.formatter=NumeralTickFormatter(format="0");plot.yaxis.formatter=NumeralTickFormatter(format="0")
        r=plot.scatter("x","y",source=source,marker="marker",fill_color="endurance_color",line_color="#788894",size=8,line_width=.4)
        plot.add_tools(HoverTool(renderers=[r],tooltips=hover_items))
        if not selected:plot.title.text+=" — no valid coordinates"
        map_plots.append(plot)
    map_grid=gridplot(map_plots,ncols=2 if len(map_plots)>1 else 1,sizing_mode="stretch_width",merge_tools=False) if map_plots else pane("<p>No deployed node models.</p>")
    typetab=column(pane("<h2>Remaining endurance maps by node type</h2><p>Only node models represented in the deployed snapshot. Maps use the same extent and linked zoom.</p>"+legend_html()),map_grid,sizing_mode="stretch_width")
    line_columns=[(k,t,k in ("minimum","mean","maximum")) for k,t in zip(LINE_FIELDS,
                  ("RL","Type","Nodes","Min left (d)","Mean (d)","Max (d)","Expired","Critical","Warning","Normal","Unknown","First STA","First expiry UTC"))]
    prio=column(Div(text="<h2>Recovery priority by receiver line</h2><p>Initially sorted by earliest estimated expiry. Use each column header to sort. Unknown runtime requires separate QC.</p>"),
                datatable(src(report["lines"],LINE_FIELDS),line_columns,570),sizing_mode="stretch_width")
    coverage="<br>".join(f'{escape(k)}: <b>{v:,}</b>' for k,v in sorted(report["status_counts"].items()))
    chtml=("<h2>Method & data quality</h2><div class='method'><div><h3>Input coverage</h3><p>"+coverage+
           f'<br>Recovery conflicts excluded: <b>{report["conflicts"]:,}</b><br>Repeated active ID rows excluded: <b>{report["duplicates"]:,}</b><br>DSR deployed with missing SM status: <b>{report["missing_sm"]:,}</b></p></div>'+
           "<div><h3>Runtime calculation</h3><p>Nominal caps: "+escape(", ".join(f'{k} {v}d' for k,v in cfg["caps"].items()))+
           f'<br>MASS fallback buffer: {cfg["mass_buffer"]:+}d · OBX2: {cfg["obx_buffer"]:+}d.<br>'+
           "Start epoch preferred. MASS then DSR deployment UTC; MASS/Z700/OBX2 otherwise SM Deploy UTC / epoch, then Start UTC; ZXPLR uses Start UTC. Buffers apply only to fallback. "+
           "Remaining days are fractional days to configured expiry; estimates are not measured battery charge.</p>"+
           "<p>Part ranges: "+escape("; ".join(f'{k}: {v}' for k,v in cfg["ranges"].items()))+
           f'<br>V5 unmatched RU fallback: {"enabled" if cfg["legacy_zxplr"] else "disabled"}.</p></div></div>')
    if cfg.get("models"):
        chtml+="<h3>Additional model definitions</h3><div class='scroll'><table><thead><tr><th>Model</th><th>Cap</th><th>Part mask</th><th>Remote Unit mask</th><th>AU QR mask</th><th>Start policy</th><th>Buffer</th></tr></thead><tbody>"
        for m in cfg["models"]:
            chtml+="<tr>"+"".join(f"<td>{escape(str(m[k]))}</td>" for k in ("name","cap","part_mask","remote_mask","au_mask","start_mode","buffer"))+"</tr>"
        chtml+="</tbody></table></div>"
    val=[n for n in nodes if n["start"] and n["days"] is not None]
    if val:
        first=min(val,key=lambda n:n["start"]);last=max(val,key=lambda n:n["start"])
        chtml+="<p><b>Earliest activation:</b> "+escape(f'{first["line"]}/{first["station"]} · {first["kind"]} · {first["start"]}')+" &nbsp; | &nbsp; <b>Latest:</b> "+escape(f'{last["line"]}/{last["station"]} · {last["kind"]} · {last["start"]}')+"</p>"
    auditfields=("scope","kind","line","station","node","start","basis","buffer","age","days","expiry")
    auditcols=[(k,t,k in ("age","days")) for k,t in zip(auditfields,("Scope","Type","RL","STA","Node","Start UTC","Basis","Buffer","Age (d)","Left (d)","Expiry UTC"))]
    quality=column(pane(chtml),Div(text="<h3>Activation and expiry audit</h3>"),datatable(src(activation_audit(report),auditfields),auditcols,height=350),Div(text=f"<h3>Full QC exception table ({len(report['issues']):,} issues)</h3>"),
                datatable(src(report["issues"],ISSUE_FIELDS),[(k,t,False) for k,t in zip(ISSUE_FIELDS,("RL","STA","Node","Issue"))],height=400),sizing_mode="stretch_width")
    sections=[("Overview",overview),("Distributions",hist),("Map & nodes",maptab),
              ("Node type maps",typetab),("Recovery priority",prio),("Data QC",quality)]
    tabs=Tabs(tabs=[TabPanel(child=child,title=title) for title,child in sections],sizing_mode="stretch_width")
    total=len(tabs.tabs)
    indicator=pane(f"<div style='text-align:right;font-weight:600;color:#526879'>Page 1 of {total}</div>")
    tabs.js_on_change("active",CustomJS(args=dict(tabs=tabs,indicator=indicator,total=total),code="indicator.text=`<div style='text-align:right;font-weight:600;color:#526879'>Page ${tabs.active+1} of ${total}</div>`;"))
    script,div=components(column(indicator,tabs,sizing_mode="stretch_width"))
    logos="".join(f'<img alt="{escape(p.stem)}" src="data:image/png;base64,{b64encode(logo_bytes(p)).decode()}">' for p in logo_paths())
    meta=report["meta"];project=escape(meta.get("project",""));source=escape(meta.get("source",""))
    demo='<span class="stamp">Historical data preview</span>' if meta.get("demo") else ""
    css="""
    *{box-sizing:border-box}body{font-family:Arial,Helvetica,sans-serif;margin:0;background:#edf3f6;color:#173547;font-size:14px}
    header{background:#10354b;color:#fff;padding:24px clamp(18px,4vw,60px);border-bottom:5px solid #169498}
    .top{display:flex;align-items:center;justify-content:space-between;gap:16px;flex-wrap:wrap}.logos{display:flex;gap:14px;background:white;padding:10px 15px;border-radius:8px;align-items:center}
    .logos img{max-width:125px;max-height:51px;object-fit:contain}.stamp{background:#d7a42b;color:#183343;padding:7px 10px;border-radius:4px;font-weight:700}
    h1{font-size:clamp(28px,4vw,38px);margin:22px 0 8px}header p{margin:7px 0;color:#dbe9ed}main{padding:24px clamp(14px,3vw,45px);max-width:1680px;margin:auto}
    .shell{background:white;border-radius:9px;padding:16px;border:1px solid #d5e0e6;min-width:0}.metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(125px,1fr));gap:12px;margin:14px 0 22px}
    .metric{padding:14px;background:#f0f5f7;border-radius:6px;border-left:4px solid #14858b}.metric span{display:block;color:#526879;font-size:12px;font-weight:600}.metric b{display:block;font-size:29px;margin-top:8px}
    h2{font-size:19px;margin:16px 0 11px}h3{font-size:15px;margin:12px 0}.scroll{overflow:auto}table{border-collapse:collapse;width:100%;font-size:13px}
    th{background:#10354b;color:white;text-align:left;padding:10px;white-space:nowrap}td{padding:9px;border-bottom:1px solid #d7e1e8;white-space:nowrap}tr:nth-child(even){background:#f1f6f8}
    .countgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:10px}.note{font-size:12px;color:#526879}.method{display:grid;grid-template-columns:1fr 1.7fr;gap:20px;line-height:1.6}.method div{background:#f2f6f8;padding:12px;border-radius:6px}
    footer{color:#526879;padding:10px 0 20px;font-size:12px} @media(max-width:700px){.method{grid-template-columns:1fr}.shell{padding:8px}}
    """
    html=f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>SM Battery Life Report | {project}</title>{INLINE.render()}<style>{css}</style></head>
    <body><header><div class="top"><div class="logos">{logos}</div>{demo}</div><h1>Node Battery Life Monitor</h1><p>{project} · Survey Manager</p><p>Report snapshot: {escape(report["as_of"])} &nbsp; | &nbsp; {source}</p></header><main><div class="shell">{div}</div><footer>Estimated endurance, not measured battery charge · Offline SeisWebLog report · No data sent externally</footer></main>{script}</body></html>"""
    return BytesIO(html.encode("utf-8"))
