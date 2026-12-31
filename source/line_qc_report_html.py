"""Self-contained, offline interactive Bokeh Source QC report."""
import base64
import html
import json
from .line_qc_report import fmt, report_sail_label

CSS = """
:root{--bg:#edf2f7;--panel:#fff;--ink:#1b3047;--muted:#596a7d;--border:#d7e0e9;--accent:#225b88}
:root[data-theme=dark]{--bg:#101821;--panel:#19232f;--ink:#e6edf6;--muted:#b3c0d1;--border:#3b4d60;--accent:#80b8f5}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 system-ui,Segoe UI,sans-serif}
header{position:sticky;top:0;z-index:3;display:flex;align-items:center;gap:12px;flex-wrap:wrap;padding:11px 22px;background:#173a59;color:white;border-bottom:3px solid #4793c4}
header strong{font-size:15px;letter-spacing:.04em}header span{font-size:12px;opacity:.85}
.report-identity{display:flex;flex-direction:column;gap:2px;min-width:0;max-width:100%;overflow-wrap:anywhere}
#active-sail-banner{font-size:14px;font-weight:700;opacity:1;border:1px solid #83b4d8;border-radius:5px;background:#24577b;padding:6px 10px;max-width:100%;overflow-wrap:anywhere}
#page-indicator{white-space:nowrap}
header .spacer{flex:1}button,select,input{font:inherit;background:var(--panel);color:var(--ink);border:1px solid var(--border);padding:6px 10px;border-radius:5px}
button{cursor:pointer}button:disabled{opacity:.4;cursor:default}a{color:var(--accent)}a:focus,button:focus{outline:2px solid #4793c4;outline-offset:2px}
.shell{display:grid;grid-template-columns:minmax(220px,290px) minmax(0,1fr);gap:18px;max-width:1800px;padding:18px;margin:0 auto}
nav{position:sticky;top:calc(var(--report-header-height,64px) + 14px);align-self:start;height:calc(100vh - var(--report-header-height,64px) - 28px);overflow:auto;background:var(--panel);border:1px solid var(--border);padding:14px;border-radius:8px}
nav a{display:block;text-decoration:none;padding:6px 8px;border-radius:4px;font-size:12px;color:var(--ink)}
nav a.active{background:#2470a1;color:white}nav h2{font-size:14px;margin:0 0 8px}
main{min-width:0}.page{display:none;min-height:calc(100vh - 118px);padding:24px;background:var(--panel);border:1px solid var(--border);border-radius:8px}
.page.active{display:flex;flex-direction:column}h1{font-size:30px;line-height:1.2;margin:14px 0}h2{font-size:22px;margin:0 0 10px}
.overline{font-size:12px;letter-spacing:.1em;text-transform:uppercase;font-weight:700;color:var(--accent)}
.note{color:var(--muted);white-space:pre-line;line-height:1.45;margin:0 0 14px;font-size:13px}
.plot{height:clamp(530px,72vh,850px);min-height:530px;width:100%;min-width:0}.page-footer{margin-top:auto;padding-top:18px;font-size:12px;border-top:1px solid var(--border);display:flex;justify-content:space-between;color:var(--muted)}
.cover-band{display:flex;justify-content:space-between;align-items:center;gap:15px;padding:16px 0 24px;border-bottom:3px solid #3382b4}
.logo{width:135px;max-height:70px;object-fit:contain;background:white;padding:5px;border-radius:3px}
.cover h1{font-size:clamp(30px,5vw,49px);margin-top:50px;color:var(--ink);max-width:900px}
.project{font-size:24px;color:var(--accent);margin-bottom:24px}
.metadata{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:10px 22px;margin:20px 0;overflow-wrap:anywhere}.metadata span{display:block;color:var(--muted);font-size:12px}
.toc{list-style:none;padding:0}.toc li{border-bottom:1px solid var(--border);padding:8px 0}.toc a{display:flex;justify-content:space-between;gap:16px;text-decoration:none}
.table-wrap{overflow:auto;max-height:65vh;border:1px solid var(--border);margin:8px 0 16px}table{border-collapse:collapse;width:100%;font-size:12px;white-space:nowrap}
th,td{text-align:left;padding:7px 9px;border-bottom:1px solid var(--border)}th{position:sticky;top:0;background:var(--panel);box-shadow:0 1px var(--border);z-index:1}
th button{padding:1px;border:0;font-weight:700;background:none;width:100%;text-align:left}tbody tr:nth-child(even){background:var(--bg)}td.code{font-weight:700}
.qc-pass{background:#dcfce7;color:#166534;font-weight:700;text-align:center}
.qc-fail{background:#fee2e2;color:#991b1b;font-weight:700;text-align:center}
:root[data-theme=dark] .qc-pass{background:#143b2e;color:#86efac}
:root[data-theme=dark] .qc-fail{background:#4c2529;color:#fca5a5}
.qc-summary{max-width:740px;white-space:normal;margin-bottom:22px}
.qc-summary th:first-child{width:55%}
.table-controls{display:flex;flex-wrap:wrap;gap:8px;align-items:center}.table-controls input{min-width:140px;max-width:100%;flex:1}.table-controls span{color:var(--muted);font-size:12px}
@media(max-width:960px){.shell{grid-template-columns:1fr;padding:10px}nav{position:static;height:auto;max-height:40vh}.page{padding:16px}}
@media print{header,nav,.table-controls{display:none}.shell{display:block;padding:0}.page,.page.active{display:block;break-after:page;border:none;padding:12px;min-height:0}.page-footer{margin-top:16px}.plot{height:600px}.table-wrap{max-height:none;overflow:visible}}
"""
JS = """
(function(){
 const pages=[...document.querySelectorAll(".page")], nav=[...document.querySelectorAll("nav a")];
 const index=document.querySelector("#page-indicator"), prev=document.querySelector("#prev-page"), next=document.querySelector("#next-page");
 const data=id=>JSON.parse(document.getElementById(id).textContent);
 const banner=document.getElementById("active-sail-banner");
 const header=document.querySelector("body > header");
 const updateHeaderHeight=()=>document.documentElement.style.setProperty("--report-header-height",header.offsetHeight+"px");
 if(typeof ResizeObserver!=="undefined") new ResizeObserver(updateHeaderHeight).observe(header);
 updateHeaderHeight();
 let current=0;
 function renderTable(section){
   const root=section.querySelector("[data-table]"); if(!root||root.dataset.ready)return;
   root.dataset.ready="1";const d=data(root.dataset.table);const body=root.querySelector("tbody");
   const headers=root.querySelector("thead tr"),input=root.querySelector("input"),state=root.querySelector(".table-state");
   const back=root.querySelector("[data-back]"),forward=root.querySelector("[data-forward]");
   let sort=-1,desc=false,page=0;
   const collator=new Intl.Collator(undefined,{numeric:true,sensitivity:"base"});
   d.headers.forEach((label,i)=>{const th=document.createElement("th"),b=document.createElement("button");b.textContent=label;
      b.onclick=()=>{desc=sort===i?!desc:false;sort=i;page=0;draw()};th.append(b);headers.append(th)});
   function draw(){
     const term=input.value.trim().toLowerCase();let result=d.rows.map((row,i)=>({row,i}));
     if(term)result=result.filter(x=>x.row.some(v=>String(v).toLowerCase().includes(term)));
     if(sort>=0)result.sort((a,b)=>(desc?-1:1)*collator.compare(String(a.row[sort]),String(b.row[sort])));
     const size=100,total=Math.max(1,Math.ceil(result.length/size));page=Math.max(0,Math.min(page,total-1));
     body.replaceChildren();
     result.slice(page*size,(page+1)*size).forEach(({row,i})=>{const tr=document.createElement("tr");row.forEach((value,k)=>{
       const td=document.createElement("td");td.textContent=value??"—";if(k===d.code_index&&d.colors[i]){td.className="code";td.style.color=d.colors[i]}
       const status=row[d.headers.indexOf("Status")];
       if((d.headers[k]==="Status"||d.headers[k]==="Number of differences")&&(status==="PASS"||status==="FAIL"))
          td.classList.add(status==="PASS"?"qc-pass":"qc-fail");
       tr.append(td)
     });body.append(tr)});
     state.textContent=result.length.toLocaleString()+" rows · "+(page+1)+" / "+total;
     back.disabled=page===0;forward.disabled=page>=total-1;
   }
   input.oninput=()=>{page=0;draw()};back.onclick=()=>{page--;draw()};forward.onclick=()=>{page++;draw()};draw();
 }
 async function renderPlot(section){
   const host=section.querySelector("[data-plot]");if(!host||host.dataset.ready)return;
   host.dataset.ready="1";try{const item=data(host.dataset.plot);item.target_id=host.id;await Bokeh.embed.embed_item(item,host)}
   catch(err){host.replaceChildren();host.textContent="Unable to display interactive plot: "+err.message;host.dataset.ready=""}
 }
 function show(number,scroll=true){
   number=Math.max(0,Math.min(number,pages.length-1));current=number;
   pages.forEach((p,i)=>p.classList.toggle("active",i===number));
   nav.forEach(a=>a.classList.toggle("active",a.hash==="#"+pages[number].id));
   index.textContent="Page "+(number+1)+" of "+pages.length;
   banner.textContent=pages[number].dataset.sailLabel;
   updateHeaderHeight();
   prev.disabled=number===0;next.disabled=number===pages.length-1;
   renderTable(pages[number]);requestAnimationFrame(()=>renderPlot(pages[number]));
   if(scroll)window.scrollTo({top:0,behavior:"auto"});
 }
 function go(n){if(n>=0&&n<pages.length){location.hash=pages[n].id;show(n)}}
 function openHash(){const i=pages.findIndex(p=>"#"+p.id===location.hash);show(i<0?0:i)}
 prev.onclick=()=>go(current-1);next.onclick=()=>go(current+1);
 window.addEventListener("hashchange",openHash);openHash();
})();
"""

def _json(data):
    return json.dumps(data,ensure_ascii=False,allow_nan=False,separators=(",",":")).replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")

def _e(value):
    return html.escape(fmt(value))

def render_html(meta,sections,*,dark=False):
    from bokeh.resources import INLINE
    logo = ('<img class="logo" alt="TGS logo" src="data:image/png;base64,'+
            base64.b64encode(meta["logo"].read_bytes()).decode()+'">') if meta.get("logo") else '<span> TGS logo unavailable </span>'
    n=len(sections)+2
    nav=[("page-1","Front page"),("page-2","Contents")]
    for i,s in enumerate(sections,3):
        nav.append((f"page-{i}",f"{s.sail} · {s.title}"))
    metadata=[("Client",meta["client"]),("Contractor",meta["contractor"]),("Location",meta["location"]),("EPSG",meta["epsg"]),
              ("Prepared by",meta["prepared_by"]),("Generated",meta["created"]),("MSL water depth","Requested" if meta["tide"] else "Disabled"),
              ("Vessels",", ".join(sorted({str(s["Vessel"]) for s in meta["lines"]})))]
    cover=('<div class="cover-band"><strong>SeisWebLog / Source QC</strong>'+logo+'</div>'
           '<div class="overline" style="margin-top:36px">Seismic acquisition quality control</div><h1>Source Line QC Report</h1>'
           '<div class="project">'+_e(meta["project"])+'</div>'
           '<div class="metadata">'+''.join(f'<div><span>{_e(k)}</span>{_e(v or "Not available")}</div>' for k,v in metadata)+'</div>'
           '<p class="note">Selected sail lines: '+_e(", ".join(str(r["SailLine"]) for r in meta["lines"]))+'</p>'
           '<p class="note">Offline interactive Bokeh plots. Open a chapter from Contents; each plot supports zoom, pan, hover and legend controls where available.</p>')
    toc='<h2>Contents</h2><ul class="toc">'+''.join(f'<li><a href="#{id}"><span>{_e(title)}</span><strong>{i}</strong></a></li>'
                                                      for i,(id,title) in enumerate(nav,1) if i>2)+'</ul>'
    def page(i,body,extra="",sail=""):
        return (f'<section class="page {extra}" id="page-{i}" data-sail-label="{_e(report_sail_label(meta,sail))}">'+body+
                f'<footer class="page-footer"><span>SeisWebLog · {_e(meta["project"])}</span><span>Page {i} of {n}</span></footer></section>')
    parts=[page(1,cover,"cover"),page(2,toc)]
    payload=[]
    for i,s in enumerate(sections,3):
        body=f'<div class="overline">Sail line {_e(s.sail)}</div><h2>{_e(s.title)}</h2><p class="note">{_e(s.note)}</p>'
        if s.item:
            pid=f"plot-{i}"
            payload.append(f'<script type="application/json" id="data-{pid}">{_json(s.item)}</script>')
            body+=f'<div class="plot" id="{pid}" data-plot="data-{pid}"></div>'
        if s.pdf_summary:
            sh,srows=s.pdf_summary
            # The same compact field summary as the PDF; detail rows below are interactive.
            body += '<h3>Field comparison summary</h3><div class="table-wrap qc-summary"><table><thead><tr>'
            body += "".join(f"<th>{_e(k)}</th>" for k in sh) + "</tr></thead><tbody>"
            si=sh.index("Status") if "Status" in sh else -1
            for r in srows:
                status=r[si] if si>=0 else None
                body += "<tr>"
                for k,v in zip(sh,r):
                    klass=("qc-pass" if status=="PASS" else "qc-fail") if status in ("PASS","FAIL") and k in ("Number of differences","Status") else ""
                    body+=f'<td class="{klass}">{_e(v)}</td>'
                body += "</tr>"
            body += "</tbody></table></div><h3>Shot-by-shot comparison</h3>"
        if s.headers:
            tid=f"table-{i}"
            payload.append(f'<script type="application/json" id="{tid}">{_json(dict(headers=s.headers,rows=s.rows,code_index=s.code_index,colors=s.row_colors))}</script>')
            body+=(f'<div data-table="{tid}"><div class="table-controls"><input type="search" placeholder="Search records" aria-label="Search records">'
                   '<button data-back>Previous</button><button data-forward>Next</button><span class="table-state"></span></div>'
                   '<div class="table-wrap"><table><thead><tr></tr></thead><tbody></tbody></table></div></div>')
        parts.append(page(i,body,sail=s.sail))
    navigation="".join(f'<a href="#{id}">{_e(title)}</a>' for id,title in nav)
    return ('<!doctype html><html lang="en" data-theme="'+("dark" if dark else "light")+
            '"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
            '<title>Source Line QC Report</title><style>'+CSS+'</style>'+INLINE.render()+'</head><body>'
            '<header><div class="report-identity"><strong>SOURCE LINE QC REPORT</strong><span>'+_e(meta["project"])+
            '</span></div><span id="active-sail-banner">'+_e(report_sail_label(meta))+'</span>'
            '<div class="spacer"></div><button id="prev-page">Previous</button><span id="page-indicator"></span><button id="next-page">Next</button></header>'
            '<div class="shell"><nav aria-label="Report contents"><h2>Contents</h2>'+navigation+'</nav><main>'+
            "".join(parts)+'</main></div>'+"".join(payload)+'<script>'+JS+'</script></body></html>').encode("utf-8")
