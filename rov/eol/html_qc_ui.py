"""Presentation and interaction helpers for the advanced offline EOL HTML report."""
CSS_QC="""
.nav .chapter{font-size:12px;font-weight:700;color:#002060;margin:14px 8px 3px;border-top:1px solid #e5edf4;padding-top:9px}.nav a.sub{padding-left:16px}
.qcstatus{display:inline-block;font-weight:700;font-size:11px;letter-spacing:.02em;padding:3px 7px;border-radius:4px;background:#e9eef3;color:#475569}
.qc-pass{background:#dcfce7;color:#166534}.qc-fail{background:#fee2e2;color:#991b1b}.qc-warning{background:#ffedd5;color:#9a3412}
#qc_compliance .cards{grid-template-columns:repeat(5,minmax(0,1fr))}.qc-metric-pass strong{color:#166534}.qc-metric-warning strong{color:#9a3412}.qc-metric-fail strong{color:#991b1b}@media(max-width:1100px){#qc_compliance .cards{grid-template-columns:repeat(auto-fit,minmax(120px,1fr))}}
.qc-row-focus{outline:2px solid #93c5fd;outline-offset:-2px;background:#eff6ff!important}
.qc-event-link{font-size:12px;font-weight:700;border:1px solid #bfdbfe;color:#174b90;white-space:nowrap}.qc-focusbar{display:flex;gap:8px;flex-wrap:wrap;align-items:center;background:#edf4fa;padding:10px 12px;border-radius:5px;margin:10px 0}
.qc-focusbar span{flex:1;min-width:180px}.qc-focusbar button:disabled{opacity:.45;cursor:default}
@media print{.qc-focusbar,.qc-event-link{display:none}}
"""
SCRIPT_QC=r"""
// SWL_EOL_GRAPHICS_V8
window.SWLQC=(()=>{
const states=new Map([['PASS','pass'],['FAIL','fail'],['WARNING','warning'],['NO DATA','none'],['NOT EVALUATED','none']]);
const meta=p=>{if(!p.swlPlotMeta){try{p.swlPlotMeta=JSON.parse(p.dataset.plotMeta||'{}')}catch(e){p.swlPlotMeta={}}}return p.swlPlotMeta};
const timePlots=()=>Array.from(document.querySelectorAll('.plot')).filter(p=>meta(p).swl_time);
const timestamp=t=>Date.parse(t);
function relevant(p,event){const m=meta(p),t=timestamp(event.timestamp);return Number.isFinite(t)&&timestamp(m.start)<=t+event.window*1000&&timestamp(m.end)>=t-event.window*1000&&(!m.rov||m.rov.toLowerCase()===event.rov.toLowerCase())&&(!event.config||!m.config||String(m.config)===event.config)}
let active=null;
function focus(p,event){if(p.dataset.state!=='ready'||!relevant(p,event))return;const t=timestamp(event.timestamp),w=event.window*1000;if(p.swlBokeh){window.SWLBokeh.timeFocus(p,t-w,t+w);return;}const start=new Date(t-w).toISOString().replace('Z',''),end=new Date(t+w).toISOString().replace('Z','');let update={};for(const key of Object.keys(p.layout).filter(k=>/^xaxis\d*$/.test(k))){update[key+'.range']=[start,end];update[key+'.autorange']=false}Plotly.relayout(p,update)}
function bind(p){if(active&&relevant(p,active))focus(p,active)}
function activate(event){
 active=event;
 const status=document.getElementById('qc-event-status');
 const links=Array.from(document.querySelectorAll('#node_event_qc .qc-event-link'));
 links.forEach(b=>{const on=b.dataset.station===event.station&&b.dataset.phase===event.phase;b.setAttribute('aria-pressed',String(on));b.closest('tr').classList.toggle('qc-row-focus',on)});
 const map=document.querySelector('[data-line-map] .plot');
 if(map){map.dataset.pendingStation=event.station;window.SWLDraw?.(map);if(map.dataset.state==='ready'&&map.swlSelectStation)map.swlSelectStation(event.station)}
 const plots=timePlots().filter(p=>relevant(p,event));plots.filter(p=>p.dataset.state==='ready').forEach(p=>focus(p,event));
 const mbtn=document.getElementById('qc-go-map'),nbtn=document.getElementById('qc-go-nav');
 mbtn.disabled=!map;nbtn.disabled=!plots.length;
 status.textContent='Station '+event.station+' · '+event.phase+' · '+(event.rov||'Unnamed ROV')+' · '+event.timestamp.replace('T',' ').replace('Z',' UTC')+' · '+plots.length+' matching time plots';
}
function init(){
 document.querySelectorAll('#qc_compliance .metric').forEach(m=>{const cls=states.get(m.querySelector('span')?.textContent);if(cls)m.classList.add('qc-metric-'+cls)});
 document.querySelectorAll('table').forEach(t=>{for(const row of t.tBodies[0]?.rows||[]){for(const cell of row.cells){const cls=states.get(cell.textContent.trim());if(cls){const span=document.createElement('span');span.className='qcstatus qc-'+cls;span.textContent=cell.textContent;cell.replaceChildren(span)}}}});
 const section=document.getElementById('node_event_qc'),data=section?.querySelector('.qc-event-data');if(!data)return;
 const events=JSON.parse(data.textContent),lookup=new Map(events.map(e=>[e.station+'|'+e.phase,e]));
 const table=section.querySelector('table');if(!table)return;
 const status=document.getElementById('qc-event-status');
 for(const row of table.tBodies[0].rows){const cell=row.cells[0],phase=row.cells[1]?.textContent,e=lookup.get(cell.textContent+'|'+phase);if(!e)continue;
   const btn=document.createElement('button');btn.type='button';btn.className='qc-event-link';btn.textContent=e.station;btn.dataset.station=e.station;btn.dataset.phase=e.phase;btn.setAttribute('aria-pressed','false');btn.title='Focus station and BlackBox time plots';btn.addEventListener('click',()=>activate(e));cell.replaceChildren(btn)
 }
 document.getElementById('qc-go-map').addEventListener('click',()=>{const p=document.querySelector('[data-line-map] .plot');if(p){window.SWLDraw?.(p);p.closest('.section').scrollIntoView({block:'start',behavior:'instant'});}});
 document.getElementById('qc-go-nav').addEventListener('click',()=>{if(!active)return;const list=timePlots().filter(p=>relevant(p,active));const p=list.find(p=>p.closest('#rov_ins_usbl'))||list[0];if(p){window.SWLDraw?.(p);p.closest('.plotwrap').scrollIntoView({block:'start',behavior:'instant'})}});
 document.getElementById('qc-reset-time').addEventListener('click',()=>{active=null;document.querySelectorAll('.qc-row-focus').forEach(r=>r.classList.remove('qc-row-focus'));section.querySelectorAll('.qc-event-link').forEach(b=>b.setAttribute('aria-pressed','false'));for(const p of timePlots().filter(p=>p.dataset.state==='ready')){if(p.swlBokeh){window.SWLBokeh.resetTime(p);continue;}const update={};for(const key of Object.keys(p.layout).filter(k=>/^xaxis\d*$/.test(k)))update[key+'.autorange']=true;Plotly.relayout(p,update)}status.textContent='Time zoom reset. Select a station to focus its map and navigation.';document.getElementById('qc-go-map').disabled=true;document.getElementById('qc-go-nav').disabled=true});
}
return {bind,init};
})();
"""
