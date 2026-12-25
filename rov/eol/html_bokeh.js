/* SWL_EOL_GRAPHICS_V8: BokehJS browser renderer for V7's existing figure payloads.
   Data, sampling and statistics are not re-computed here. */
window.SWLBokeh=(()=>{
const C=['#2563eb','#9333ea','#e67e22','#16a34a','#dc2626','#64748b'];
const model=(name,props)=>new Bokeh[name](props);
const field=name=>({field:name});
const isArray=a=>Array.isArray(a)||ArrayBuffer.isView(a);
function arr(a){
 if(a==null)return [];
 if(isArray(a))return Array.from(a);
 if(a.bdata){
  const types={f8:Float64Array,f4:Float32Array,i1:Int8Array,u1:Uint8Array,i2:Int16Array,u2:Uint16Array,i4:Int32Array,u4:Uint32Array};
  const T=types[a.dtype];if(!T)throw Error('Unsupported numeric encoding '+a.dtype);
  const raw=Uint8Array.from(atob(a.bdata),c=>c.charCodeAt(0)),vals=Array.from(new T(raw.buffer));
  if(a.shape){const dims=String(a.shape).split(',').map(Number);if(dims.length===2&&dims[1]>0)return Array.from({length:dims[0]},(_,i)=>vals.slice(i*dims[1],(i+1)*dims[1]));}
  return vals;
 }
 throw Error('Unsupported chart array');
}
const strip=s=>{const q=document.createElement('textarea');q.innerHTML=String(s??'').replace(/<br\s*\/?\s*>/gi,' · ').replace(/<[^>]+>/g,'');return q.value};
const dt=v=>{if(v==null||v==='')return NaN;if(typeof v==='number')return v;
 const s=String(v);return Date.parse(/[zZ]$|[+-]\d\d:\d\d$/.test(s)?s:s.replace(' ','T')+'Z')};
const num=v=>v==null||v===''?NaN:Number(v);
const dash=v=>({dash:'dashed',dot:'dotted',dashdot:'dotdash',longdash:'dashed',longdashdot:'dotdash'}[v]||'solid');
const shape=v=>({'triangle-up':'triangle','triangle-down':'inverted_triangle','triangle-up-open':'triangle','circle-cross':'circle_cross'}[v]||String(v||'circle').replace('-open',''));
const axkey=(a,dim)=>dim+'axis'+(String(a||dim).slice(1));
const name=(t,i)=>strip(t.name||'Series '+(i+1));
const valid=v=>Number.isFinite(v);
// Avoid software WebGL and use Canvas for smaller plots. Check once, locally.
let hardwareGL;
function usableGL(){
 if(hardwareGL!==undefined)return hardwareGL;
 try{const c=document.createElement('canvas'),gl=c.getContext('webgl2');if(!gl)return hardwareGL=false;
 const ext=gl.getExtension('WEBGL_debug_renderer_info');
 const renderer=ext?String(gl.getParameter(ext.UNMASKED_RENDERER_WEBGL)):'';
 hardwareGL=!/swiftshader|llvmpipe|software rasterizer|softpipe|microsoft basic render/i.test(renderer);
 gl.getExtension('WEBGL_lose_context')?.loseContext();return hardwareGL;
 }catch(e){return hardwareGL=false;}
}
function extent(values){
 let lo=Infinity,hi=-Infinity;for(const v of values)if(valid(v)){if(v<lo)lo=v;if(v>hi)hi=v}
 return lo===Infinity?[0,1]:[lo,hi];
}
function padded(lo,hi,minimum=1){const d=hi-lo;return d>0?[lo-d*.035,hi+d*.035]:[lo-minimum,hi+minimum]}
const range=(a,b)=>model('Range1d',{start:a,end:b,reset_start:a,reset_end:b});
function setRange(r,a,b,reset=false){r.setv({start:a,end:b,...(reset?{reset_start:a,reset_end:b}:{})})}
function rgba(c){if(typeof c!=='string')return c;if(c.startsWith('rgba(')){return c.replace(/rgba\((\d+)\s*,\s*(\d+)\s*,\s*(\d+)\s*,\s*([\d.]+)\)/,(_,r,g,b,a)=>'#'+[+r,+g,+b,Math.round(+a*255)].map(n=>n.toString(16).padStart(2,'0')).join(''))}return c}
function dateAxis(xa,raw){return xa.type==='date'||raw.some(v=>typeof v==='string'&&/^\d{4}-\d\d-\d\d[T ]/.test(v))}
function decode(t,i,layout){
 const xx=arr(t.x),yy=arr(t.y),xaxis=axkey(t.xaxis,'x'),yaxis=axkey(t.yaxis,'y'),isDate=dateAxis(layout[xaxis]||{},xx);
 if(xx.length!==yy.length)throw Error('Unequal x/y length');
 const xs=xx.map(isDate?dt:num),ys=yy.map(num),raw=t.customdata==null?[]:arr(t.customdata);
 const custom=raw.map(v=>Array.isArray(v)?String(v[0]??''):String(v??''));
 const detail=raw.map(v=>Array.isArray(v)?strip(v.slice(1).join(' · ')):'');
 if(raw.length&&raw.length!==xx.length)throw Error('Unequal hover data length');
 // Match V7's NaN gaps; don't generate extra points.
 return {t,i,xaxis,yaxis,isDate,xs,ys,custom,detail,raw};
}
function plotRange(axis,values,min){
 const [lo,hi]=extent(values),[a,b]=Array.isArray(axis.range)?axis.range.map(min===1000?dt:num):padded(lo,hi,min);
 return range(a,b);
}
function addRenderer(f,z,colors,entries){
 const {t,i,xs,ys,custom,detail,raw,isDate}=z,n=name(t,i),m=t.marker||{},l=t.line||{},mode=t.mode||'lines+markers',kind=t.meta?.kind;
 const color=rgba(l.color||m.color||colors[i%colors.length]||C[i%C.length]),visible=t.visible!==false&&t.visible!=='legendonly';
 const cols={x:xs,y:ys};if(raw.length){cols.station=custom;cols.detail=detail;}
 const source=model('ColumnDataSource',{data:cols}),renderers=[];
 const opt={source,visible};
 if(mode.includes('lines')){
  let r;
  const attrs={...opt,line_color:color,line_width:l.width??1.5,line_dash:dash(l.dash),line_alpha:t.opacity??1};
  if(l.shape==='hv')r=f.step(field('x'),field('y'),{...attrs,mode:'after'});
  else r=f.line(field('x'),field('y'),attrs);
  renderers.push(r);
 }
 if(mode.includes('markers')){
  const open=String(m.symbol||'').endsWith('-open');
  const r=f.scatter(field('x'),field('y'),{...opt,marker:shape(m.symbol),size:m.size??6,fill_color:rgba(m.color||color),fill_alpha:open?0:(m.opacity??t.opacity??1),line_color:rgba(m.line?.color||m.color||color),line_width:m.line?.width??1,line_alpha:m.opacity??t.opacity??1});
  renderers.push(r);
 }
 if(!renderers.length)throw Error('Unsupported scatter mode');
 if(t.hoverinfo!=='skip'&&t.hoverinfo!=='none'){
  const xLabel=strip(f.xaxes[0]?.axis_label||'X'),yLabel=strip(f.yaxes[0]?.axis_label||'Y');
  const tip=[['Series',n],[isDate?'UTC timestamp':xLabel,isDate?'@x{%F %T.%3N}':'@x{0.000}'],[yLabel,'@y{0.000}']];
  if(raw.length){tip.push([t.hovertemplate?.includes('%{customdata} UTC')?'Timestamp (UTC)':'Station / ID','@station']);if(detail.some(Boolean))tip.push(['Details','@detail']);}
  f.add_tools(model('HoverTool',{renderers:[renderers[renderers.length-1]],tooltips:tip,formatters:isDate?{'@x':'datetime'}:{},mode:'mouse',line_policy:'nearest'}));
 }
 const entry={kind,t,r:renderers,source,n,group:t.legendgroup||null,visible};
 entries.push(entry);return entry;
}
function span(f,s,isDate){
 const line=s.line||{},style={line_color:rgba(line.color||'#8795a7'),line_width:line.width??1,line_dash:dash(line.dash),line_alpha:s.opacity??1};
 if(s.type==='circle'){
  const x0=num(s.x0),x1=num(s.x1),y0=num(s.y0),y1=num(s.y1),x=(x0+x1)/2,y=(y0+y1)/2;
  f.ellipse([x],[y],[Math.abs(x1-x0)],[Math.abs(y1-y0)],{fill_alpha:0,...style});return;
 }
 const x0=isDate?dt(s.x0):num(s.x0),x1=isDate?dt(s.x1):num(s.x1),y0=num(s.y0),y1=num(s.y1);
 if(s.xref?.endsWith('domain')&&y0===y1){f.add_layout(model('Span',{location:y0,dimension:'width',...style}));return;}
 if((s.yref==='paper'||s.yref?.endsWith('domain'))&&x0===x1){f.add_layout(model('Span',{location:x0,dimension:'height',...style}));return;}
 f.line([x0,x1],[y0,y1],style);
}
function fitEqual(f,bounds,el,h,reset=false,actualRatio=null){
 const [x0,x1,y0,y1]=bounds, width=Math.max(180,el.clientWidth-120),height=Math.max(150,h-75);
 const ratio=actualRatio||width/height, cx=(x0+x1)/2,cy=(y0+y1)/2;
 const rx=Math.max((x1-x0)/2,(y1-y0)/2*ratio,1)*1.07,ry=rx/ratio;
 setRange(f.x_range,cx-rx,cx+rx,reset);setRange(f.y_range,cy-ry,cy+ry,reset);
}
async function draw(el,payload,webgl){
 const layout=payload.layout||{},decoded=payload.data.map((t,i)=>decode(t,i,layout)),keys=Object.keys(layout).filter(k=>/^xaxis\d*$/.test(k));
 const pairs=keys.map(x=>{const y=x.replace('xaxis','yaxis');return {x,y,xa:layout[x]||{},ya:layout[y]||{},traces:decoded.filter(z=>z.xaxis===x&&z.yaxis===y)}});
 if(!pairs.length||decoded.some(z=>!pairs.some(a=>a.x===z.xaxis&&a.y===z.yaxis)))throw Error('Unsupported subplot layout');
 const colors=layout.colorway||C,shared=new Map(),entries=[],panels=[];
 const allDate=decoded.every(z=>z.isDate),h=layout.height||420,map=!!el.closest('[data-line-map]');
 // Keep common linked time/station range, also when an original panel has no valid series.
 for(const a of pairs){
  const ref=a.xa.matches?axkey(a.xa.matches,'x'):a.x;
  a.group=ref;a.isDate=a.traces.some(z=>z.isDate)||allDate;
  if(!shared.has(ref)){
   const members=pairs.filter(b=>(b.xa.matches?axkey(b.xa.matches,'x'):b.x)===ref);
   const vals=members.flatMap(b=>b.traces.flatMap(t=>t.xs));shared.set(ref,plotRange(layout[ref]||{},vals,a.isDate?1000:1));
  }
 }
 const byRow=new Map();
 for(const a of pairs){
  const ydom=a.ya.domain||[0,1],xdom=a.xa.domain||[0,1];
  const row=ydom[1].toFixed(5),col=xdom[0],linked=pairs.filter(b=>b.group===a.group).length>1;
  const last=!linked||!pairs.some(b=>b.group===a.group&&(b.ya.domain||[0,1])[1]<ydom[1]);
  const sub=(layout.annotations||[]).find(t=>t.xref==='paper'&&t.yref==='paper'&&Math.abs(t.x-(xdom[0]+xdom[1])/2)<.04&&Math.abs(t.y-ydom[1])<.025);
  const panelHeight=Math.max(190,Math.round((h-60)*(ydom[1]-ydom[0])+55));
  const f=Bokeh.Plotting.figure({height:panelHeight,sizing_mode:'stretch_width',title:sub?strip(sub.text):'',x_axis_type:a.isDate?'datetime':'linear',x_range:shared.get(a.group),
   y_range:Array.isArray(a.ya.range)?range(...a.ya.range.map(num)):model('DataRange1d',{}),
   x_axis_label:strip(last?(a.xa.title?.text||(a.isDate?'Timestamp (UTC)':'')):''),y_axis_label:strip(a.ya.title?.text||''),
   tools:map?'pan,wheel_zoom,box_zoom,reset,save,tap':'pan,wheel_zoom,box_zoom,reset,save',active_scroll:'wheel_zoom',
   output_backend:webgl&&a.traces.reduce((n,z)=>n+z.xs.length,0)>=10000&&usableGL()?'webgl':'canvas',toolbar_location:'right',background_fill_color:'#ffffff',border_fill_color:'#ffffff',
   outline_line_color:'#d7e0ea',min_border_left:70,min_border_right:15});
  f.title.text_font_size='13px';f.title.text_color='#263b54';
  f.xaxis.axis_label_text_font_style='normal';f.yaxis.axis_label_text_font_style='normal';
  f.grid.grid_line_color='#e5eaf0';
  if(!last)f.xaxis.visible=false;
  if(a.isDate){f.xaxes[0].formatter=model('DatetimeTickFormatter',{milliseconds:'%H:%M:%S.%3N',seconds:'%H:%M:%S',minsec:'%H:%M:%S',minutes:'%H:%M',hourmin:'%H:%M',hours:'%H:%M',days:'%d %b',months:'%b %Y',years:'%Y'});}
  else if(a.xa.tickformat==='.2f'||map)f.xaxes[0].formatter=model('NumeralTickFormatter',{format:'0.00'});
  if(a.ya.tickformat==='.2f'||map)f.yaxes[0].formatter=model('NumeralTickFormatter',{format:'0.00'});
  const groupEntries=a.traces.map(z=>addRenderer(f,z,colors,entries));
  const labels=groupEntries.filter(e=>e.kind!=='selection');
  if(labels.length){
   const items=labels.map(e=>model('LegendItem',{label:{value:e.n},renderers:e.r}));
   const legend=model('Legend',{items,location:map?'top_right':'top_left',click_policy:'hide',label_text_font_size:'10px',spacing:3,padding:5,background_fill_alpha:.88});
   f.add_layout(legend,map?'center':'above');if(!map)legend.orientation='horizontal';
  }
  const shapes=(layout.shapes||[]).filter(s=>axkey(String(s.xref).replace(' domain',''),'x')===a.x&&(s.yref==='paper'||axkey(String(s.yref).replace(' domain',''),'y')===a.y));
  // V7 event lines are single paper-height shapes; represent on each linked Bokeh panel.
  const paper=(layout.shapes||[]).filter(s=>s.yref==='paper'&&s.xref==='x'&&a.x!=='x'&&a.group===pairs[0].group);
  for(const s of [...shapes,...paper])span(f,s,a.isDate);
  if(a===pairs[0]){
   for(const t of layout.annotations||[])if(t.xref==='x'&&t.yref==='paper'&&t.text){const x=a.isDate?dt(t.x):num(t.x);if(valid(x))f.add_layout(model('Label',{x,y:4,y_units:'screen',text:strip(t.text),angle:Math.PI/2,text_font_size:'9px',text_color:'#536579',background_fill_color:'#fff',background_fill_alpha:.7}));}
  }
  if(a.ya.scaleanchor){
   if(map){
    const xx=a.traces.filter(t=>t.t.meta?.kind!=='circles').flatMap(t=>t.xs),yy=a.traces.filter(t=>t.t.meta?.kind!=='circles').flatMap(t=>t.ys);
    const rect=[...extent(xx),...extent(yy)];
    f.y_range=range(...padded(rect[2],rect[3]));fitEqual(f,rect,el,panelHeight,true);
   }else{
    // Bokeh computes 1:1 axes from all glyphs, including the QC tolerance
    // circle. A fixed range based only on measured points could clip it.
    f.x_range=model('DataRange1d',{});f.y_range=model('DataRange1d',{});f.match_aspect=true;
   }
  }
  if(!byRow.has(row))byRow.set(row,[]);
  byRow.get(row).push({f,col});
  panels.push({f,a,groupEntries,height:panelHeight});
 }
 const rows=[...byRow].sort((a,b)=>Number(b[0])-Number(a[0])).map(([_,r])=>r.sort((a,b)=>a.col-b.col).map(v=>v.f));
 const root=rows.length===1&&rows[0].length===1?rows[0][0]:Bokeh.Plotting.gridplot(rows,{sizing_mode:'stretch_width',merge_tools:true,toolbar_location:'right'});
 const title=document.createElement('h3');title.className='swl-bokeh-title';title.textContent=strip(layout.title?.text||'QC plot');
 const target=document.createElement('div');target.className='swl-bokeh-target';el.replaceChildren(title,target);
 el.style.minHeight='0px';
 const view=await Bokeh.Plotting.show(root,target);
 el.swlBokeh={view,panels,entries,shared,layout,root,meta:layout.meta||{},height:h};
 // Repeated series share visibility across panels, like Plotly legendgroup.
 let busy=false;
 for(const e of entries)if(e.group)for(const renderer of e.r)renderer.properties.visible.change.connect(()=>{
  if(busy)return;busy=true;for(const q of entries)if(q.group===e.group)for(const rr of q.r)rr.visible=renderer.visible;busy=false;
 });
 if(map)bindMap(el);
 return el.swlBokeh;
}
function timeFocus(el,start,end){for(const {f,a} of el.swlBokeh.panels)if(a.isDate)setRange(f.x_range,start,end)}
function resetTime(el){const seen=new Set();for(const {f,a} of el.swlBokeh.panels)if(a.isDate&&!seen.has(f.x_range)){seen.add(f.x_range);f.x_range.reset()}}
function resize(el,full=false){
 const st=el.swlBokeh;if(!st)return;
 if(st.panels.length===1){const panel=st.panels[0];panel.f.height=full?Math.max(320,innerHeight-(el.closest('[data-line-map]')?190:120)):panel.height;}
 // Bokeh's stretch_width models respond automatically to parent width.
}
function bindMap(el){
 const wrap=el.closest('[data-line-map]');if(!wrap||wrap.dataset.bound)return;wrap.dataset.bound='1';
 const data=JSON.parse(wrap.querySelector('.line-map-data').textContent),q=x=>wrap.querySelector('[data-map-'+x+']'),stations=data.stations,byId=new Map(stations.map(s=>[s.id,s])),list=q('stations'),search=q('search'),status=q('status'),{panels,entries}=el.swlBokeh,f=panels[0].f;
 const kinds=k=>entries.filter(e=>e.kind===k),circle=kinds('circles')[0],selected=kinds('selection')[0],plan=kinds('preplot')[0];
 const bounds=[...extent(entries.filter(e=>e.kind!=='circles').flatMap(e=>Array.from(e.source.data.x))),...extent(entries.filter(e=>e.kind!=='circles').flatMap(e=>Array.from(e.source.data.y)))];
 let active=null,filtered=stations,labels=false,legend=true,circles=false,selectionBusy=false;
 function number(input,def){return input.value!==''&&input.checkValidity()&&Number.isFinite(+input.value)?+input.value:def}
 function toggle(b,v,t){b.setAttribute('aria-pressed',String(v));b.textContent=t}
 function refresh(){const term=search.value.trim().toLowerCase();filtered=stations.filter(s=>s.id.toLowerCase().includes(term));list.replaceChildren();for(const s of filtered){const o=document.createElement('option');o.value=s.id;o.textContent=s.id+(s.x===null?' (no XY)':'');o.disabled=s.x===null;list.appendChild(o)}list.value=active||'';q('count').textContent=filtered.length+' of '+stations.length+' stations';q('prev').disabled=!filtered.some(s=>s.x!==null);q('next').disabled=q('prev').disabled}
 function selection(s){if(selected)selected.source.data={x:s?[s.x]:[],y:s?[s.y]:[]}}
 function aspect(){const v=el.swlBokeh.view;const frame=v?.frame?.bbox;return frame&&frame.width>0&&frame.height>0?frame.width/frame.height:Math.max(.1,(el.clientWidth-100)/Math.max(150,f.height-95))}
 function zoom(id){const s=byId.get(id);if(!s||s.x===null){status.textContent='No unambiguous coordinates for station '+id;return}
  if(!q('zoom').checkValidity()){q('zoom').reportValidity();return}active=id;list.value=id;const r=number(q('zoom'),data.zoom),ratio=aspect(),rx=r*Math.max(1,ratio),ry=r*Math.max(1,1/ratio);selection(s);setRange(f.x_range,s.x-rx,s.x+rx);setRange(f.y_range,s.y-ry,s.y+ry);
  status.textContent='Station '+id+' · '+s.source+' · E '+s.x.toFixed(3)+' m · N '+s.y.toFixed(3)+' m · zoom ±'+r+' m (short axis)';
 }
 function reset(){active=null;list.value='';selection(null);fitEqual(f,bounds,el,f.height,true,aspect());status.textContent=stations.length+' stations · select a station or click a map point to zoom.'}
 function move(step){const a=filtered.filter(s=>s.x!==null);if(!a.length)return;const i=a.findIndex(s=>s.id===active),j=i<0?(step>0?0:a.length-1):Math.min(a.length-1,Math.max(0,i+step));zoom(a[j].id);list.options[list.selectedIndex]?.scrollIntoView({block:'nearest'})}
 function rings(){if(!circle)return;if(!q('radius').checkValidity()){q('radius').reportValidity();return}const r=number(q('radius'),data.radius),x=[],y=[];for(const [e,n] of data.preplot){for(let i=0;i<=48;i++){const t=i*2*Math.PI/48;x.push(e+r*Math.cos(t));y.push(n+r*Math.sin(t))}x.push(NaN);y.push(NaN)}circle.source.data={x,y};circle.r.forEach(r=>r.visible=circles);toggle(q('circles'),circles,circles?'Hide circles':'Show circles')}
 let labelset=null;if(plan&&plan.source.data.station) {labelset=model('LabelSet',{source:plan.source,x:field('x'),y:field('y'),text:field('station'),text_font_size:'9px',text_color:'#394d63',x_offset:5,y_offset:4,visible:false});f.add_layout(labelset);}
 search.addEventListener('input',refresh);list.addEventListener('change',()=>zoom(list.value));list.addEventListener('dblclick',()=>zoom(list.value));
 q('prev').addEventListener('click',()=>move(-1));q('next').addEventListener('click',()=>move(1));q('reset').addEventListener('click',reset);q('zoom').addEventListener('change',()=>{if(active)zoom(active)});
 q('size').addEventListener('change',()=>{if(!q('size').checkValidity()){q('size').reportValidity();return}for(const e of [...kinds('dsr'),...kinds('preplot')])for(const r of e.r)if(r.glyph.marker!=null)r.glyph.size=number(q('size'),8)});
 q('circles').disabled=!circle;q('radius').disabled=!circle;q('radius').addEventListener('change',rings);q('circles').addEventListener('click',()=>{circles=!circles;rings()});
 if(circle)circle.r[0].properties.visible.change.connect(()=>{circles=circle.r[0].visible;toggle(q('circles'),circles,circles?'Hide circles':'Show circles')});
 q('labels').disabled=!labelset;q('labels').addEventListener('click',()=>{labels=!labels;if(labelset)labelset.visible=labels;toggle(q('labels'),labels,labels?'Hide labels':'Show labels')});
 q('legend').addEventListener('click',()=>{legend=!legend;for(const l of f.center.filter(v=>v instanceof Bokeh.Legend))l.visible=legend;toggle(q('legend'),legend,legend?'Hide legend':'Show legend')});
 for(const e of entries.filter(e=>e.source.data.station))e.source.selected.properties.indices.change.connect(()=>{if(selectionBusy)return;const i=e.source.selected.indices[0],id=e.source.data.station[i];if(id&&byId.has(id)){if(!filtered.some(s=>s.id===id)){search.value='';refresh()}zoom(id);selectionBusy=true;e.source.selected.indices=[];selectionBusy=false}});
 el.swlSelectStation=id=>{if(!filtered.some(s=>s.id===id)){search.value='';refresh()}zoom(id)};
 list.disabled=false;refresh();reset();if(el.dataset.pendingStation)el.swlSelectStation(el.dataset.pendingStation);
}
return {draw,timeFocus,resetTime,resize};
})();
