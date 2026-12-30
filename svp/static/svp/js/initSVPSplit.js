// Same independent, resizable workspace behavior used by Source QC.
export function initSVPSplit() {
  const root=document.getElementById("svpWorkspace"), grid=document.getElementById("svpSplitWrap"), divider=document.getElementById("svpDivider");
  if(!root||!grid||!divider||root.dataset.layoutBound==="1")return;
  root.dataset.layoutBound="1";
  const wide=window.matchMedia("(min-width:1200px)"), defaultWidth=43, key="seisweblog:svp-workspace-left";
  let width=defaultWidth, drag=null, frame=0;
  try{const v=Number(localStorage.getItem(key));if(v>=25&&v<=75)width=v;}catch(_){}
  const buttons={list:document.getElementById("btnExpandSVPList"),qc:document.getElementById("btnExpandSVPQC")};
  function limits(){
    const available=Math.max(grid.clientWidth-12,1);
    const min=Math.min(45,Math.max(25,100*315/available));
    return [min,Math.max(min,Math.min(75,100-100*440/available))];
  }
  function applyWidth(value,save=false){
    if(!wide.matches)return;
    const [min,max]=limits();width=Math.max(min,Math.min(max,value));
    root.style.setProperty("--svp-left-width",`calc(${width}% - ${12*width/100}px)`);
    divider.setAttribute("aria-valuemin",Math.round(min));divider.setAttribute("aria-valuemax",Math.round(max));divider.setAttribute("aria-valuenow",Math.round(width));
    if(save)try{localStorage.setItem(key,String(width));}catch(_){}
  }
  function fitHeight(){
    if(!wide.matches){root.style.removeProperty("--svp-pane-height");return;}
    const top=grid.getBoundingClientRect().top;
    root.style.setProperty("--svp-pane-height",Math.max(380,Math.floor(window.innerHeight-top-12))+"px");
    if(root.dataset.layout==="split")applyWidth(width);
  }
  function refreshView(){
    cancelAnimationFrame(frame);
    frame=requestAnimationFrame(()=>root.dispatchEvent(new CustomEvent("svp:layout-changed")));
  }
  function setLayout(mode){
    root.dataset.layout=wide.matches?mode:"split";
    for(const [kind,btn] of Object.entries(buttons)){
      if(!btn)continue;
      const expanded=root.dataset.layout===kind;
      const label=expanded?"Restore split layout":kind==="list"?"Expand profile list":"Expand QC panel";
      btn.title=label;btn.setAttribute("aria-label",label);btn.setAttribute("aria-pressed",String(expanded));
      const icon=btn.querySelector("i");icon.classList.toggle("fa-expand",!expanded);icon.classList.toggle("fa-compress",expanded);
    }
    fitHeight();refreshView();
  }
  for(const [kind,btn] of Object.entries(buttons))btn?.addEventListener("click",()=>setLayout(root.dataset.layout===kind?"split":kind));
  // If a profile is selected while the list is expanded, restore the split to show its plots.
  root.addEventListener("svp:show-profile",()=>{if(root.dataset.layout==="list")setLayout("split");});
  divider.addEventListener("pointerdown",e=>{
    if(!wide.matches||root.dataset.layout!=="split"||e.button!==0)return;
    e.preventDefault();drag=e.pointerId;divider.setPointerCapture(drag);root.classList.add("is-resizing");divider.classList.add("is-dragging");
  });
  divider.addEventListener("pointermove",e=>{
    if(drag!==e.pointerId)return;
    const rect=grid.getBoundingClientRect();applyWidth(100*(e.clientX-rect.left-6)/Math.max(1,rect.width-12));
  });
  function endDrag(e){
    if(drag!==e.pointerId)return;
    drag=null;root.classList.remove("is-resizing");divider.classList.remove("is-dragging");applyWidth(width,true);refreshView();
  }
  ["pointerup","pointercancel","lostpointercapture"].forEach(n=>divider.addEventListener(n,endDrag));
  divider.addEventListener("dblclick",()=>{applyWidth(defaultWidth,true);refreshView();});
  divider.addEventListener("keydown",e=>{
    const [min,max]=limits(),step=e.shiftKey?1:3;
    const next={ArrowLeft:width-step,ArrowRight:width+step,Home:min,End:max}[e.key];
    if(next===undefined)return;e.preventDefault();applyWidth(next,true);refreshView();
  });
  window.addEventListener("resize",fitHeight);
  wide.addEventListener("change",()=>setLayout("split"));
  if(typeof ResizeObserver!=="undefined")new ResizeObserver(fitHeight).observe(root.querySelector(".swl-svp-header"));
  setLayout("split");
}
