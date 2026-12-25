"""Vectorized display preparation; no change to full-resolution QC statistics."""
import numpy as np
import pandas as pd

def sample_time_series(x,y,limit):
    """Return the same first-min/first-max bins and invalid-run boundaries as V6.

    Insert a NaN immediately before a timestamp gap (same timestamp) to break the
    Plotly line. Keep display precision and all gap/validity transition edges.
    All statistical calculations must continue to use the original data.
    """
    n=len(y)
    values=pd.to_numeric(y,errors="coerce").to_numpy(dtype=np.float64,na_value=np.nan)
    times=x.to_numpy(dtype="datetime64[ns]")
    valid=~np.isnan(values)
    # V6 uses the positive median interval, based on original samples.
    secs=x.diff().dt.total_seconds().to_numpy(dtype=float)
    positive=secs[secs>0]
    threshold=max(10,float(np.median(positive))*6) if len(positive) else 10
    gaps=secs>threshold
    if n: gaps[0]=False
    sampled=bool(limit and n>limit)
    if sampled:
        step=max(1,(n+max(1,limit//2)-1)//max(1,limit//2))
        starts=np.arange(0,n,step)
        bins=np.arange(n)//step
        # Use one reduction per bin, then take the first matching original
        # index, exactly like pandas idxmin/idxmax (including tied extrema).
        lo=np.minimum.reduceat(np.where(valid,values,np.inf),starts)
        hi=np.maximum.reduceat(np.where(valid,values,-np.inf),starts)
        ix=np.arange(n)
        mi=np.full(len(starts),n,dtype=np.intp);ma=mi.copy()
        np.minimum.at(mi,bins,np.where(valid&(values==lo[bins]),ix,n))
        np.minimum.at(ma,bins,np.where(valid&(values==hi[bins]),ix,n))
        mi=np.where(mi==n,starts,mi);ma=np.where(ma==n,starts,ma)
        changes=np.flatnonzero((valid!=np.r_[False,valid[:-1]])|gaps)
        ids=np.unique(np.concatenate(([0,n-1],mi,ma,changes,changes[changes>0]-1)))
    else:
        ids=np.arange(n,dtype=np.intp)
    # Build output arrays in one pass; no Python iteration of individual rows.
    repeats=1+gaps[ids].astype(np.intp)
    out_x=np.repeat(times[ids],repeats)
    out_y=np.full(len(out_x),np.nan,dtype=np.float64)
    out_y[np.cumsum(repeats)-1]=values[ids]
    return out_x,out_y,sampled

def add_event_markers(fig,events,labels=False):
    """A single paper-height line per event, instead of one per subplot.

    All time axes in these figures share the same UTC x range, so the line
    still passes through every subplot. Add the complete list once, avoiding
    repeated Plotly shape validation and copying of all preceding shapes.
    """
    events=list(events)
    if not events:return
    shapes=list(fig.layout.shapes or ())
    annotations=list(fig.layout.annotations or ())
    for event in events:
        t=pd.Timestamp(event["t"]).isoformat()
        col=event.get("color") or ("#8396a9" if event.get("phase")=="Deployment" else "#ad936e")
        shapes.append(dict(type="line",xref="x",yref="paper",x0=t,x1=t,y0=0,y1=1,
                           line=dict(color=col,width=.65,dash="dot" if labels else "solid"),layer="above"))
    if labels:
        import html,math
        stride=max(1,math.ceil(len(events)/28))
        for event in events[::stride]:
            annotations.append(dict(x=pd.Timestamp(event["t"]).isoformat(),y=1,xref="x",yref="paper",
                text=html.escape(event["station"]+" "+event["phase"][0]),showarrow=False,textangle=-90,yanchor="top",
                font=dict(size=9,color="#536579"),bgcolor="rgba(255,255,255,.65)"))
    fig.update_layout(shapes=shapes,annotations=annotations)
