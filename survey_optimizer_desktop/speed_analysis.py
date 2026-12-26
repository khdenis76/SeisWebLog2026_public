"""ROV motion analysis of actual BlackBox samples; no database writes."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime,timezone
from dataclasses import dataclass
import math
import sqlite3
import numpy as np
from .core import _ro,KNOT

@dataclass(frozen=True)
class BoxFile:
    id: int|None
    name: str
    config: str
    vessel: str
    rov1: str
    rov2: str

def _tables(db):
    return {r[0].casefold() for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}

def _columns(db,table):
    return {r[1].casefold():r[1] for r in db.execute(f'PRAGMA table_info({table})')}

def _file_list(db):
    tabs=_tables(db);cols=_columns(db,'BlackBox')
    if 'blackbox' not in tabs:return []
    configs={}
    if 'bbox_configs_list' in tabs:
        db.row_factory=sqlite3.Row
        for row in db.execute('SELECT * FROM BBox_Configs_List'):
            q={k.casefold():v for k,v in dict(row).items()};configs[q.get('id')]=q
    files=[]
    if 'file_fk' not in cols:return [BoxFile(None,'All BlackBox records','unassigned','','ROV 1','ROV 2')]
    if 'blackbox_files' in tabs:
        db.row_factory=sqlite3.Row
        for row in db.execute('SELECT * FROM BlackBox_Files ORDER BY ID'):
            q={k.casefold():v for k,v in dict(row).items()}
            cf=q.get('config_fk');cfg=configs.get(cf,{})
            files.append(BoxFile(q['id'],q.get('filename') or f"File {q['id']}",str(cf) if cf is not None else 'unassigned',
                                 str(cfg.get('vessel_name') or ''),str(cfg.get('rov1_name') or 'ROV 1'),str(cfg.get('rov2_name') or 'ROV 2')))
    linked={x.id for x in files}
    for row in db.execute('SELECT DISTINCT File_FK FROM BlackBox'):
        ident=row[0]
        if ident not in linked:files.append(BoxFile(ident,f'Unregistered file {ident}' if ident is not None else 'Unlinked records','unassigned','','ROV 1','ROV 2'))
    return files

def box_files(path):
    with closing(_ro(path)) as db:return _file_list(db)

def parse_timestamp(value):
    """ISO and DMY, fractional seconds, offsets. Naive values mean UTC."""
    if value is None:return math.nan
    text=str(value).strip()
    if not text:return math.nan
    try:d=datetime.fromisoformat(text.replace(' UTC','+00:00').replace('Z','+00:00'))
    except ValueError:
        d=None
        for fmt in ('%d/%m/%Y %H:%M:%S.%f','%d/%m/%Y %H:%M:%S','%d-%m-%Y %H:%M:%S.%f','%d-%m-%Y %H:%M:%S'):
            try:d=datetime.strptime(text,fmt);break
            except ValueError:pass
        if d is None:return math.nan
    if d.tzinfo is None:d=d.replace(tzinfo=timezone.utc)
    return d.timestamp()

def num(x):
    try:v=float(x)
    except (ValueError,TypeError,OverflowError):return math.nan
    return v if math.isfinite(v) else math.nan

def _stats(data,dt,mask):
    keep=np.isfinite(data)&mask
    if not np.any(keep):return dict(n=0,seconds=0.,mean=None,p50=None,p95=None,max=None)
    x=data[keep];weights=dt[keep]
    return dict(n=len(x),seconds=float(weights.sum()),mean=float(np.average(x,weights=weights)),
                p50=float(np.median(x)),p95=float(np.percentile(x,95)),max=float(np.max(x)))

def _stream(rows,settings,label):
    """Sort mixed timestamps, collapse duplicates, break at conflicting duplicates
    and at all file boundaries; derive interval velocities without resampling."""
    a=np.asarray(rows,dtype=float).reshape(-1,6)
    raw_count=len(a);badtime=int(np.sum(~np.isfinite(a[:,0])))
    a=a[np.isfinite(a[:,0])]
    if len(a)==0:return None
    a=a[np.argsort(a[:,0],kind='stable')]
    duplicate=conflict=0
    # Keep identical overlapping samples once. Keep conflicting samples as NaN
    # barriers so the neighbour intervals cannot bridge corrupt data.
    _,starts,counts=np.unique(a[:,0],return_index=True,return_counts=True)
    for i,n in zip(starts[counts>1],counts[counts>1]):
        duplicate+=n-1;vals=a[i:i+n,1:5];first=vals[0]
        same=np.all((vals==first)|(np.isnan(vals)&np.isnan(first)),axis=0)
        # Different reported SOG doesn't invalidate coordinate/depth if they agree.
        a[i,1:5][~same]=np.nan
        if not np.all(same):conflict+=1
    a=a[starts]
    ts=a[:,0];e,n,depth,sog,filekey=a[:,1:].T
    depth=depth*settings['sign']
    depth=np.where(depth>=0,depth,np.nan)
    sog=np.where((sog>=0)&(sog<=settings['max_h']),sog,np.nan)
    depth_display=depth.copy()
    dt=np.diff(ts);samefile=(filekey[:-1]==filekey[1:])
    timeok=(dt>0)&(dt<=settings['gap'])&samefile
    depthok=np.isfinite(depth)&(depth>=settings['min_depth'])
    water=depthok[:-1]&depthok[1:]
    coords=np.isfinite(e)&np.isfinite(n)&(e!=0)&(n!=0)
    goodxy=coords[:-1]&coords[1:]
    common=timeok&water
    h=np.full(len(dt),np.nan);v=h.copy();logged=h.copy()
    if len(dt):
        np.divide(np.hypot(np.diff(e),np.diff(n)),dt*KNOT,out=h,where=common&goodxy)
        np.divide(np.diff(depth),dt,out=v,where=common)
        logged=np.where(common,(sog[:-1]+sog[1:])/2,np.nan)
    spikeh=np.isfinite(h)&(h>settings['max_h']);spikev=np.isfinite(v)&(np.abs(v)>settings['max_v'])
    h[spikeh]=np.nan;v[spikev]=np.nan
    # Depth curve is disconnected at time/file gaps, not artificially interpolated.
    if len(dt):depth_display[1:]=np.where(timeok,depth_display[1:],np.nan)
    phase=np.full(len(dt),'Unknown',dtype='<U8')
    phase[np.isfinite(v)&(np.abs(v)<settings['threshold'])]='Level'
    phase[np.isfinite(v)&(v>=settings['threshold'])]='Descent'
    phase[np.isfinite(v)&(v<=-settings['threshold'])]='Ascent'
    stats=[]
    for ph in ('All','Descent','Ascent','Level','Unknown'):
        mask=np.ones(len(dt),dtype=bool) if ph=='All' else phase==ph
        hs=_stats(h,dt,mask);vs=_stats(np.abs(v),dt,mask);ss=_stats(logged,dt,mask)
        valid=mask&(np.isfinite(h)|np.isfinite(v)|np.isfinite(logged))
        distance=float(np.sum(h[mask&np.isfinite(h)]*dt[mask&np.isfinite(h)]*KNOT))
        vertical=float(np.sum(np.abs(v[mask&np.isfinite(v)])*dt[mask&np.isfinite(v)]))
        stats.append(dict(phase=ph,seconds=float(np.sum(dt[valid])),horizontal=hs,vertical=vs,reported=ss,
                          distance_m=distance,vertical_m=vertical))
    return dict(label=label,ts=ts,depth=depth_display,interval_t=ts[:-1]+dt/2,dt=dt,
                horizontal=h,vertical=v,reported=logged,phase=phase,stats=stats,
                diagnostics=dict(raw=raw_count,records=len(a),invalid_time=badtime,duplicates=int(duplicate),conflicts=conflict,
                    gaps=int(np.sum(~timeok)),depth_filtered=int(np.sum(timeok&~water)),invalid_xy=int(np.sum(common&~goodxy)),
                    horizontal_spikes=int(spikeh.sum()),vertical_spikes=int(spikev.sum())))

def analyze(path,ids,settings):
    settings=dict(settings)
    for k in ('gap','min_depth','threshold','max_h','max_v','sign'):settings[k]=float(settings[k])
    if not all(math.isfinite(settings[k]) for k in ('gap','min_depth','threshold','max_h','max_v','sign')) or settings['gap']<=0 or settings['min_depth']<0 or settings['threshold']<=0 or settings['max_h']<=0 or settings['max_v']<=settings['threshold'] or settings['sign'] not in (-1,1):
        raise ValueError('Invalid speed analysis filters. Max vertical speed must exceed the phase threshold.')
    if not ids:raise ValueError('Select at least one Black Box file.')
    rows=defaultdict(list);labels={};seen_file=0
    with closing(_ro(path)) as db:
        db.execute('BEGIN')
        files=[f for f in _file_list(db) if f.id in ids]
        cols=_columns(db,'BlackBox')
        if 'timestamp' not in cols:raise ValueError('BlackBox.TimeStamp is missing.')
        depth_suffix=settings.get('depth','Depth')
        if depth_suffix not in ('Depth','Depth1','Depth2'):raise ValueError('Invalid depth column.')
        pos_type=settings.get('position','INS')
        if pos_type not in ('INS','USBL'):raise ValueError('Invalid horizontal coordinate source.')
        have=any(all(f'rov{i}_{c}'.casefold() in cols for c in (depth_suffix,)) for i in (1,2))
        if not have:raise ValueError(f'No ROV {depth_suffix} columns in BlackBox.')
        for f in files:
            seen_file+=1;fields=['TimeStamp']
            for i in (1,2):fields.extend([f'ROV{i}_{pos_type}_Easting',f'ROV{i}_{pos_type}_Northing',f'ROV{i}_{depth_suffix}',f'ROV{i}_SOG'])
            sql='SELECT '+','.join('"'+cols[k.casefold()]+'"' if k.casefold() in cols else 'NULL' for k in fields)+' FROM BlackBox'
            params=()
            if 'file_fk' in cols:
                if f.id is None:sql+=' WHERE File_FK IS NULL'
                else:sql+=' WHERE File_FK=?';params=(f.id,)
            for row in db.execute(sql,params):
                ts=parse_timestamp(row[0])
                for i in (1,2):
                    key=(f.config if f.config!='unassigned' else f'unassigned file {f.id}',f.vessel,i,f.rov1 if i==1 else f.rov2)
                    vals=[num(v) for v in row[1+4*(i-1):1+4*i]]
                    if not any(np.isfinite(vals)):continue
                    labels[key]=f'{key[3]}'+(f' · {f.vessel}' if f.vessel else '')+f' · config {f.config} / ROV {i}'
                    rows[key].append([ts,*vals,seen_file])
    streams=[]
    for key,r in rows.items():
        s=_stream(r,settings,labels[key])
        if s is not None:streams.append(s)
    if not streams:raise ValueError('No usable ROV timestamps/data found in the chosen files.')
    return dict(streams=streams,settings=settings,files=seen_file)

def export_csv(path,result):
    """Export full-resolution filtered interval data; blank = invalid/unavailable."""
    import csv
    with open(path,'w',newline='',encoding='utf-8-sig') as f:
        w=csv.writer(f);w.writerow(['ROV','Interval midpoint UTC','dt_s','Horizontal_kn','Reported_SOG_kn','Vertical_m_s_positive_down','Phase'])
        for s in result['streams']:
            for t,dt,h,reported,v,phase in zip(s['interval_t'],s['dt'],s['horizontal'],s['reported'],s['vertical'],s['phase']):
                name=s['label']
                if name.startswith(('=','+','-','@')):name="'"+name
                w.writerow([name,datetime.fromtimestamp(t,timezone.utc).isoformat(),dt,*[float(x) if np.isfinite(x) else '' for x in (h,reported,v)],phase])

def export_summary(path,result):
    from openpyxl import Workbook
    from openpyxl.styles import Font,PatternFill
    from openpyxl.utils import get_column_letter
    book=Workbook();settings=book.active;settings.title='Filters';settings.append(['Setting','Value'])
    for k,v in result['settings'].items():settings.append([k,v])
    settings.append(['Files',result['files']])
    settings.append(['Definitions','Means time-weighted; P50/P95 unweighted across valid intervals. Vertical stats are absolute speeds.'])
    page=book.create_sheet('ROV phase statistics')
    page.append(['ROV','Phase','Valid minutes','Horizontal minutes','Horizontal mean kn','Horizontal P50 kn','Horizontal P95 kn','Horizontal max kn','Vertical minutes','Vertical mean m/s','Vertical P50 m/s','Vertical P95 m/s','Vertical max m/s','Logged mean kn','Horizontal distance m','Vertical travel m'])
    diag=book.create_sheet('QC counts')
    keys=list(result['streams'][0]['diagnostics']);diag.append(['ROV',*keys])
    for s in result['streams']:
        for r in s['stats']:
            h,v,reported=(r[k] for k in ('horizontal','vertical','reported'))
            page.append([s['label'],r['phase'],r['seconds']/60,h['seconds']/60,*[h[k] for k in ('mean','p50','p95','max')],v['seconds']/60,*[v[k] for k in ('mean','p50','p95','max')],reported['mean'],r['distance_m'],r['vertical_m']])
        diag.append([s['label'],*[s['diagnostics'][k] for k in keys]])
    for p in book:
        p.freeze_panes='C2'
        for cell in p[1]:cell.font=Font(bold=True,color='FFFFFF');cell.fill=PatternFill('solid',fgColor='20374C')
        for row in p.iter_rows():
            for cell in row:
                if cell.data_type=='f':cell.data_type='s'
                elif isinstance(cell.value,float):cell.number_format='0.000'
        for i in range(1,p.max_column+1):p.column_dimensions[get_column_letter(i)].width=48 if i==1 else 22
    book.save(path)
