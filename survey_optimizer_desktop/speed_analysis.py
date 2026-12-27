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
    return v if math.isfinite(v) and v not in (-2147483648,2147483647) else math.nan

def _stats(data,dt,mask):
    keep=np.isfinite(data)&mask
    if not np.any(keep):return dict(n=0,seconds=0.,mean=None,p50=None,p95=None,max=None)
    x=data[keep];weights=dt[keep]
    return dict(n=len(x),seconds=float(weights.sum()),mean=float(np.average(x,weights=weights)),
                p50=float(np.median(x)),p95=float(np.percentile(x,95)),max=float(np.max(x)))

def _segments(mask):
    """Half-open runs of True values."""
    edges=np.flatnonzero(np.diff(np.r_[False,mask,False].astype(np.int8)))
    return zip(edges[::2],edges[1::2])

def _depth_convention(depth,requested,min_depth,field_name=''):
    """Prefer explicit elevation/height mapping. Otherwise infer only dominant
    underwater sign; surface-only or mixed data needs a manual choice."""
    if requested in (-1,1):return int(requested),'Manual'
    name=str(field_name or '').casefold()
    if any(k in name for k in ('elevation','msl height')):return -1,'Elevation mapping'
    shallow=depth[np.isfinite(depth)&(np.abs(depth)>=max(20.,min_depth))&(np.abs(depth)<=12000)]
    if len(shallow)<5:
        shallow=depth[np.isfinite(depth)&(np.abs(depth)>=max(2.,min_depth))&(np.abs(depth)<=12000)]
    if len(shallow)<5:return None,'No convincing underwater depth samples'
    # Large magnitude values separate above-water elevation from subsea depth.
    deep=shallow[np.abs(shallow)>=max(2.,np.percentile(np.abs(shallow),90)*.25)]
    if len(deep)<5:return None,'Insufficient deep samples for automatic sign'
    fraction=float(np.mean(deep<0))
    if fraction>=.95:return -1,'Dominant negative underwater values'
    if fraction<=.05:return 1,'Dominant positive underwater values'
    return None,'Mixed positive/negative depth values — choose convention manually'

def _smooth_vertical(ts,raw,window):
    """Centered time-weighted rate over a continuous valid span. Integrate
    interval rates using their actual dt, not the number of samples. Never
    bridge a missing, invalid or spike interval. At least half the requested
    span must be available; use the unaveraged rate when window is zero."""
    if not window:return raw.copy()
    result=np.full(len(raw),np.nan)
    for a,b in _segments(np.isfinite(raw)):
        x=ts[a:b+1];dt=np.diff(x)
        if x[-1]-x[0]<window*.5:continue
        span=np.r_[0.,np.cumsum(raw[a:b]*dt)]
        mid=x[:-1]+dt/2
        left=np.maximum(x[0],mid-window*.5)
        right=np.minimum(x[-1],mid+window*.5)
        width=right-left;valid=width>=window*.5-1e-8
        change=np.interp(right,x,span)-np.interp(left,x,span)
        np.divide(change,width,out=result[a:b],where=valid&(width>0))
    return result

def _phases(v,dt,threshold,minimum_duration):
    phase=np.full(len(v),'Unknown',dtype='<U10')
    phase[np.isfinite(v)&(np.abs(v)<threshold)]='Level'
    phase[np.isfinite(v)&(v>=threshold)]='Descent'
    phase[np.isfinite(v)&(v<=-threshold)]='Ascent'
    if minimum_duration>0:
        for kind in ('Descent','Ascent'):
            for a,b in _segments(phase==kind):
                if float(dt[a:b].sum())<minimum_duration:phase[a:b]='Transient'
    return phase

def _stream(rows,settings,label,field_name=""):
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
    sign,sign_reason=_depth_convention(depth,settings['sign'],settings['min_depth'],field_name)
    if sign is None:raise ValueError(f'{label}: {sign_reason}. Select Positive down or Negative down.')
    depth=depth*sign
    # Preserve above-water elevation in depth plots; only underwater endpoints
    # pass the minimum-depth QC. Reject physically impossible/sentinel depths.
    invalid_depth=np.isfinite(depth)&(np.abs(depth)>12000)
    depth=np.where(invalid_depth,np.nan,depth)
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
    raw_v=v.copy()
    v=_smooth_vertical(ts,raw_v,settings.get('window',0))
    primary=logged if settings.get('position','INS')=='SOG' else h
    # Depth curve is disconnected at time/file gaps, not artificially interpolated.
    if len(dt):depth_display[1:]=np.where(timeok,depth_display[1:],np.nan)
    phase=_phases(v,dt,settings['threshold'],settings.get('phase_min',0))
    stats=[]
    for ph in ('All','Descent','Ascent','Level','Level moving','Transient','Unknown'):
        mask=np.ones(len(dt),dtype=bool) if ph=='All' else phase==ph
        if ph=='Level moving':mask=(phase=='Level') & (primary>=settings.get('moving_min',.3))
        hs=_stats(primary,dt,mask);vs=_stats(np.abs(v),dt,mask);ss=_stats(logged,dt,mask);ds=_stats(h,dt,mask)
        valid=mask&(np.isfinite(primary)|np.isfinite(v))
        distance=float(np.sum(primary[mask&np.isfinite(primary)]*dt[mask&np.isfinite(primary)]*KNOT))
        vertical=float(np.sum(np.abs(v[mask&np.isfinite(v)])*dt[mask&np.isfinite(v)]))
        stats.append(dict(phase=ph,seconds=float(np.sum(dt[valid])),horizontal=hs,vertical=vs,reported=ss,derived=ds,
                          distance_m=distance,vertical_m=vertical))
    return dict(label=label,ts=ts,depth=depth_display,interval_t=ts[:-1]+dt/2,dt=dt,
                horizontal=primary,derived=h,vertical=v,vertical_raw=raw_v,reported=logged,phase=phase,stats=stats,
                depth_sign=sign,sign_reason=sign_reason,
                diagnostics=dict(raw=raw_count,records=len(a),invalid_time=badtime,duplicates=int(duplicate),conflicts=conflict,
                    gaps=int(np.sum(~timeok)),depth_filtered=int(np.sum(timeok&~water)),invalid_xy=int(np.sum(common&~goodxy)),
                    horizontal_spikes=int(spikeh.sum()),vertical_spikes=int(spikev.sum()),invalid_depth=int(invalid_depth.sum()),missing_sog=int(np.sum(common&~np.isfinite(logged))),vertical_unaveraged=int(np.sum(np.isfinite(raw_v)&~np.isfinite(v)))))

def analyze(path,ids,settings):
    settings=dict(settings)
    settings.setdefault('window',0);settings.setdefault('phase_min',0);settings.setdefault('moving_min',.3)
    for k in ('gap','min_depth','threshold','max_h','max_v','sign','window','phase_min','moving_min'):settings[k]=float(settings[k])
    if not all(math.isfinite(settings[k]) for k in ('gap','min_depth','threshold','max_h','max_v','sign')) or settings['gap']<=0 or settings['min_depth']<0 or settings['threshold']<=0 or settings['max_h']<=0 or settings['max_v']<=settings['threshold'] or settings['sign'] not in (-1,0,1) or not all(math.isfinite(settings[k]) and settings[k]>=0 for k in ('window','phase_min','moving_min')) or settings['moving_min']>settings['max_h']:
        raise ValueError('Invalid speed analysis filters. Max vertical speed must exceed the phase threshold.')
    if not ids:raise ValueError('Select at least one Black Box file.')
    rows=defaultdict(list);labels={};mappings={};has_data=set();seen_file=0
    with closing(_ro(path)) as db:
        db.execute('BEGIN')
        files=[f for f in _file_list(db) if f.id in ids]
        cols=_columns(db,'BlackBox')
        if 'timestamp' not in cols:raise ValueError('BlackBox.TimeStamp is missing.')
        depth_suffix=settings.get('depth','Depth')
        if depth_suffix not in ('Depth','Depth1','Depth2'):raise ValueError('Invalid depth column.')
        pos_type=settings.get('position','INS')
        if pos_type not in ('SOG','INS','USBL'):raise ValueError('Invalid horizontal speed source.')
        coord_type='INS' if pos_type=='SOG' else pos_type
        # The source header persisted by SeisWebLog is authoritative for
        # elevation mappings. Old configurations without mappings fall back to sign inference.
        if 'bbox_config' in _tables(db):
            cols_map=_columns(db,'BBox_Config')
            if {'config_fk','fieldname','filecolumn'}<=set(cols_map):
                sql_map='SELECT CONFIG_FK,FieldName,FileColumn FROM BBox_Config'
                if 'inuse' in cols_map:sql_map+=' WHERE COALESCE(inUse,0)=1'
                for cf,field,source_header in db.execute(sql_map):
                    mappings[(str(cf),str(field).casefold())]=str(source_header or '')
        have=any(all(f'rov{i}_{c}'.casefold() in cols for c in (depth_suffix,)) for i in (1,2))
        if not have:raise ValueError(f'No ROV {depth_suffix} columns in BlackBox.')
        for f in files:
            seen_file+=1;fields=['TimeStamp']
            for i in (1,2):fields.extend([f'ROV{i}_{coord_type}_Easting',f'ROV{i}_{coord_type}_Northing',f'ROV{i}_{depth_suffix}',f'ROV{i}_SOG'])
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
                    if any(np.isfinite(vals)):has_data.add(key)
                    labels[key]=f'{key[3]}'+(f' · {f.vessel}' if f.vessel else '')+f' · config {f.config} / ROV {i}'
                    rows[key].append([ts,*vals,seen_file])
    streams=[];warnings=[]
    for key,r in rows.items():
        if key not in has_data:continue
        try:s=_stream(r,settings,labels[key],mappings.get((key[0],f'rov{key[2]}_{depth_suffix}'.casefold()),''))
        except ValueError as exc:
            warnings.append(str(exc));continue
        if s is not None:
            streams.append(s)
            if not s['stats'][0]['horizontal']['n'] and not s['stats'][0]['vertical']['n']:
                warnings.append(f'{s["label"]}: no valid submerged speed intervals; check depth mapping/sign and filters.')
            elif settings.get('position')=='SOG' and not s['stats'][0]['horizontal']['n']:
                warnings.append(f'{s["label"]}: recorded SOG unavailable; check mapping or select derived INS/USBL.')
    if not streams:raise ValueError('; '.join(warnings) or 'No usable ROV timestamps/data found in the chosen files.')
    return dict(streams=streams,settings=settings,files=seen_file,warnings=warnings)

def export_csv(path,result):
    """Export full-resolution filtered interval data; blank = invalid/unavailable."""
    import csv
    with open(path,'w',newline='',encoding='utf-8-sig') as f:
        w=csv.writer(f);w.writerow(['ROV','Interval midpoint UTC','dt_s','Selected_horizontal_kn','Reported_SOG_kn','Coordinate_derived_kn','Vertical_averaged_m_s_positive_down','Vertical_raw_m_s_positive_down','Phase'])
        for s in result['streams']:
            for t,dt,h,reported,derived,v,raw,phase in zip(s['interval_t'],s['dt'],s['horizontal'],s['reported'],s['derived'],s['vertical'],s['vertical_raw'],s['phase']):
                name=s['label']
                if name.startswith(('=','+','-','@')):name="'"+name
                w.writerow([name,datetime.fromtimestamp(t,timezone.utc).isoformat(),dt,*[float(x) if np.isfinite(x) else '' for x in (h,reported,derived,v,raw)],phase])

def export_summary(path,result):
    from openpyxl import Workbook
    from openpyxl.styles import Font,PatternFill
    from openpyxl.utils import get_column_letter
    book=Workbook();settings=book.active;settings.title='Filters';settings.append(['Setting','Value'])
    for k,v in result['settings'].items():settings.append([k,v])
    settings.append(['Files',result['files']])
    for s in result['streams']:settings.append([s['label'],f'Depth sign {s["depth_sign"]:+d}: {s["sign_reason"]}'])
    for warning in result.get('warnings',[]):settings.append(['Warning',warning])
    settings.append(['Definitions','Means time-weighted; P50/P95 unweighted across valid intervals. Vertical stats are absolute speeds. Level moving is a subset of Level, not an additional phase.'])
    page=book.create_sheet('ROV phase statistics')
    page.append(['ROV','Phase','Valid minutes','Horizontal minutes','Selected H mean kn','Selected H P50 kn','Selected H P95 kn','Selected H max kn','Vertical minutes','Vertical mean m/s','Vertical P50 m/s','Vertical P95 m/s','Vertical max m/s','Logged SOG mean kn','Logged SOG P50 kn','Logged SOG P95 kn','Derived mean kn','Derived P50 kn','Derived P95 kn','Selected horizontal distance m','Vertical travel m'])
    diag=book.create_sheet('QC counts')
    keys=list(result['streams'][0]['diagnostics']);diag.append(['ROV',*keys])
    for s in result['streams']:
        for r in s['stats']:
            h,v,reported=(r[k] for k in ('horizontal','vertical','reported'))
            page.append([s['label'],r['phase'],r['seconds']/60,h['seconds']/60,*[h[k] for k in ('mean','p50','p95','max')],v['seconds']/60,*[v[k] for k in ('mean','p50','p95','max')],*[reported[k] for k in ('mean','p50','p95')],*[r['derived'][k] for k in ('mean','p50','p95')],r['distance_m'],r['vertical_m']])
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
