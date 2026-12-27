"""UTC receiver production forecasts and grouped operation logs.

Actuals are read-only DSR station counts. Working events are never modified;
optional calendar timestamps uniformly scale the working timeline by the
configured downtime factor, not by invented individual standby events.
"""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
import sqlite3

from .planner_engine.engine import connect
from .downtime import percentages

UTC=timezone.utc
SCENARIOS=('recommended','fastest','baseline')


def parse_utc(value):
    if value is None:return None
    text=str(value).strip()
    if not text:return None
    text=text.replace(' UTC','+00:00').replace('Z','+00:00')
    try:stamp=datetime.fromisoformat(text)
    except ValueError:
        stamp=None
        for fmt in ('%d/%m/%Y %H:%M:%S.%f','%d/%m/%Y %H:%M:%S','%d/%m/%Y %H:%M',
                    '%d/%m/%Y %H:%M:%S.%f%z','%d/%m/%Y %H:%M:%S%z',
                    '%d/%m/%Y','%d-%m-%Y %H:%M:%S.%f','%d-%m-%Y %H:%M:%S','%d.%m.%Y %H:%M:%S'):
            try:stamp=datetime.strptime(text,fmt);break
            except ValueError:pass
        if stamp is None:return None
    return stamp.replace(tzinfo=UTC) if stamp.tzinfo is None else stamp.astimezone(UTC)


def dsr_daily(path,config):
    """Match the chosen layout and line/station even for already completed work.

    Count each unique station once per operation, using its earliest valid UTC
    timestamp; duplicate timestamps on different dates are reported.
    """
    modes=('Deployment','Recovery')
    data={m:{} for m in modes}
    info={m:dict(available=False,invalid=0,conflicts=0,duplicates=0) for m in modes}
    tier,index=map(int,config['layout'].split('/'))
    selected=set(map(int,config['lines']))
    with closing(connect(path)) as db:
        cols={str(v[1]).casefold() for v in db.execute('PRAGMA table_info(DSR)')}
        if not {'line','station'}<=cols:return dict(counts=data,info=info)
        eligible=set()
        for l,s in db.execute('SELECT Line,Point FROM RPPreplot WHERE Tier=? AND PointIndex=?',(tier,index)):
            if l is not None and s is not None and int(l) in selected:eligible.add((int(l),int(s)))
        fields=[('Deployment','TimeStamp'),('Recovery','TimeStamp1')]
        fields=[(m,f) for m,f in fields if f.casefold() in cols]
        if not fields:return dict(counts=data,info=info)
        for mode,_ in fields:info[mode]['available']=True
        values={m:{} for m,_ in fields}
        conflicts={m:set() for m,_ in fields}
        sql='SELECT Line,Station,'+','.join(f for _,f in fields)+' FROM DSR'
        for l,s,*stamps in db.execute(sql):
            try:key=int(l),int(s)
            except (ValueError,TypeError,OverflowError):continue
            if key not in eligible:continue
            for (mode,_),raw in zip(fields,stamps):
                if raw is None or not str(raw).strip():continue
                stamp=parse_utc(raw)
                if stamp is None:
                    info[mode]['invalid']+=1;continue
                previous=values[mode].get(key)
                if previous is not None:
                    info[mode]['duplicates']+=1
                    if stamp.date()!=previous.date():conflicts[mode].add(key)
                    stamp=min(stamp,previous)
                values[mode][key]=stamp
        for mode,_ in fields:
            byline=defaultdict(Counter)
            for (line,_),stamp in values[mode].items():
                byline[line][stamp.date().isoformat()]+=1
            data[mode]={k:dict(v) for k,v in byline.items()}
            info[mode]['conflicts']=len(conflicts[mode])
    return dict(counts=data,info=info)


def timeline(config,basis='calendar'):
    start=parse_utc(config['startUTC'])
    if start is None:raise ValueError('Invalid UTC plan start date.')
    w,t=percentages(config)
    factor=1/(1-(w+t)/100) if basis=='calendar' else 1
    return start,factor


def _routes(scenario,scope,index):
    return scenario['routes'] if scope=='fleet' else [scenario['routes'][index]]


def actual_counts(actual,mode,lines):
    out=Counter()
    byline=actual.get('counts',{}).get(mode,{})
    for line in lines:out.update(byline.get(line,{}))
    return out


def daily_rows(scenario,config,actual,scope='fleet',index=0,basis='calendar',history=True):
    """Return (UTC date, planned station completions or None, actual or None).
    Missing DSR dates are not asserted to be zero production.
    """
    start,factor=timeline(config,basis)
    routes=_routes(scenario,scope,index)
    lines=set(map(int,config['lines'])) if scope=='fleet' else set(map(int,routes[0]['lines']))
    forecast=Counter()
    for route in routes:
        for e in route['events']:
            if e['kind']=='Station':
                d=(start+timedelta(seconds=e['end']*factor)).date().isoformat()
                forecast[d]+=sum(n is not None for n in e['n'])
    last=(start+timedelta(seconds=max(r['seconds'] for r in routes)*factor)).date()
    n_days=(last-start.date()).days+1
    if n_days>20000:raise ValueError('Forecast exceeds 20,000 calendar days; check speeds and downtime.')
    plan_dates={(start.date()+timedelta(days=i)).isoformat() for i in range(n_days)}
    measured=actual_counts(actual,config['mode'],lines)
    keys=plan_dates|set(measured) if history else plan_dates
    return [(k,forecast[k] if k in plan_dates else None,measured.get(k)) for k in sorted(keys)]


def _signature(e):
    return tuple((i,n[0]) for i,n in enumerate(e['n']) if n is not None)


def _line_text(signature):
    return ' / '.join(f'RL {line} (ROV {"AB"[i]})' for i,line in signature) or 'next work area'


def operation_log(scenario,config,scope='fleet',index=0):
    """Group consecutive work with the same active RL/ROV assignment.
    Rows preserve working offsets and exact half-open solver event ranges; other pauses/transfers break groups.
    """
    output=[]
    verb='Deployment' if config['mode']=='Deployment' else 'Recovery'
    indexed_routes=enumerate(scenario['routes']) if scope=='fleet' else [(index,scenario['routes'][index])]
    for route_index,route in indexed_routes:
        events=route['events']
        upcoming=[None]*len(events);sig=()
        for i in range(len(events)-1,-1,-1):
            if events[i]['kind']=='Station':sig=_signature(events[i])
            upcoming[i]=sig
        current=None
        def flush():
            nonlocal current
            if current is None:return
            if current['activity']==verb:
                tail=[]
                for i,(first,last) in sorted(current.pop('stations').items()):
                    tail.append(f'ROV {"AB"[i]} STA {first}'+(f'–{last}' if last!=first else ''))
                if tail:current['description']+=' · '+', '.join(tail)
                elif not current['nodes']:current['description']='Positioning for '+current['description']
            output.append(current);current=None
        for i,e in enumerate(events):
            kind=e['kind'];n=sum(v is not None for v in e['n'])
            if kind in ('Move','Station'):
                sig=upcoming[i]
                if current is None or current['activity']!=verb or current['signature']!=sig:
                    flush()
                    current=dict(vessel=route['name'],route_index=route_index,event_start=i,event_stop=i+1,activity=verb,start=e['t'],end=e['end'],
                                 description=f'{verb} along {_line_text(sig)}',nodes=0,signature=sig,stations={})
                current['end']=e['end'];current['event_stop']=i+1;current['nodes']+=n
                if kind=='Station':
                    for j,node in enumerate(e['n']):
                        if node is not None:
                            sta=node[1]
                            current['stations'][j]=(current['stations'].get(j,(sta,sta))[0],sta)
                continue
            flush()
            if e['end']<=e['t']:continue
            target=_line_text(upcoming[i])
            if kind=='Transit':
                onboard=e.get('transit_mode')=='onboard'
                activity='Long transit' if onboard else 'Short transit'
                description=f'{activity} to {target} (ROVs {"onboard" if onboard else "in water"})'
                if 'distance_m' in e:description+=f' · {e["distance_m"]/1852:.2f} NM'
                if 'speed_mps' in e:description+=f' at {e["speed_mps"]*3600/1852:.2f} kn'
            elif kind=='ROV transfer':
                activity='ROV transfer';description=f'ROV recovery/relaunch allowance before long transit to {target}'
            elif kind=='Basket':
                activity='Basket reload' if verb=='Deployment' else 'Basket unload'
                rovs=e.get('basket_rovs',[])
                counts=e.get('basket_nodes',[])
                due=e.get('basket_due',rovs)
                who=' / '.join(f'ROV {"AB"[i]} ({n} nodes'+(', same-pause top-up' if i not in due and verb=='Deployment' else ', same-pause unload' if i not in due else '')+')' for i,n in zip(rovs,counts))
                description=f'{activity}'+(f' for {who}' if who else '')+f' before continuing at {target}'
            else:
                activity=kind;description=kind
            output.append(dict(vessel=route['name'],route_index=route_index,event_start=i,event_stop=i+1,activity=activity,start=e['t'],end=e['end'],
                               description=description,nodes=n))
        flush()
    return sorted(output,key=lambda r:(r['start'],r['vessel'],r['end']))


def log_clock(row,config,basis='calendar'):
    start,factor=timeline(config,basis)
    a=start+timedelta(seconds=row['start']*factor)
    b=start+timedelta(seconds=row['end']*factor)
    return a,b,(row['end']-row['start'])*factor


def clock_text(d):
    return d.strftime('%Y-%m-%d %H:%M:%S')


def duration_text(seconds):
    h,r=divmod(round(seconds),3600)
    m,s=divmod(r,60)
    return f'{h:02d}:{m:02d}:{s:02d}'


def actual_note(actual,mode):
    if actual.get('error'):return 'DSR history could not be read: '+actual['error']
    info=actual.get('info',{}).get(mode,{})
    if not info.get('available'):return 'DSR timestamps unavailable for this operation.'
    notes=[]
    if info.get('invalid'):notes.append(f'{info["invalid"]:,} invalid non-empty timestamps skipped')
    if info.get('duplicates'):notes.append(f'{info["duplicates"]:,} repeated station records deduplicated')
    if info.get('conflicts'):notes.append(f'{info["conflicts"]:,} stations had differing UTC dates; earliest used')
    return '; '.join(notes)+'.' if notes else ''


def write_sheets(book,result,config):
    """Extend the existing optimizer export, retaining all prior sheets."""
    actual=result.get('actual_daily',{})
    daily=book.create_sheet('Daily production')
    daily.append(['Scenario','Scope','Operation','Date UTC','Theoretical calendar nodes','Theoretical working nodes','Actual DSR nodes'])
    log=book.create_sheet('Operation log')
    log.append(['Scenario','Vessel','Operation','Activity','Working start UTC','Working end UTC','Working duration h',
                'Calendar start UTC (estimate)','Calendar end UTC (estimate)','Calendar duration h (estimate)','Nodes','Description'])
    for key in SCENARIOS:
        if key not in result:continue
        scenario=result[key]
        scopes=[('fleet',0,'Fleet / all selected lines')]+[('selected',i,r['name']+' / assigned lines') for i,r in enumerate(scenario['routes'])]
        for scope,index,name in scopes:
            cal={k:(p,a) for k,p,a in daily_rows(scenario,config,actual,scope,index,'calendar')}
            work={k:(p,a) for k,p,a in daily_rows(scenario,config,actual,scope,index,'working')}
            for d in sorted(set(cal)|set(work)):
                p,a=cal.get(d,(None,None));w,aw=work.get(d,(None,None))
                daily.append([key,name,config['mode'],d,p,w,a if a is not None else aw])
        for row in operation_log(scenario,config):
            a,b,dt=log_clock(row,config,'working')
            ca,cb,cdt=log_clock(row,config,'calendar')
            log.append([key,row['vessel'],config['mode'],row['activity'],clock_text(a),clock_text(b),dt/3600,
                        clock_text(ca),clock_text(cb),cdt/3600,row['nodes'],row['description']])
    daily.append(['Note: Actual DSR counts repeat across scenarios; selected-vessel actuals are historical counts on assigned lines, not attributed to that vessel. Blank = no observation or outside forecast.'])
    daily.append(['Calendar estimates uniformly spread downtime over working time; nodes assigned by station-stop completion (UTC). '+actual_note(actual,config['mode'])])
    log.append(['Note: Calendar timestamps uniformly allocate configured downtime; they do not predict individual standby intervals.'])
    for sheet in (daily,log):
        sheet.freeze_panes='E2';sheet.auto_filter.ref=f'A1:{sheet.cell(sheet.max_row-(2 if sheet is daily else 1),sheet.max_column).coordinate}'
        for col in sheet.columns:sheet.column_dimensions[col[0].column_letter].width=24
    daily.column_dimensions['B'].width=32
    log.column_dimensions['L'].width=85
