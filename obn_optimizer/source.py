"""Surface seismic source planning. Coordinates in metres and times in seconds."""
import math
from contextlib import closing
from datetime import datetime, timezone, timedelta
from itertools import groupby
from .engine import connect
from .turns import connect_turn, sample
from .sail import geometry

KNOT = 1852 / 3600


def source_layouts(path):
    with closing(connect(path)) as db:
        return list(db.execute('SELECT Tier,PointIndex,Line,count(*) FROM SPPreplot GROUP BY Tier,PointIndex,Line ORDER BY 1,2,3'))


def shift(p,h,d):
    return [p[0]+d*math.cos(h),p[1]+d*math.sin(h)]


def read_lines(path, c):
    tier,index = map(int,c['layout'].split('/'))
    wanted = set(map(int,c['lines']))
    if not wanted:
        raise ValueError('Select source lines first.')
    result = {}
    with closing(connect(path)) as db:
        rows = db.execute('SELECT Line,Point,X,Y FROM SPPreplot WHERE Tier=? AND PointIndex=? ORDER BY Line,Point',(tier,index))
        for line,block in groupby(rows,lambda row:int(row[0])):
            if line not in wanted:
                continue
            points=[]
            length=seconds=0.
            for _,sp,x,y in block:
                if x is None or y is None or sp is None:
                    raise ValueError(f'SL {line} has missing shotpoint data.')
                p=[float(x),float(y)]
                if not all(map(math.isfinite,p)) or not any(p):
                    raise ValueError(f'Invalid coordinates SL {line} SP {sp}.')
                if points:
                    gap=math.dist(points[-1],p)
                    if last==sp or gap==0:
                        raise ValueError(f'Duplicate shotpoint or position SL {line} SP {sp}.')
                else:
                    first=sp
                last=sp
                points.append(p)
            if len(points)<2:
                raise ValueError(f'SL {line} requires at least two preplot points.')
            try:
                track,h0,h1=geometry(points,c['track'],c['window'])
            except ValueError as err:
                raise ValueError(f'SL {line}: {err}') from err
            for a,b in zip(track,track[1:]):
                gap=math.dist(a,b)
                length+=gap
                seconds+=max(gap/c['speed'],c['interval'])
            stride=max(1,math.ceil(len(points)/160))
            display=[track[0],track[-1]] if c['track']=='straight' else track[:-1:stride]+[track[-1]]
            result[line]=dict(line=line,shots=len(points),metres=length,shoot=seconds,
                in_h=[h0,h1+math.pi],out_h=[h1,h0+math.pi],
                points=display,sp=[first,last],
                entry=[shift(track[0],h0,-c['lead']),shift(track[-1],h1,c['lead'])],
                exit=[shift(track[-1],h1,c['tail']),shift(track[0],h0,-c['tail'])])
    if wanted!=set(result):
        raise ValueError('Source layout changed. Refresh and reselect lines.')
    return result


def compute(path,raw):
    c={k:float(raw[k]) for k in ['speed','transit','lead','tail','interval','turn','efficiency']}
    if not all(math.isfinite(v) and v>=0 for v in c.values()) or min(c['speed'],c['transit'],c['efficiency'])<=0 or c['efficiency']>100:
        raise ValueError('Check speeds, times, distances and efficiency (0–100%).')
    c.update(layout=raw['layout'],lines=raw['lines'],track=raw.get('track','straight'),
             window=int(raw.get('window',41)))
    if not 5<=c['window']<=501:
        raise ValueError('Spline window must be between 5 and 501 shotpoints.')
    style=raw.get('style','legacy')
    pattern=raw.get('sequence','auto')
    step=int(raw.get('step',2))
    radius=float(raw.get('radius',500))
    turn_speed=float(raw.get('turnSpeed',c['speed']))
    if style not in ('auto','drop','tangent','legacy') or pattern not in ('auto','adjacent','skip'):
        raise ValueError('Invalid turn or shooting pattern.')
    if not 0<radius<=1e6 or not 0<turn_speed<=1e4 or not 2<=step<=10000:
        raise ValueError('Check turn radius, turn speed and line step.')
    groups=read_lines(path,c)
    vessels=raw['fleet']
    if not 1<=len(vessels)<=50:
        raise ValueError('Choose 1 to 50 vessels.')
    names=[v['name'].strip() for v in vessels]
    if not all(names) or len(set(n.casefold() for n in names))!=len(names):
        raise ValueError('Vessel names must be unique and nonempty.')
    start=datetime.fromisoformat(raw['startUTC'].replace('Z','+00:00')).astimezone(timezone.utc)
    def utc(t):
        return (start+timedelta(seconds=t)).strftime('%Y-%m-%d %H:%M:%S')
    direction=raw['direction']
    sides={'auto':(0,1),'alternate':(0,1),'ascending':(0,),'descending':(1,)}[direction]
    run=(c['lead']+c['tail'])/c['speed']
    factor=100/c['efficiency']
    # Allocate adjacent lines by estimated acquisition work, then route each block.
    keys=list(groups)
    loads=[groups[k]['shoot']+run+c['turn']*60 for k in keys]
    blocks=[]
    i=0
    for left in range(min(len(keys),len(vessels)),0,-1):
        target=sum(loads[i:])/left
        j=i+1
        load=loads[i]
        while j<=len(keys)-left and (left==1 or abs(load+loads[j]-target)<=abs(load-target)):
            load+=loads[j]
            j+=1
        blocks.append(keys[i:j])
        i=j

    def route(idx,block,greedy):
        if greedy and pattern=='skip':
            passes=[block[i::step] for i in range(min(step,len(block)))]
            order=[k for i,part in enumerate(passes) for k in (part[::-1] if i%2 else part)]
        else:
            order=block
        pending=dict.fromkeys(order)
        coord=vessels[idx]['start'].strip()
        pos=list(map(float,coord.split(','))) if coord else groups[block[0]]['entry'][sides[0]]
        if len(pos)!=2 or not all(map(math.isfinite,pos)):
            raise ValueError('Enter vessel start as E,N in metres.')
        origin=pos
        rows=[]
        t=0.
        while pending:
            choices=pending if greedy and pattern=='auto' else [next(iter(pending))]
            best_cost=float('inf')
            for k in choices:
                for s in sides:
                    if direction=='alternate' and rows and s==rows[-1]['side']:
                        continue
                    target=groups[k]['entry'][s]
                    direct=math.dist(pos,target)
                    if direct/max(c['transit'],turn_speed)>best_cost:
                        continue
                    if not rows or style=='legacy':
                        candidate=dict(seconds=direct/c['transit'],straight=direct,arc=0,
                            code='S',pattern='Approach' if not rows else 'Straight',fallback=False)
                    else:
                        candidate=connect_turn(pos,depart,target,groups[k]['in_h'][s],
                                               radius,turn_speed,c['transit'],style)
                    if candidate['seconds']<best_cost:
                        best_cost=candidate['seconds']
                        key,side,link=k,s,candidate
            del pending[key]
            line=groups[key]
            target=line['entry'][side]
            if 'parts' in link:
                path,end_pos,end_h=sample(pos,depart,radius,link['parts'])
                if math.dist(end_pos,target)>0.001 or abs(math.remainder(end_h-line['in_h'][side],math.tau))>1e-6:
                    raise ValueError('Turn geometry check failed for SL '+str(key))
            else:
                path=[['transit',[pos,target]]]
            distance=link['straight']
            transit=distance/c['transit']
            turn=link['arc']/turn_speed+(c['turn']*60 if rows else 0.)
            depart=line['out_h'][side]
            shoot=line['shoot']
            work=transit+turn+run+shoot
            first=t+(transit+turn+c['lead']/c['speed'])*factor
            end=t+work*factor
            rows.append(dict(line=key,side=side,path=path,arc=link['arc'],pattern=link['pattern'],
                code=link['code'],fallback=link['fallback'],first=line['sp'][side],last=line['sp'][1-side],
                shots=line['shots'],metres=line['metres'],travel=distance,shoot=shoot,transit=transit,
                run=run,turn=turn,loss=work*(factor-1),begin=utc(t),firstUTC=utc(first),
                lastUTC=utc(first+shoot*factor),end=utc(end),seconds=work*factor))
            t=end
            pos=line['exit'][side]
        totals={k:sum(r[k] for r in rows) for k in ('shoot','transit','run','turn','loss','shots','metres','travel','arc')}
        return dict(**totals,name=names[idx],origin=origin,rows=rows,seconds=t,eoj=utc(t))

    baseline=[route(i,b,False) for i,b in enumerate(blocks)]
    best=[]
    for i,r in enumerate(baseline):
        trial=route(i,blocks[i],True) if pattern!='adjacent' else r
        best.append(min(r,trial,key=lambda item:item['seconds']) if pattern=='auto' else trial)
    def fleet(routes):
        total=max(r['seconds'] for r in routes)
        return dict(routes=routes,seconds=total,eoj=utc(total))
    return dict(start=utc(0),recommended=fleet(best),baseline=fleet(baseline),
                idle=names[len(blocks):],geometry=groups,shots=sum(g['shots'] for g in groups.values()),
                metres=sum(g['metres'] for g in groups.values()))


def export(result,c):
    from openpyxl import Workbook
    from django.http import HttpResponse
    from io import BytesIO
    book=Workbook()
    sheet=book.active
    sheet.title='Settings'
    sheet.append(['Source plan','Value'])
    for k,v in [('Start UTC',result['start']),('Layout',c['layout']),('Direction',c['direction']),
                ('Shooting kn',float(c['speed'])/KNOT),('Transit kn',float(c['transit'])/KNOT),
                ('Run-in m',float(c['lead'])),('Run-out m',float(c['tail'])),('Min interval s',float(c['interval'])),
                ('Sail line',c.get('track','straight')),('Spline window SP',c.get('window','—')),
                ('Turn style',c.get('style','legacy')),('Shooting order',c.get('sequence','auto')),
                ('Line step',int(c.get('step',2))),('Radius m',float(c.get('radius',500))),
                ('Turn speed kn',float(c.get('turnSpeed',c['speed']))/KNOT),('Extra turn min',float(c['turn'])),('Efficiency %',float(c['efficiency']))]:
        sheet.append([k,v])
    totals=book.create_sheet('Fleet')
    totals.append(['Scenario','Vessel','Start E','Start N','Lines','Shots','Production km','Shooting h','Run in/out h','Transit h','Turns h','Delay h','Days','EOJ UTC'])
    for scenario in ['recommended','baseline']:
        f=result[scenario]
        page=book.create_sheet(scenario)
        page.append(['Vessel','SL','First SP','Last SP','Shots','Production km','Transit km','Shoot h','Run in/out h','Transit h','Turn h','Delay h','Total h','Start UTC','First SP UTC','Last SP UTC','Finish UTC','Turn type','Geometry','Arc km','Arc time min','Fallback'])
        for r in f['routes']:
            totals.append([scenario,r['name'],*r['origin'],len(r['rows']),r['shots'],r['metres']/1000,
                *[r[k]/3600 for k in ('shoot','run','transit','turn','loss')],r['seconds']/86400,r['eoj']])
            totals.cell(totals.max_row,2).data_type='s'
            for e in r['rows']:
                page.append([r['name'],e['line'],e['first'],e['last'],e['shots'],e['metres']/1000,e['travel']/1000,
                    *[e[k]/3600 for k in ('shoot','run','transit','turn','loss','seconds')],e['begin'],e['firstUTC'],e['lastUTC'],e['end'],e['pattern'],e['code'],e['arc']/1000,e['arc']/float(c.get('turnSpeed',c['speed']))/60,e['fallback']])
                page.cell(page.max_row,1).data_type='s'
        totals.append([scenario,'Fleet',None,None,len(result['geometry']),result['shots'],result['metres']/1000,*[None]*5,f['seconds']/86400,f['eoj']])
    for page in book:
        page.freeze_panes='B2'
        page.auto_filter.ref=page.dimensions
        for col in page.columns:
            page.column_dimensions[col[0].column_letter].width=24
    out=BytesIO()
    book.save(out)
    return HttpResponse(out.getvalue(),content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',headers={'Content-Disposition':'attachment; filename="Source_plan.xlsx"'})
