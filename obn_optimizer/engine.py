import sqlite3,math,itertools
from pathlib import Path
from collections import defaultdict
from math import dist
from contextlib import closing

def connect(path):
    db=sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)
    db.execute('PRAGMA trusted_schema=OFF')
    db.execute('BEGIN')
    return db

def layouts(path):
    with closing(connect(path)) as db:
        return list(db.execute('SELECT Tier,PointIndex,Line,count(*) FROM RPPreplot GROUP BY Tier,PointIndex,Line ORDER BY 1,2,3'))

def read(path,c):
    tier,index=map(int,c['layout'].split('/'))
    lines=set(map(int,c['lines']))
    if not lines:raise ValueError('Select receiver lines.')
    groups=defaultdict(list)
    seen=set()
    done={}
    excluded=0
    with closing(connect(path)) as db:
        if c.get('progress'):
            for l,s,d,r in db.execute("SELECT Line,Station,TimeStamp,TimeStamp1 FROM DSR"):
                if l is None or s is None or int(l) not in lines:continue
                key=int(l),int(s)
                status=bool(str(d or '').strip()),bool(str(r or '').strip())
                if key in done and done[key]!=status:raise ValueError(f'Ambiguous DSR status {key}')
                done[key]=status
        for l,s,x,y in db.execute('SELECT Line,Point,X,Y FROM RPPreplot WHERE Tier=? AND PointIndex=? ORDER BY Line,Point',(tier,index)):
            if int(l) not in lines:continue
            key=int(l),int(s)
            if key in seen:raise ValueError(f'Duplicate station {key}')
            seen.add(key)
            dep,rec=done.get(key,(False,False))
            if c.get('progress') and ((dep or rec) if c['mode']=='Deployment' else (not dep or rec)):
                excluded+=1
                continue
            if x is None or y is None or not all(map(math.isfinite,(float(x),float(y)))) or float(x)==float(y)==0:raise ValueError(f'Invalid preplot {key}')
            groups[key[0]].append([*key,float(x),float(y)])
    if not groups:raise ValueError('No eligible preplots. Check DSR filter and line selection.')
    return {k:sorted(groups[k]) for k in sorted(groups)},excluded

def midpoint(p,q):return [(a+b)/2 for a,b in zip(p,q)]
def aligned_steps(A,B,offset,minimum):
    """Align ordered, potentially staggered/partially completed lines by geometry.

    A node is worked alone if advancing it brings the next unworked station
    closer to the other line. Otherwise pair the two stations when feasible.
    The station order on each line is preserved, including internal gaps.
    """
    i=j=0
    rows=[]
    prev=None
    def solo(a,b):
        nonlocal prev
        rows.append((a,b))
        prev=None
    while i<len(A) and j<len(B):
        a,b=A[i],B[j]
        d=dist(a[2:],b[2:])
        da=dist(A[i+1][2:],b[2:]) if i+1<len(A) else math.inf
        db=dist(a[2:],B[j+1][2:]) if j+1<len(B) else math.inf
        tol=1e-6
        # Ignore equal-distance ties (e.g. staggered receiver grids).
        if min(da,db)<d-tol:
            if da<=db:
                solo(a,None);i+=1
            else:
                solo(None,b);j+=1
            continue
        u=[x-y for x,y in zip(a[2:],b[2:])]
        safe=minimum<=d<=2*offset
        if safe and prev is not None:
            w=[x-y for x,y in zip(u,prev)]
            f=max(0,min(1,-sum(x*y for x,y in zip(prev,w))/(sum(x*x for x in w) or 1)))
            safe=math.hypot(*(x+f*y for x,y in zip(prev,w)))>=minimum
        if safe:
            rows.append((a,b));prev=u
        else:
            # Never schedule an infeasible simultaneous stop.
            solo(a,None);solo(None,b)
        i+=1;j+=1
    rows.extend((a,None) for a in A[i:])
    rows.extend((None,b) for b in B[j:])
    # Start with ROV A when one line extends beyond the other.
    if rows and rows[0][0] is None:
        rows=[(b,a) for a,b in rows]
    return rows

def transfer_settings(c):
    """SI units; old configs keep the original speed for both transfer modes."""
    short=float(c['transit'])
    long=float(c.get('transit_long',short))
    threshold=float(c.get('transit_limit',2*float(c['offset'])))
    allowance=float(c.get('transit_allowance',0))
    if not all(map(math.isfinite,(short,long,threshold,allowance))) or min(short,long)<=0 or threshold<0 or allowance<0:
        raise ValueError('Check in-water/onboard transit speeds, distance limit and allowance.')
    return short,long,threshold,allowance

def plan(g,c,opt=True,adaptive=False):
    speed,transit,offset,minimum,delay=[float(c[k]) for k in ('vessel','transit','offset','minimum','delay')]
    if not all(math.isfinite(x) and x>0 for x in (speed,transit,offset)) or not 0<=minimum<=2*offset or not 0<=delay<1e6:raise ValueError('Check vessel settings and separation.')
    short,long,threshold,allowance=transfer_settings(c)
    caps=[int(c['cap'+i]) for i in '01']
    rates=[float(c['rate'+i]) for i in '01']
    service=[float(c['sec'+i]) for i in '01']
    if min(caps)<1 or not all(0<x<1e6 for x in rates+service):raise ValueError('Check ROV parameters.')
    direction=c.get('direction','auto')
    if direction not in ('auto','ascending','descending'):
        raise ValueError('Unknown station direction.')
    reverse_allowed=direction=='auto'
    if direction!='auto':
        g={k:sorted(line,key=lambda n:n[1],reverse=direction=='descending')
           for k,line in g.items()}
    start=c.get('start','').strip()
    pos=list(map(float,start.split(','))) if start else next(iter(g.values()))[0][2:]
    if len(pos)!=2 or not all(map(math.isfinite,pos)):raise ValueError('Start must be E,N')
    origin=pos
    events=[]
    t=km=changes=0
    def add(kind,seconds,end,nodes,tracks,**metadata):
        nonlocal t,pos,km
        km+=dist(pos,end)/1000
        events.append(dict(kind=kind,t=t,end=t+seconds,v=end,n=nodes,p=tracks,**metadata))
        t+=seconds
        pos=end
    def steps(A,B):
        return list(itertools.zip_longest(A,B))
    def feasible(pair):
        prev=None
        for a,b in pair:
            if not a or not b:break
            u=[x-y for x,y in zip(a[2:],b[2:])]
            if math.hypot(*u)>2*offset:return False
            if prev:
                w=[x-y for x,y in zip(u,prev)]
                f=max(0,min(1,-sum(x*y for x,y in zip(prev,w))/(sum(x*x for x in w) or 1)))
                if math.hypot(*(x+f*y for x,y in zip(prev,w)))<minimum:return False
            if math.hypot(*u)<minimum:return False
            prev=u
        return True
    def entry_of(rows):
        a,b=rows[0]
        return midpoint(a[2:],b[2:]) if a and b else (a or b)[2:]
    boxes={k:(min(p[2] for p in v),max(p[2] for p in v),
              min(p[3] for p in v),max(p[3] for p in v)) for k,v in g.items()}
    # Fixed order controls which lines are next, independently of entry end.
    orientations={k:(line,line[::-1]) if reverse_allowed else (line,)
                  for k,line in g.items()}
    cache={}
    def entries(k,j):
        if (k,j) in cache:
            return cache[k,j]
        A,B=g[k],g[j]
        if adaptive:
            x0,x1,y0,y1=boxes[k];a0,a1,b0,b1=boxes[j]
            if math.hypot(max(0,x0-a1,a0-x1),max(0,y0-b1,b0-y1))>2*offset:
                cache[k,j]=[]
                return []
        # Match physical ends even if station numbering runs in opposite directions.
        direct=dist(A[0][2:],B[0][2:])+dist(A[-1][2:],B[-1][2:])
        crossed=dist(A[0][2:],B[-1][2:])+dist(A[-1][2:],B[0][2:])
        flip=int(reverse_allowed and crossed<direct)
        valid=[]
        for side,a in enumerate(orientations[k]):
            b=orientations[j][side ^ flip]
            if adaptive:
                rows=aligned_steps(a,b,offset,minimum)
                if any(x and y for x,y in rows):
                    valid.append((entry_of(rows),rows))
            # Legacy route: unequal lengths change which stations coincide.
            elif dist(a[0][2:],b[0][2:])<=2*offset and feasible(zip(a,b)):
                valid.append((midpoint(a[0][2:],b[0][2:]),steps(a,b)))
        cache[k,j]=valid
        return valid

    # Basket usage belongs to each physical ROV, not to a line or pair.
    # Start with full deployment baskets / empty recovery baskets.
    used=[0,0]
    service_both=c.get("service_both",True)
    remaining=dict(g)
    while remaining:
        def options():
            keys=list(remaining)
            for i,k in enumerate(keys if opt else keys[:1]):
                for j in (keys[i+1:] if opt else keys[1:2]) if c['dual'] else []:
                    for entry,rows in entries(k,j):
                        yield (0,dist(pos,entry),k,j),rows
                for a in orientations[k]:
                    yield (1,dist(pos,a[0][2:]),k,None),steps(a,[])
        (_,distance,k,j),rows=min(options(),key=lambda v:v[0])
        del remaining[k]
        if j is not None:del remaining[j]
        tracks=[a[2:] if a else None for a in rows[0]]
        center=entry_of(rows)
        onboard=distance>threshold
        transfer_speed=long if onboard else short
        if onboard and allowance:
            add('ROV transfer',allowance*60,pos,[None,None],[None,None],transit_mode='onboard')
        add('Transit',distance/transfer_speed,center,[None,None],[None,None],
            transit_mode='onboard' if onboard else 'in_water',distance_m=distance,speed_mps=transfer_speed)
        for row in rows:
            nodes=list(row)
            target=[a[2:] if a else None for a in nodes]
            center=midpoint(*target) if all(target) else next(filter(bool,target))
            # A newly joining ROV is assumed aboard at the previous vessel
            # position. Charge its horizontal travel, not a free position jump.
            # Lowering/recovery through the water column is not modeled.
            seconds=max([dist(pos,center)/speed]+[
                dist(tracks[i] if tracks[i] is not None else pos,p)/rates[i]
                for i,p in enumerate(target) if p])
            if seconds:add('Move',seconds,center,[None,None],target)
            tracks=target
            # Pause only when an active ROV needs another basket. If the
            # operator allows it, top up/unload the other used basket during
            # the same pause (no additional delay). Otherwise retain it.
            due=[i for i,a in enumerate(nodes) if a and used[i]>=caps[i]]
            if due:
                serviced=[i for i in range(2) if used[i]>0] if service_both else due
                add('Basket',delay*60,center,[None,None],tracks,
                    basket_rovs=serviced,basket_nodes=[used[i] for i in serviced],
                    basket_due=due)
                changes+=1
                for i in serviced:used[i]=0
            add('Station',max(service[i] for i,a in enumerate(nodes) if a),center,nodes,tracks)
            for i,a in enumerate(nodes):used[i]+=bool(a)
    return dict(events=events,seconds=t,km=km,changes=changes,start=origin)
