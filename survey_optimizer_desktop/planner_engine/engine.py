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
def plan(g,c,opt=True):
    speed,transit,offset,minimum,delay=[float(c[k]) for k in ('vessel','transit','offset','minimum','delay')]
    if not all(math.isfinite(x) and x>0 for x in (speed,transit,offset)) or not 0<=minimum<=2*offset or not 0<=delay<1e6:raise ValueError('Check vessel settings and separation.')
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
    def add(kind,seconds,end,nodes,tracks):
        nonlocal t,pos,km
        km+=dist(pos,end)/1000
        events.append(dict(kind=kind,t=t,end=t+seconds,v=end,n=nodes,p=tracks))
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
    # Fixed order controls which lines are next, independently of entry end.
    orientations={k:(line,line[::-1]) if reverse_allowed else (line,)
                  for k,line in g.items()}
    cache={}
    def entries(k,j):
        if (k,j) in cache:
            return cache[k,j]
        A,B=g[k],g[j]
        # Match physical ends even if station numbering runs in opposite directions.
        direct=dist(A[0][2:],B[0][2:])+dist(A[-1][2:],B[-1][2:])
        crossed=dist(A[0][2:],B[-1][2:])+dist(A[-1][2:],B[0][2:])
        flip=int(reverse_allowed and crossed<direct)
        valid=[]
        for side,a in enumerate(orientations[k]):
            b=orientations[j][side ^ flip]
            # Unequal lengths can change which stations coincide on reversal.
            if dist(a[0][2:],b[0][2:])<=2*offset and feasible(zip(a,b)):
                valid.append((midpoint(a[0][2:],b[0][2:]),a,b))
        cache[k,j]=valid
        return valid

    remaining=dict(g)
    while remaining:
        def options():
            keys=list(remaining)
            for i,k in enumerate(keys if opt else keys[:1]):
                for j in (keys[i+1:] if opt else keys[1:2]) if c['dual'] else []:
                    for entry,a,b in entries(k,j):
                        yield (0,dist(pos,entry),k,j),a,b
                for a in orientations[k]:
                    yield (1,dist(pos,a[0][2:]),k,None),a,[]
        (_,distance,k,j),A,B=min(options(),key=lambda v:v[0])
        del remaining[k]
        if j is not None:del remaining[j]
        tracks=[a[0][2:] if a else None for a in (A,B)]
        center=midpoint(*tracks) if B else tracks[0]
        add('Transit',distance/transit,center,[None,None],[None,None])
        used=[0,0]
        for nodes in steps(A,B):
            target=[a[2:] if a else None for a in nodes]
            center=midpoint(*target) if all(target) else next(filter(bool,target))
            seconds=max([dist(pos,center)/speed]+[dist(tracks[i],p)/rates[i] for i,p in enumerate(target) if p])
            if seconds:add('Move',seconds,center,[None,None],target)
            tracks=target
            if any(a and used[i]>=caps[i] for i,a in enumerate(nodes)):
                add('Basket',delay*60,center,[None,None],tracks)
                changes+=1
                used=[0,0]
            add('Station',max(service[i] for i,a in enumerate(nodes) if a),center,nodes,tracks)
            for i,a in enumerate(nodes):used[i]+=bool(a)
        if remaining and any(used):
            add('Line reset',delay*60,pos,[None,None],tracks)
            changes+=1
    return dict(events=events,seconds=t,km=km,changes=changes,start=origin)
