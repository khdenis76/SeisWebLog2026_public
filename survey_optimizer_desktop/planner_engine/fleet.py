"""Concurrent whole-line schedules. All durations are elapsed seconds."""
from datetime import datetime, timezone, timedelta
from math import dist
from .engine import plan


def partition(groups, count, c, weighted):
    lines = list(sorted(groups))
    count = min(count, len(lines))
    weights = []
    for line in lines:
        nodes = groups[line]
        if weighted:
            length = sum(dist(a[2:], b[2:]) for a,b in zip(nodes,nodes[1:]))
            speed = min(float(c['rate0']), float(c['vessel']))
            if speed <= 0 or int(c['cap0']) <= 0:
                raise ValueError('Speed and capacity must be positive.')
            weights.append(length/speed + len(nodes)*float(c['sec0']) +
                           ((len(nodes)-1)//int(c['cap0']))*60*float(c['delay']))
        else:
            weights.append(1)
    blocks = []
    start = 0
    for left in range(count, 0, -1):
        target = sum(weights[start:])/left
        end = start+1
        load = weights[start]
        while end <= len(lines)-left and abs(load+weights[end]-target) <= abs(load-target):
            load += weights[end]
            end += 1
        blocks.append({k:groups[k] for k in lines[start:end]})
        start = end
    return blocks


def schedule(groups, c):
    vessels = c.get('fleet') or [dict(name='Vessel 1',start=c.get('start',''))]
    names = [v['name'].strip() for v in vessels]
    if not all(names) or len(set(n.casefold() for n in names)) != len(names):
        raise ValueError('Give each vessel a unique name.')
    now = datetime.now(timezone.utc)
    if c.get('startUTC'):
        now = datetime.fromisoformat(c['startUTC'].replace('Z','+00:00')).astimezone(timezone.utc)
    def finish(seconds):
        return (now+timedelta(seconds=seconds)).strftime('%Y-%m-%d %H:%M UTC')
    def build(weighted, optimize):
        routes = []
        for i, block in enumerate(partition(groups,len(vessels),c,weighted)):
            config = dict(c,start=vessels[i]['start'].strip())
            route = plan(block,config,optimize)
            if optimize:
                fixed = plan(block,config,False)
                route = min((route,fixed),key=lambda r:(r['seconds'],r['km']))
            route.update(name=names[i],lines=list(block),count=sum(map(len,block.values())),
                         eoj=finish(route['seconds']))
            routes.append(route)
        duration = max(r['seconds'] for r in routes)
        return dict(routes=routes,seconds=duration,eoj=finish(duration),
                    km=sum(r['km'] for r in routes),idle=names[len(routes):])
    base = build(False,False)
    options = [build(False,True),base]
    if 1 < len(vessels) < len(groups):
        options.append(build(True,True))
    return dict(baseline=base,recommended=min(options,key=lambda s:(s['seconds'],s['km'])),
                startUTC=finish(0))
