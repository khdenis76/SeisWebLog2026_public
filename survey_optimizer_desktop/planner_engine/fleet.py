"""Concurrent whole-line schedules. All durations are elapsed seconds."""
from datetime import datetime, timezone, timedelta
from math import dist
from itertools import permutations
from .engine import plan,transfer_settings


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


def transit_metrics(route, config):
    """Separate deadhead distance/time by transfer state; allowance is dwell."""
    short,long,threshold,allowance=transfer_settings(config)
    events=[e for e in route['events'] if e['kind']=='Transit']
    legs=[e['distance_m'] for e in events]
    short_legs=[e for e in events if e['transit_mode']=='in_water']
    long_legs=[e for e in events if e['transit_mode']=='onboard']
    def seconds(rows):return sum(e['end']-e['t'] for e in rows)
    def km(rows):return sum(e['distance_m'] for e in rows)/1000
    route.update(transit_seconds=seconds(events),transit_km=sum(legs)/1000,
                 longest_transit_km=max(legs,default=0)/1000,
                 short_transit_seconds=seconds(short_legs),short_transit_km=km(short_legs),
                 long_transit_seconds=seconds(long_legs),long_transit_km=km(long_legs),
                 transit_allowance_seconds=sum(e['end']-e['t'] for e in route['events'] if e['kind']=='ROV transfer'))
    return route

def _fast_key(r):
    return (r['seconds'],r['km'])

def _low_key(r):
    return (round(r['long_transit_km'],8),r['seconds'],r['transit_km'],r['km'])

def _route_options(block,config):
    """Compare old and adaptive schedules plus alternate whole-line orders.

    Exhaustively test line orders in small blocks (up to five lines); in
    larger blocks, retain bounded edge/rotation variants.
    """
    yield transit_metrics(plan(block,config,False),config)
    yield transit_metrics(plan(block,config,True),config)
    if config.get('dual'):
        yield transit_metrics(plan(block,config,False,True),config)
        yield transit_metrics(plan(block,config,True,True),config)
    keys=list(block)
    if len(keys)<=1:return
    # Do not let a permuted group silently change a blank vessel start.
    if not config.get('start','').strip():
        first=block[keys[0]]
        n=first[-1] if config.get('direction')=='descending' else first[0]
        config=dict(config,start=f'{n[2]},{n[3]}')
    if len(keys)<=5:
        orders=permutations(keys)
    else:
        # Avoid factorial growth for large surveys.
        orders=[tuple(keys[::-1]),tuple(keys[1:]+keys[:1]),tuple(keys[-1:]+keys[:-1]),
                tuple(keys[::-2]+keys[-2::-2])]
    for order in orders:
        if tuple(order)==tuple(keys):continue
        g={k:block[k] for k in order}
        yield transit_metrics(plan(g,config,False,bool(config.get('dual'))),config)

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
    def describe(route,i,block):
        route.update(name=names[i],lines=list(block),count=sum(map(len,block.values())),
                     eoj=finish(route['seconds']))
        return route
    def summarize(routes):
        duration=max(r['seconds'] for r in routes)
        return dict(routes=routes,seconds=duration,eoj=finish(duration),
                    km=sum(r['km'] for r in routes),idle=names[len(routes):],
                    transit_seconds=sum(r['transit_seconds'] for r in routes),
                    transit_km=sum(r['transit_km'] for r in routes),
                    longest_transit_km=max(r['longest_transit_km'] for r in routes),
                    long_transit_km=sum(r['long_transit_km'] for r in routes),
                    long_transit_seconds=sum(r['long_transit_seconds'] for r in routes),
                    short_transit_km=sum(r['short_transit_km'] for r in routes),
                    short_transit_seconds=sum(r['short_transit_seconds'] for r in routes),
                    transit_allowance_seconds=sum(r['transit_allowance_seconds'] for r in routes))
    fast_options=[];low_options=[];baseline=[]
    for weighted in ([False,True] if 1<len(vessels)<len(groups) else [False]):
        fast=[];low=[]
        for i,block in enumerate(partition(groups,len(vessels),c,weighted)):
            config=dict(c,start=vessels[i]['start'].strip())
            options=_route_options(block,config)
            fixed=next(options)
            if not weighted:baseline.append(describe(fixed,i,block))
            best_fast=best_low=fixed
            for r in options:
                if _fast_key(r)<_fast_key(best_fast):best_fast=r
                if _low_key(r)<_low_key(best_low):best_low=r
            fast.append(describe(best_fast,i,block))
            low.append(describe(best_low,i,block))
        fast_options.append(summarize(fast));low_options.append(summarize(low))
    base=summarize(baseline)
    fastest=min(fast_options,key=_fast_key)
    recommended=min(low_options,key=_low_key)
    return dict(baseline=base,recommended=recommended,fastest=fastest,startUTC=finish(0))
