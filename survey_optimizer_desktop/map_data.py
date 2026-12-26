"""Convert solver output into vectorized plotting layers and playback state."""
from dataclasses import dataclass
from bisect import bisect_left
import numpy as np

COLORS={'pending':'#90a0af','deployed':'#1fa977','recovered':'#657dec','unknown':'#d68f25',
        'survey':'#91a1b3','selected':'#508a96','rov_a':'#e37b32','rov_b':'#208fb9',
        'vessel':'#a88618','reset':'#b06bd0','shoot':'#159782','run':'#368bd7',
        'transit':'#bf8c20','turn':'#9855ca','starts':'#a88618','labels':'#31445b'}
LABELS={'pending':'Not deployed','deployed':'On seabed','recovered':'Recovered','unknown':'Status conflict',
        'survey':'Other source lines','selected':'Selected source lines','rov_a':'ROV A',
        'rov_b':'ROV B','vessel':'Vessel track','reset':'Basket / line reset','shoot':'Shooting',
        'run':'Run-in / out','transit':'Transit','turn':'Turns','starts':'Vessel starts','labels':'Line labels'}
RECEIVER_LAYERS=['pending','deployed','recovered','unknown','rov_a','rov_b','vessel','reset','starts','labels']
SOURCE_LAYERS=['survey','selected','shoot','run','transit','turn','starts','labels']
@dataclass
class Layer:
    key:str
    xy:np.ndarray
    kind:str='points'
    size:float=5
    alpha:float=1.
    dashed:bool=False
    labels:list|None=None
    symbol:str='o'
    width:float=1.5
    color:str|None=None
    fill:str|None=None
    fill_alpha:float=.3
    rings:list|None=None

def arr(rows):
    return np.asarray(rows,dtype=float).reshape(-1,2)
def segments(lines):
    pts=[]
    for line in lines:
        if len(line)<2:continue
        pts.extend(line);pts.append((np.nan,np.nan))
    return arr(pts)
def bounds(xy):
    a=arr(xy)
    a=a[np.isfinite(a).all(axis=1)]
    if not len(a):return None
    return (float(a[:,0].min()),float(a[:,0].max()),float(a[:,1].min()),float(a[:,1].max()))

def preview_layers(mode,preview,selected):
    if not preview:return []
    result=[]
    if mode=='receiver':
        states=('pending','deployed','recovered','unknown')
        for state in states:
            for active in (False,True):
                a=arr([(r[5],r[6]) for r in preview['points'] if r[4]==state and (r[0] in selected)==active])
                if len(a):result.append(Layer(state,a,size=(4 if state=='pending' else 7) if active else (3 if state=='pending' else 5),alpha=1 if active else .48))
        first={}
        for r in preview['points']:
            if r[0] in selected:first.setdefault(r[0],(r[2],r[3]))
        if first:result.append(Layer('labels',arr(list(first.values())),kind='text',labels=[f'RL {k}' for k in first]))
    else:
        for key,active in [('survey',False),('selected',True)]:
            xy=segments([[r[1:3],r[3:5]] for r in preview['lines'] if (r[0] in selected)==active])
            if len(xy):result.append(Layer(key,xy,kind='line',alpha=.85 if active else .35,width=1.3))
        rr=[r for r in preview['lines'] if r[0] in selected]
        if rr:result.append(Layer('labels',arr([r[1:3] for r in rr]),kind='text',labels=[f'SL {r[0]}' for r in rr]))
    return result

def overview_bounds(mode,preview):
    if not preview:return None
    if mode=='receiver':return bounds([(r[2],r[3]) for r in preview['points']])
    return bounds([p for r in preview['lines'] for p in (r[1:3],r[3:5])])

def receiver_route_layers(route):
    if not route:return []
    paths={k:[] for k in ('vessel','rov_a','rov_b')}
    nodes={'rov_a':[],'rov_b':[]};resets=[]
    prev=[route['start'],None,None]
    for event in route['events']:
        pts=[event['v'],*event['p']]
        for k,a,b in zip(paths,prev,pts):
            if a is not None and b is not None and event['kind']!='Station':paths[k].append([a,b])
        for k,n in zip(nodes,event['n']):
            if n:nodes[k].append(n[2:])
        if event['kind'] in ('Basket','Line reset'):resets.append(event['v'])
        prev=pts
    ls=[Layer(k,segments(v),kind='line',dashed=k=='vessel',width=1.6) for k,v in paths.items() if v]
    ls.extend(Layer(k,arr(v),size=4.5) for k,v in nodes.items() if v)
    if resets:ls.append(Layer('reset',arr(resets),size=10,symbol='d'))
    return ls

def source_route_layers(result,route,focus=None):
    if not route:return []
    paths={k:[] for k in ('transit','turn','run','shoot')}
    for idx,row in enumerate(route['rows']):
        if focus is not None and idx not in (focus,focus-1):continue
        g=result['geometry'][row['line']]
        side=row['side'];pts=g['points'][::-1] if side else g['points']
        for kind,p in row['path']:
            if kind in paths:paths[kind].append(p)
        paths['run'].extend([[g['entry'][side],pts[0]],[pts[-1],g['exit'][side]]])
        paths['shoot'].append(pts)
    return [Layer(k,segments(v),kind='line',width=2.4 if k in ('shoot','turn') else 1.6,dashed=k=='transit') for k,v in paths.items() if v]

def route_bounds(layers):
    ls=[l.xy for l in layers if len(l.xy)]
    return bounds(np.concatenate(ls)) if ls else None

class Playback:
    def __init__(self,route):
        self.route=route
        self.events=route['events']
        self.ends=[e['end'] for e in self.events]
    def at(self,t):
        if not self.events:return {},None
        i=min(bisect_left(self.ends,t),len(self.events)-1)
        e=self.events[i]
        previous=[self.route['start'],None,None] if i==0 else [self.events[i-1]['v'],*self.events[i-1]['p']]
        f=max(0,min(1,(t-e['t'])/max(e['end']-e['t'],1e-12)))
        positions={}
        for k,a,b in zip(('vessel','rov_a','rov_b'),previous,[e['v'],*e['p']]):
            if b is not None:positions[k]=[b[j] if a is None else a[j]+f*(b[j]-a[j]) for j in (0,1)]
        return positions,e
