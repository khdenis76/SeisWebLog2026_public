"""Breakdown of the *existing* solver's elapsed schedule, without double-counting
parallel work. No new timings or manoeuvres are invented."""
from collections import OrderedDict
import math
from .downtime import calendar,percentages

RECEIVER=[
 ('approach','Initial in-water transit','#527a9c','Short travel from the selected start position to the first assigned work location.'),
 ('transit','In-water line-end transfers','#8695b6','Short transfers between receiver groups, ROVs in water.'),
 ('long_transit','Onboard vessel transit','#436a8e','Long travel with ROVs onboard, using the separate onboard speed.'),
 ('rov_transfer','ROV recovery/relaunch allowance','#a882b7','Optional extra dwell per onboard transit; not counted twice in basket servicing.'),
 ('move','Station-to-station travel','#189baf','Concurrent movement to the next station(s); the longest vessel or ROV travel time governs elapsed time.'),
 ('station','Node handling at stations','#168879','At-station deployment or recovery; concurrent ROV handling is counted once, using the longer handling time.'),
 ('basket','Basket changes','#e6a548','Reload or unload only when an active ROV has exhausted its capacity and needs to work another node; simultaneous servicing is one pause; optionally service the other used basket at the same time.'),
]
SOURCE=[
 ('approach','Initial vessel transit','#527a9c','Transit from vessel start to the first run-in entry.'),
 ('transit','Straight transit between lines','#8695b6','Straight legs of line-change paths; curved turns are separate.'),
 ('runin','Run-in','#53a8c7','Distance before the first shot, travelled at shooting speed.'),
 ('shoot','Shooting / acquisition','#168879','Elapsed shot-to-shot production time, including the configured minimum shot interval.'),
 ('runout','Run-out','#8fc5d3','Distance after the last shot, travelled at shooting speed.'),
 ('turn','Curved turns','#a882b7','Turning arcs at the specified turning speed.'),
 ('extra','Extra line-change allowance','#e6a548','Additional fixed minutes for each line change; no such allowance before the first line.'),
 ('efficiency','Other efficiency loss','#8796a4','Additional time from the source efficiency factor; excludes the separate weather and technical shares by assumption.'),
]
COMMON=[
 ('weather','Weather standby','#d09b42','Estimated weather standby as a fraction of total calendar time.'),
 ('technical','Technical downtime','#c96b69','Estimated technical downtime as a fraction of total calendar time.'),
]
def categories(mode,config):
    rows=list(RECEIVER if mode=='receiver' else SOURCE)
    if mode=='receiver':
        verb='Recovery' if config.get('mode')=='Recovery' else 'Deployment'
        rows=[(k,verb+' handling at stations' if k=='station' else n,c,d) for k,n,c,d in rows]
    return rows+COMMON

def breakdown(mode,route,config):
    rows=categories(mode,config);values=OrderedDict((k,0.) for k,*_ in rows)
    if mode=='receiver':
        first=True
        for e in route['events']:
            kind=e['kind'];dt=float(e['end'])-float(e['t'])
            if kind=='Transit':
                key='long_transit' if e.get('transit_mode')=='onboard' else 'approach' if first else 'transit'
                first=False
            else:key={'Move':'move','Station':'station','Basket':'basket','ROV transfer':'rov_transfer'}[kind]
            if dt<-1e-7:raise ValueError('Invalid negative solver event duration.')
            values[key]+=max(0.,dt)
    elif mode=='source':
        if route['rows']:values['approach']=float(route['rows'][0]['transit'])
        values['transit']=max(0.,float(route['transit'])-values['approach'])
        lead,tail=float(config['lead']),float(config['tail'])
        values['runin']=float(route['run'])*lead/(lead+tail) if lead+tail else 0.
        values['runout']=float(route['run'])-values['runin']
        values['shoot']=float(route['shoot'])
        values['extra']=min(float(route['turn']),float(config['turn'])*60*max(0,len(route['rows'])-1))
        values['turn']=float(route['turn'])-values['extra']
        values['efficiency']=float(route['loss'])
    else:raise ValueError('Unknown optimizer mode.')
    # Assert event coverage instead of quietly fitting categories to the total.
    if not math.isclose(sum(values.values()),float(route['seconds']),rel_tol=1e-9,abs_tol=1e-5):
        raise ValueError('Operation breakdown does not reconcile with the working schedule.')
    if 'calendar_seconds' not in route:
        route=calendar(route['seconds'],*percentages(config),config['startUTC'])
    values['weather']=float(route['weather_seconds']);values['technical']=float(route['technical_seconds'])
    if not math.isclose(sum(values.values()),float(route['calendar_seconds']),rel_tol=1e-9,abs_tol=1e-5):
        raise ValueError('Operation breakdown does not reconcile with calendar duration.')
    return values

def for_scope(mode,scenario,config,scope='selected',index=0):
    routes=scenario['routes']
    if not routes:raise ValueError('No scheduled vessels.')
    if scope=='fleet':
        vals=OrderedDict((k,0.) for k,*_ in categories(mode,config))
        for r in routes:
            for k,v in breakdown(mode,r,config).items():vals[k]+=v
        return 'All active vessels · combined vessel-hours',vals,True
    if scope=='critical':
        route=max(routes,key=lambda r:r.get('calendar_seconds',r['seconds']))
        return f"Critical vessel · {route['name']} (fleet EOJ)",breakdown(mode,route,config),False
    route=routes[index if index is not None else 0]
    return route['name'],breakdown(mode,route,config),False

def write_sheet(book,mode,result,config):
    from openpyxl.utils import get_column_letter
    from openpyxl.styles import PatternFill
    p=book.create_sheet('Operation time')
    p.append(['Scenario','Scope','Operation','Hours','Days','Share of scope (%)','Time basis','Definition'])
    cats=categories(mode,config)
    for scen in ('recommended','fastest','baseline'):
        if scen not in result:continue
        r=result[scen]
        scopes=[('selected',i) for i in range(len(r['routes']))]+[('critical',0),('fleet',0)]
        for scope,i in scopes:
            name,v,fleet=for_scope(mode,r,config,scope,i);total=sum(v.values())
            basis='Vessel-hours (sum; not elapsed fleet duration)' if fleet else 'Elapsed hours'
            for k,title,color,description in cats:
                p.append([scen,name,title,v[k]/3600,v[k]/86400,100*v[k]/total if total else 0,basis,description])
                p.cell(p.max_row,3).fill=PatternFill('solid',fgColor=color.lstrip('#'))
                for c in p[p.max_row][3:6]:c.number_format='0.00'
            p.append([scen,name,'TOTAL',total/3600,total/86400,100 if total else 0,basis,''])
            for c in p[p.max_row][3:6]:c.number_format='0.00'
    p.freeze_panes='C2';p.auto_filter.ref=p.dimensions
    for i,width in enumerate([18,45,40,15,15,19,45,95],1):p.column_dimensions[get_column_letter(i)].width=width
