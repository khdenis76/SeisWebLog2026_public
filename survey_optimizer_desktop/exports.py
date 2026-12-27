"""Excel reports without Django dependencies."""
from .core import KNOT

def receiver_workbook(result,c,project):
    from openpyxl import Workbook
    book=Workbook()
    sheet=book.active
    sheet.title='Scenario'
    speed_names={'rate0':'ROV A','rate1':'ROV B','vessel':'Vessel working','transit':'In-water transit','transit_long':'Onboard transit'}
    for k,v in [('Project',project),('Coordinates','RPPreplot X/Y (m)'),('Model','Recommended avoids long deadhead; fastest tested minimizes time; fixed order legacy. Planar estimate only'),*c.items()]:
        if k in speed_names:continue
        sheet.append([k,str(v)])
        for cell in sheet[sheet.max_row]:cell.data_type='s'
    sheet.append(['Excluded',result['excluded']])
    sheet.append(['Speed','m/s','kn'])
    for key,label in speed_names.items():
        speed=float(c.get(key,c['transit']))
        sheet.append([label,speed,speed*3600/1852])
    summary=book.create_sheet('Fleet')
    summary.append(['Scenario','Vessel','Lines','Nodes','Working days','Working hours','Working EOJ UTC','km','NM','Start E','Start N','Deadhead km','Deadhead h (vessel-hours)','Longest transit km','Onboard transit km','In-water transit km','In-water transit h','Onboard transit h','ROV allowance h'])
    sheet.append(['Fleet start',result['startUTC']])
    sheet.append(['Vessel distance','km','NM'])
    for key in ['recommended','fastest','baseline']:
        km=result[key]['km']
        sheet.append([key,km,km/1.852])
        page=book.create_sheet(key)
        page.append(['Vessel','Activity','Working start h','Working end h','Vessel E','Vessel N']+[i+' '+j for i in ('A','B') for j in ('RL','STA','E','N')]+['Transit mode','Transit km','Transit speed kn','Basket serviced ROVs','Basket nodes serviced','Basket due ROVs'])
        fleet=result[key]
        summary.append([key,'Fleet',None,result['count'],fleet['seconds']/86400,fleet['seconds']/3600,fleet['eoj'],km,km/1.852,None,None,fleet['transit_km'],fleet['transit_seconds']/3600,fleet['longest_transit_km'],fleet['long_transit_km'],fleet['short_transit_km'],fleet['short_transit_seconds']/3600,fleet['long_transit_seconds']/3600,fleet['transit_allowance_seconds']/3600])
        for r in fleet['routes']:
            summary.append([key,r['name'],', '.join(map(str,r['lines'])),r['count'],r['seconds']/86400,r['seconds']/3600,r['eoj'],r['km'],r['km']/1.852,*r['start'],r['transit_km'],r['transit_seconds']/3600,r['longest_transit_km'],r['long_transit_km'],r['short_transit_km'],r['short_transit_seconds']/3600,r['long_transit_seconds']/3600,r['transit_allowance_seconds']/3600])
            summary.cell(summary.max_row,2).data_type='s'
            for e in r['events']:
                page.append([r['name'],e['kind'],e['t']/3600,e['end']/3600,*e['v'],*(v for n in e['n'] for v in (n or [None]*4)),e.get('transit_mode'),e['distance_m']/1000 if 'distance_m' in e else None,e['speed_mps']/KNOT if 'speed_mps' in e else None,', '.join('AB'[i] for i in e.get('basket_rovs',[])) or None,', '.join(map(str,e.get('basket_nodes',[]))) or None,', '.join('AB'[i] for i in e.get('basket_due',[])) or None])
                page.cell(page.max_row,1).data_type='s'
        for name in fleet['idle']:
            summary.append([key,name,'Idle',0])
            summary.cell(summary.max_row,2).data_type='s'
        page.freeze_panes='A2'
        page.auto_filter.ref=page.dimensions
    for page in book:
        for col in page.columns:page.column_dimensions[col[0].column_letter].width=23
    return book

def source_workbook(result,c,project):
    from openpyxl import Workbook
    book=Workbook()
    sheet=book.active
    sheet.title='Settings'
    sheet.append(['Source plan','Value'])
    for k,v in [('Project',project),('Start UTC',result['start']),('Layout',c['layout']),('Direction',c['direction']),
                ('Shooting kn',float(c['speed'])/KNOT),('Transit kn',float(c['transit'])/KNOT),
                ('Run-in m',float(c['lead'])),('Run-out m',float(c['tail'])),('Min interval s',float(c['interval'])),
                ('Sail line',c.get('track','straight')),('Spline window SP',c.get('window','—')),
                ('Turn style',c.get('style','legacy')),('Shooting order',c.get('sequence','auto')),
                ('Line step',int(c.get('step',2))),('Radius m',float(c.get('radius',500))),
                ('Turn speed kn',float(c.get('turnSpeed',c['speed']))/KNOT),('Extra turn min',float(c['turn'])),('Efficiency %',float(c['efficiency']))]:
        sheet.append([k,v])
    totals=book.create_sheet('Fleet')
    totals.append(['Scenario','Vessel','Start E','Start N','Lines','Shots','Production km','Shooting h','Run in/out h','Transit h','Turns h','Delay h','Working days','Working EOJ UTC'])
    for scenario in ['recommended','baseline']:
        f=result[scenario]
        page=book.create_sheet(scenario)
        page.append(['Vessel','SL','First SP','Last SP','Shots','Production km','Transit km','Shoot h','Run in/out h','Transit h','Turn h','Delay h','Total h','Working start UTC','Working first SP UTC','Working last SP UTC','Working finish UTC','Turn type','Geometry','Arc km','Arc time min','Fallback'])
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
    return book

def save_excel(path,mode,result,config,project):
    book=receiver_workbook(result,config,project) if mode=='receiver' else source_workbook(result,config,project)
    from .downtime import write_sheet
    write_sheet(book,result,config)
    from .operation_time import write_sheet as write_operations
    write_operations(book,mode,result,config)
    if mode=='receiver':
        from .production_schedule import write_sheets
        write_sheets(book,result,config)
    # No formulas are intended: treat all user-entered text as literal.
    from openpyxl.styles import Font,PatternFill
    for page in book:
        for row in page.iter_rows():
            for cell in row:
                if cell.data_type=='f':cell.data_type='s'
        for cell in page[1]:
            cell.font=Font(bold=True,color="FFFFFF")
            cell.fill=PatternFill("solid",fgColor="243B55")
    book.save(path)
