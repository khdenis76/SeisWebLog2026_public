import json,sqlite3,io
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.http import JsonResponse,HttpResponse
from django.shortcuts import render,redirect
from django.views.decorators.http import require_http_methods
from core.models import UserSettings
from .engine import layouts,read
from .fleet import schedule
from . import source
from .map_preview import receiver_preview, source_preview

def workbook(result,c,project):
    from openpyxl import Workbook
    book=Workbook()
    sheet=book.active
    sheet.title='Scenario'
    speed_names={'rate0':'ROV A','rate1':'ROV B','vessel':'Vessel working','transit':'In-water transit','transit_long':'Onboard transit'}
    for k,v in [('Project',project.pk),('Coordinates','RPPreplot X/Y (m)'),('Model','Recommended avoids long onboard transit; fastest tested minimizes time; fixed order legacy. Planar estimate only'),*c.items()]:
        if k in speed_names:continue
        sheet.append([k,str(v)])
        for cell in sheet[sheet.max_row]:cell.data_type='s'
    sheet.append(['Excluded',result['excluded']])
    sheet.append(['Speed','m/s','kn'])
    for key,label in speed_names.items():
        speed=float(c.get(key,c['transit']))
        sheet.append([label,speed,speed*3600/1852])
    summary=book.create_sheet('Fleet')
    summary.append(['Scenario','Vessel','Lines','Nodes','Days','Hours','Expected EOJ','km','NM','Start E','Start N','Deadhead km','Deadhead h (vessel-hours)','Longest transit km','Onboard transit km','In-water transit km','In-water transit h','Onboard transit h','ROV allowance h'])
    sheet.append(['Fleet start',result['startUTC']])
    sheet.append(['Vessel distance','km','NM'])
    for key in ['recommended','fastest','baseline']:
        km=result[key]['km']
        sheet.append([key,km,km/1.852])
        page=book.create_sheet(key)
        page.append(['Vessel','Activity','Start h','End h','Vessel E','Vessel N']+[i+' '+j for i in ('A','B') for j in ('RL','STA','E','N')]+['Transit mode','Transit km','Transit speed kn','Basket serviced ROVs','Basket nodes serviced','Basket due ROVs'])
        fleet=result[key]
        summary.append([key,'Fleet',None,result['count'],fleet['seconds']/86400,fleet['seconds']/3600,fleet['eoj'],km,km/1.852,None,None,fleet['transit_km'],fleet['transit_seconds']/3600,fleet['longest_transit_km'],fleet['long_transit_km'],fleet['short_transit_km'],fleet['short_transit_seconds']/3600,fleet['long_transit_seconds']/3600,fleet['transit_allowance_seconds']/3600])
        for r in fleet['routes']:
            summary.append([key,r['name'],', '.join(map(str,r['lines'])),r['count'],r['seconds']/86400,r['seconds']/3600,r['eoj'],r['km'],r['km']/1.852,*r['start'],r['transit_km'],r['transit_seconds']/3600,r['longest_transit_km'],r['long_transit_km'],r['short_transit_km'],r['short_transit_seconds']/3600,r['long_transit_seconds']/3600,r['transit_allowance_seconds']/3600])
            summary.cell(summary.max_row,2).data_type='s'
            for e in r['events']:
                page.append([r['name'],e['kind'],e['t']/3600,e['end']/3600,*e['v'],*(v for n in e['n'] for v in (n or [None]*4)),e.get('transit_mode'),e['distance_m']/1000 if 'distance_m' in e else None,e['speed_mps']*3600/1852 if 'speed_mps' in e else None,', '.join('AB'[i] for i in e.get('basket_rovs',[])) or None,', '.join(map(str,e.get('basket_nodes',[]))) or None,', '.join('AB'[i] for i in e.get('basket_due',[])) or None])
                page.cell(page.max_row,1).data_type='s'
        for name in fleet['idle']:
            summary.append([key,name,'Idle',0])
            summary.cell(summary.max_row,2).data_type='s'
        page.freeze_panes='A2'
        page.auto_filter.ref=page.dimensions
    for page in book:
        for col in page.columns:page.column_dimensions[col[0].column_letter].width=23
    out=io.BytesIO()
    book.save(out)
    return HttpResponse(out.getvalue(),content_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',headers={'Content-Disposition':'attachment; filename="OBN_plan.xlsx"'})

@login_required
@require_http_methods(['GET','POST'])
def planner(request):
    settings=UserSettings.objects.filter(user=request.user).first()
    p=settings.active_project if settings else None
    if not p:
        return redirect('projects') if request.method=='GET' else JsonResponse({'error':'Select a project first.'},status=409)
    if p.is_deleted or not p.can_view(request.user):raise PermissionDenied
    try:
        if request.method=='POST' and 'preview' in request.GET:
            c=json.loads(request.body)
            if str(p.pk)!=c['project']:raise ValueError('Active project changed. Reload.')
            preview=source_preview if 'source' in request.GET else receiver_preview
            return JsonResponse(preview(p.db_path,c['layout']))
        if 'source' in request.GET:
            if request.method=='GET':
                try:
                    options=source.source_layouts(p.db_path)
                except sqlite3.OperationalError as err:
                    if 'no such table' not in str(err):raise
                    options=[]
                return render(request,'obn_optimizer/source.html',dict(project=p,layouts=options))
            c=json.loads(request.body)
            if str(p.pk)!=c['project']:raise ValueError('Active project changed. Reload.')
            result=source.compute(p.db_path,c)
            if 'xlsx' in request.GET:return source.export(result,c)
            return JsonResponse(result)
        if request.method=='GET':
            return render(request,'obn_optimizer/index.html',dict(project=p,layouts=layouts(p.db_path)))
        c=json.loads(request.body)
        if str(p.pk)!=c['project']:raise ValueError('Active project changed. Reload.')
        groups,excluded=read(p.db_path,c)
        result=schedule(groups,c)
        result.update(excluded=excluded,count=sum(map(len,groups.values())))
        if request.GET.get('xlsx'):return workbook(result,c,p)
        return JsonResponse(result)
    except (ValueError,KeyError,TypeError,OverflowError,sqlite3.Error) as err:
        return JsonResponse({'error':str(err)},status=400)
