import io,json,os,tempfile
import pandas as pd
from django.contrib.auth.decorators import login_required
from django.http import HttpResponse,HttpResponseBadRequest
from django.shortcuts import render,redirect
from django.views.decorators.http import require_http_methods
from django.contrib.staticfiles import finders
from core.models import UserSettings
from .dsr_map_graphics import DSRMapPlots
from .battery_life import config,config_path,calculate
@login_required
@require_http_methods(['GET','POST'])
def battery_report(request):
    settings,_=UserSettings.objects.get_or_create(user=request.user)
    project=settings.active_project
    if not project: return HttpResponseBadRequest('No active project')
    if request.method=='POST':
        try:
            models=json.loads(request.POST['models']); assert isinstance(models,list) and models
            for m in models:
                assert isinstance(m['name'],str) and m['name'].strip() and isinstance(m['mask'],str) and m['mask'].strip()
                assert m['start'] in ('SM','deployment') and 0<float(m['days'])<=1000 and 0<=float(m['allowance'])<=1000
            p=config_path(project.db_path)
            with tempfile.NamedTemporaryFile(mode='w',encoding='utf-8',dir=p.parent,delete=False) as f: json.dump(models,f,indent=2); tmp=f.name
            os.replace(tmp,p)
        except (ValueError,KeyError,TypeError,AssertionError,OSError) as e: return HttpResponseBadRequest('Invalid configuration: '+str(e))
        return redirect('rov_battery_report')
    models=config(project.db_path)
    import sqlite3
    with sqlite3.connect(project.db_path) as con: raw=pd.read_sql_query('SELECT * FROM DSR WHERE Solution_FK=1',con)
    df=calculate(raw,models); valid=df.dropna(subset=['RemDays']); summary=[['In water',len(df)],['Expired',int((valid.RemDays<=0).sum())],['Critical (0–10 days)',int(((valid.RemDays>0)&(valid.RemDays<=10)).sum())],['Unknown / invalid',len(df)-len(valid)]]
    from bokeh.plotting import figure
    from bokeh.embed import components,file_html
    from bokeh.resources import INLINE
    from bokeh.layouts import column
    from bokeh.models import ColumnDataSource,HoverTool,Div
    from html import escape
    data=valid.copy(); data['color']=['#9333ea' if x<=0 else '#dc2626' if x<=10 else '#eab308' if x<=30 else '#16a34a' for x in data.RemDays]
    cols=['PrimaryEasting','PrimaryNorthing','Line','Station','Node','BatteryModel','RemDays','color']; source=ColumnDataSource(data[cols].astype(object).where(pd.notna(data[cols]),None))
    p=figure(title='Remaining battery life — deployed nodes',height=500,sizing_mode='stretch_width',match_aspect=True,x_axis_label='Easting',y_axis_label='Northing',tools='pan,wheel_zoom,box_zoom,reset,save')
    p.scatter('PrimaryEasting','PrimaryNorthing',source=source,color='color',size=6); p.add_tools(HoverTool(tooltips=[('Line / station','@Line / @Station'),('Node','@Node'),('Model','@BatteryModel'),('Remaining days','@RemDays{0.0}')]))
    import numpy as np
    h,e=np.histogram(valid.RemDays.astype(float),bins=20); hist=figure(title='Remaining endurance distribution',height=280,sizing_mode='stretch_width',x_axis_label='Days',y_axis_label='Nodes'); hist.quad(top=h,bottom=0,left=e[:-1],right=e[1:])
    table=df.sort_values('RemDays',na_position='last')[['Line','Station','Node','BatteryModel','RemDays','BatteryIssue']].head(200).to_html(index=False,escape=True,classes='table table-sm',float_format=lambda x:f'{x:.1f}')
    heading=escape(str(project)); layout=column(p,hist,sizing_mode='stretch_width')
    mode=request.GET.get('format')
    if mode=='html':
        doc=file_html(column(Div(text='<h1>'+heading+' — Battery life</h1>'+escape(str(summary))),layout,Div(text=table)),INLINE,'Battery life'); response=HttpResponse(doc,content_type='text/html'); response['Content-Disposition']='attachment; filename="battery_life.html"'; return response
    if mode=='pdf':
        from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,PageBreak,Table,TableStyle,Image
        from reportlab.lib.styles import getSampleStyleSheet
        from reportlab.lib import colors
        from reportlab.lib.pagesizes import A4
        from matplotlib.figure import Figure
        from matplotlib.backends.backend_agg import FigureCanvasAgg
        buf=io.BytesIO(); styles=getSampleStyleSheet(); story=[]
        logo=finders.find('baseproject/images/2024_TGS_logo_blue.png')
        if logo: story.append(Image(logo,width=120,height=40,kind='proportional'))
        story += [Spacer(1,100),Paragraph('Battery Life Report',styles['Title']),Paragraph(heading,styles['Heading1']),Paragraph(str(pd.Timestamp.now(tz='UTC')),styles['Normal']),PageBreak(),Paragraph('Summary',styles['Heading1']),Table(summary)]
        for kind in ('map','histogram'):
            fig=Figure(figsize=(7,4)); FigureCanvasAgg(fig); ax=fig.subplots()
            if kind=='map': ax.scatter(data.PrimaryEasting,data.PrimaryNorthing,c=data.color,s=5); ax.set_aspect('equal'); ax.set_xlabel('Easting'); ax.set_ylabel('Northing')
            else: ax.hist(valid.RemDays.astype(float),bins=20); ax.set_xlabel('Remaining days'); ax.set_ylabel('Nodes')
            ax.set_title(kind.title()); img=io.BytesIO(); fig.savefig(img,format='png',dpi=130,bbox_inches='tight'); img.seek(0); story.append(Image(img,width=470,height=270,kind='proportional'))
        story += [PageBreak(),Paragraph('Priority nodes (first 200)',styles['Heading1'])]
        records=df.sort_values('RemDays',na_position='last').head(200); rows=[['Line','Station','Model','Days left']]+[[str(r.Line),str(r.Station),str(r.BatteryModel),f'{r.RemDays:.1f}' if pd.notna(r.RemDays) else 'Unknown'] for r in records.itertuples()]; t=Table(rows,repeatRows=1); t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.lightgrey),('FONTSIZE',(0,0),(-1,-1),9)])); story.append(t); SimpleDocTemplate(buf,pagesize=A4).build(story); response=HttpResponse(buf.getvalue(),content_type='application/pdf'); response['Content-Disposition']='attachment; filename="battery_life.pdf"'; return response
    script,div=components(layout)
    return render(request,'rov/battery_report_panel.html',dict(summary=summary,models=json.dumps(models,indent=2),script=script,div=div,resources=INLINE.render(),table=table))
