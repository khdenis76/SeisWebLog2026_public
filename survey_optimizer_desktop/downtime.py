"""Calendar downtime assumptions. These are fractions of TOTAL calendar time.

No fabricated event timestamps: solver's time axis remains working time (with
the source's existing efficiency allowance, if used). Weather and technical
losses are non-overlapping, additional fractions of elapsed time.
"""
from datetime import datetime,timedelta,timezone
import math

def percentages(config):
    w,t=(float(config.get(k,0)) for k in ('weather_pct','technical_pct'))
    if not all(math.isfinite(x) and 0<=x<100 for x in (w,t)) or w+t>=100:
        raise ValueError('Weather + technical downtime must be below 100%.')
    return w,t

def calendar(working,w,t,start):
    base=float(working);total=base/(1-(w+t)/100.0)
    stamp=datetime.fromisoformat(str(start).replace(' UTC','+00:00').replace('Z','+00:00'))
    if stamp.tzinfo is None:stamp=stamp.replace(tzinfo=timezone.utc)
    return dict(working_seconds=base,weather_seconds=total*w/100,
                technical_seconds=total*t/100,calendar_seconds=total,
                calendar_eoj=(stamp.astimezone(timezone.utc)+timedelta(seconds=total)).strftime('%Y-%m-%d %H:%M:%S UTC'))

def annotate(result,config):
    w,t=percentages(config)
    for scenario in ('recommended','fastest','baseline'):
        if scenario not in result:continue
        r=result[scenario]
        for row in [r,*r['routes']]:
            row.update(calendar(row['seconds'],w,t,config['startUTC']))
    return result

def write_sheet(book,result,config):
    w,t=percentages(config)
    page=book.create_sheet('Calendar forecast')
    page.append(['Scenario','Vessel','Working h','Weather % calendar','Weather h','Technical % calendar','Technical h','Calendar h','Calendar days','Forecast EOJ UTC'])
    for scenario in ('recommended','fastest','baseline'):
        if scenario not in result:continue
        f=result[scenario]
        for name,row in [('Fleet (critical duration)',f),*((r['name'],r) for r in f['routes'])]:
            row=row if 'calendar_seconds' in row else calendar(row['seconds'],w,t,config['startUTC'])
            page.append([scenario,name,row['working_seconds']/3600,w,row['weather_seconds']/3600,t,row['technical_seconds']/3600,row['calendar_seconds']/3600,row['calendar_seconds']/86400,row['calendar_eoj']])
    page.append(['Percentages are non-overlapping fractions of calendar time. Detailed events are working-time estimates; no actual standby intervals predicted.'])
    page.freeze_panes='C2'
    for col in page.columns:page.column_dimensions[col[0].column_letter].width=23
