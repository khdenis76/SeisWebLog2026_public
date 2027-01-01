"""Shared battery estimates for existing ROV maps and reports."""
import json, re, fnmatch
from pathlib import Path
import pandas as pd
DEFAULTS=[dict(name='MASS',mask='RU+AU',days=130,start='deployment',allowance=0),dict(name='ZXPLR',mask='290000001-297080001',days=135,start='SM',allowance=0),dict(name='Z700',mask='268620004',days=60,start='SM',allowance=0),dict(name='OBX2-125',mask='20125',days=125,start='SM',allowance=0)]
def config_path(db): return Path(db).with_name('node_battery_models.json')
def config(db):
    p=config_path(db)
    return json.loads(p.read_text(encoding='utf-8')) if p.exists() else DEFAULTS

def clean(v): return '' if pd.isna(v) else str(v).strip()
def date(v):
    t=clean(v)
    return pd.to_datetime(t,dayfirst=not bool(re.match(r'^\d{4}-',t)),utc=True,errors='coerce')
def matches(mask,ru,au,node):
    if mask=='RU+AU': return bool(ru and au)
    tokens=re.findall(r'\d+',ru or node)
    for m in mask.split(','):
        m=m.strip()
        if re.fullmatch(r'\d+-\d+',m):
            a,b=map(int,m.split('-'))
            if any(a<=int(t)<=b for t in tokens): return True
        elif m.isdigit():
            if m in tokens: return True
        elif m and any(fnmatch.fnmatchcase(t.upper(),m.upper()) for t in (ru,node,au) if t): return True
    return False

def calculate(df,models,now=None):
    now=pd.Timestamp.now(tz='UTC') if now is None else now
    rows=[]
    for r in df.to_dict('records'):
        dep=date(r.get('TimeStamp')); rec=date(r.get('TimeStamp1'))
        if pd.isna(dep) or dep>now or pd.notna(rec) or clean(r.get('ROV1')) or pd.notna(date(r.get('PickupTimeUTC'))): continue
        ru,au,node=[clean(r.get(k)) for k in ('RemoteUnit','AUQRCode','Node')]
        found=[m for m in models if matches(m['mask'],ru,au,node)]
        mass=[m for m in found if m['mask']=='RU+AU']
        found=mass or found
        m=found[0] if len(found)==1 else None
        start=pd.NaT; rem=float('nan'); elapsed=float('nan'); issue='Unknown or ambiguous model'
        if m:
            if m['start']=='deployment': start=dep
            else:
                epoch=pd.to_numeric(r.get('StartTimeEpoch'),errors='coerce')
                if pd.notna(epoch) and epoch>0: start=pd.to_datetime(epoch,unit='s',utc=True,errors='coerce')
                if pd.isna(start): start=date(r.get('StartTimeUTC'))
            issue='Missing or invalid start time'
            if pd.notna(start) and start<=dep:
                elapsed=(now-start).total_seconds()/86400+float(m['allowance']); rem=float(m['days'])-elapsed; issue=''
        r.update(BatteryModel=m['name'] if m else 'Unknown',BatteryDays=elapsed,RemDays=rem,BatteryIssue=issue,DaysInWater=(now-dep).total_seconds()/86400,BatterySource=m['start'] if m else '')
        rows.append(r)
    return pd.DataFrame(rows,columns=list(dict.fromkeys([*df.columns,'BatteryModel','BatteryDays','RemDays','BatteryIssue','DaysInWater','BatterySource'])))
