"""Project discovery, standalone CSV import, and read-only planning services."""
from __future__ import annotations
import csv
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime,timezone
import math
from pathlib import Path
import sqlite3
from .planner_engine import engine, fleet, source, map_preview

KNOT=1852.0/3600.0

@dataclass(frozen=True)
class Project:
    name:str
    path:Path
    identifier:int|None=None

def _ro(path):
    return sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True,timeout=10)

def registered_projects(root_db):
    """Return available non-deleted projects and an unambiguous active ID.
    No Django authentication bypass is attempted; this is local file access.
    """
    root_db=Path(root_db)
    with closing(_ro(root_db)) as db:
        columns={r[1] for r in db.execute('PRAGMA table_info(core_project)')}
        required={'id','name','root_path','folder_name'}
        if not required<=columns:raise ValueError('This is not a SeisWebLog root db.sqlite3.')
        where=' WHERE COALESCE(is_deleted,0)=0' if 'is_deleted' in columns else ''
        rows=db.execute('SELECT id,name,root_path,folder_name FROM core_project'+where+' ORDER BY name').fetchall()
        projects=[]
        missing=[]
        for i,name,root,folder in rows:
            path=(Path(root).expanduser()/folder/'data'/'project.sqlite3')
            if path.is_file():projects.append(Project(name,path.resolve(),int(i)))
            else:missing.append((name,str(path)))
        ids={p.identifier for p in projects}
        try:
            active={int(r[0]) for r in db.execute('SELECT DISTINCT active_project_id FROM core_usersettings WHERE active_project_id IS NOT NULL') if int(r[0]) in ids}
        except sqlite3.Error:active=set()
        return projects,(next(iter(active)) if len(active)==1 else None),missing

def inspect_project(path):
    path=Path(path).expanduser().resolve()
    if not path.is_file():raise ValueError('Project file not found.')
    with closing(_ro(path)) as db:
        tables={r[0].casefold() for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {'rppreplot','sppreplot','blackbox'}&tables:raise ValueError('No RPPreplot, SPPreplot or BlackBox table in this database.')
        result={}
        for name,table in (('receiver','RPPreplot'),('source','SPPreplot')):
            if table.casefold() not in tables:
                result[name]=[]
                continue
            cols={r[1].casefold() for r in db.execute(f'PRAGMA table_info({table})')}
            if not {'tier','pointindex','line','point','x','y'}<=cols:
                raise ValueError(f'{table} has incompatible columns. Expected Tier, PointIndex, Line, Point, X, Y.')
            result[name]=db.execute(f'SELECT Tier,PointIndex,Line,count(*) FROM {table} GROUP BY Tier,PointIndex,Line ORDER BY 1,2,3').fetchall()
        return result

def read_preview(path,mode,layout):
    return (map_preview.receiver_preview if mode=='receiver' else map_preview.source_preview)(path,layout)

def calculate(path,mode,config):
    if not config.get('lines'):raise ValueError('Select at least one line.')
    if not 1<=len(config.get('fleet',[]))<=50:raise ValueError('Choose 1–50 vessels.')
    from .downtime import percentages,annotate
    percentages(config)
    if mode=='source':return annotate(source.compute(path,config),config)
    groups,excluded=engine.read(path,config)
    result=fleet.schedule(groups,config)
    result.update(excluded=excluded,count=sum(map(len,groups.values())))
    from .production_schedule import dsr_daily
    try:result['actual_daily']=dsr_daily(path,config)
    except (sqlite3.Error,ValueError,TypeError) as exc:
        # Planned work is still usable if optional actual history cannot be read.
        result['actual_daily']=dict(counts={},info={},error=str(exc))
    return annotate(result,config)

def now_utc():
    return datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00','Z')

def _integer(v,field):
    try:
        n=int(str(v).strip())
    except (ValueError,TypeError):
        try:
            f=float(v)
            if not math.isfinite(f) or not f.is_integer():raise ValueError
            n=int(f)
        except (ValueError,TypeError,OverflowError):
            raise ValueError(f'{field} must be an integer.')
    return n

def import_preplot_csv(csv_path,destination,mode):
    """Import into a caller-created temporary planning DB only. Never edit a project."""
    if mode not in {'receiver','source'}:raise ValueError('Invalid preplot type.')
    table='RPPreplot' if mode=='receiver' else 'SPPreplot'
    destination=Path(destination)
    # Prevent writes to an ordinary SeisWebLog project even if wrongly called.
    if destination.name!='optimizer_scratch.sqlite3':raise ValueError('Import destination must be optimizer_scratch.sqlite3.')
    with open(csv_path,'r',encoding='utf-8-sig',newline='') as fp:
        sample=fp.read(65536);fp.seek(0)
        try:dialect=csv.Sniffer().sniff(sample,delimiters=',;\t')
        except csv.Error:raise ValueError('CSV needs comma, semicolon or tab-separated header and records.')
        reader=csv.DictReader(fp,dialect=dialect)
        if not reader.fieldnames:raise ValueError('CSV header missing.')
        names={n.strip().casefold().replace(' ','').replace('_',''):n for n in reader.fieldnames}
        def field(*aliases,required=True):
            for a in aliases:
                if a in names:return names[a]
            if required:raise ValueError(f'Missing CSV column: {aliases[0]}')
        l=field('line','rl','sl','linenumber')
        p=field('point','station','sp','rp','shotpoint')
        x=field('x','easting','preploteasting')
        y=field('y','northing','preplotnorthing')
        t=field('tier',required=False);i=field('pointindex','index',required=False)
        db=sqlite3.connect(destination)
        count=0
        try:
            db.execute('BEGIN')
            db.execute(f'DROP TABLE IF EXISTS {table}')
            db.execute(f'CREATE TABLE {table}(Tier INTEGER,PointIndex INTEGER,Line INTEGER,Point INTEGER,X REAL,Y REAL,UNIQUE(Tier,PointIndex,Line,Point))')
            db.execute('CREATE TABLE IF NOT EXISTS DSR(Line INTEGER,Station INTEGER,TimeStamp TEXT,TimeStamp1 TEXT)')
            batch=[]
            for row in reader:
                try:
                    if all(not (v or '').strip() for v in row.values() if isinstance(v,str)) and not any(v for v in row.values() if isinstance(v,list)):continue
                    e,n=float(row[x]),float(row[y])
                    if not math.isfinite(e) or not math.isfinite(n) or not(e or n):raise ValueError('Invalid projected coordinates.')
                    record=(_integer(row[t],'Tier') if t and (row[t] or '').strip() else 1,
                            _integer(row[i],'PointIndex') if i and (row[i] or '').strip() else 1,
                            _integer(row[l],'Line'),_integer(row[p],'Point'),e,n)
                    batch.append(record);count+=1
                    if len(batch)>=10000:
                        db.executemany(f'INSERT INTO {table} VALUES(?,?,?,?,?,?)',batch);batch.clear()
                except (ValueError,TypeError,KeyError,OverflowError,sqlite3.IntegrityError) as exc:
                    raise ValueError(f'CSV record near line {reader.line_num}: {exc}') from exc
            db.executemany(f'INSERT INTO {table} VALUES(?,?,?,?,?,?)',batch)
            if not count:raise ValueError('CSV has no preplot records.')
            db.commit()
        except Exception:
            db.rollback();raise
        finally:db.close()
    return count
