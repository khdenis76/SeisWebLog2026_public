"""Synthetic, non-operational survey example."""
import sqlite3
import json
from contextlib import closing
from datetime import datetime,timedelta,timezone
from pathlib import Path

def create_demo(path):
    path=Path(path)
    with closing(sqlite3.connect(path)) as db, db:
        for table in ('RPPreplot','SPPreplot'):
            db.execute(f'CREATE TABLE {table}(Tier INTEGER, PointIndex INTEGER, Line INTEGER, Point INTEGER, X REAL, Y REAL, PRIMARY KEY(Tier,PointIndex,Line,Point))')
        db.execute('CREATE TABLE DSR(Line INTEGER,Station INTEGER,TimeStamp TEXT,TimeStamp1 TEXT,PrimaryEasting REAL,PrimaryNorthing REAL,PrimaryEasting1 REAL,PrimaryNorthing1 REAL,Node TEXT,ROV TEXT,ROV1 TEXT)')
        for i in range(8):
            line=1101+2*i
            for j in range(40):
                station=3001+2*j;e=420000+350*i;n=6800000+50*j
                db.execute('INSERT INTO RPPreplot VALUES(1,1,?,?,?,?)',(line,station,e,n))
                if i<2 or (i==2 and j<20):
                    recovered=i==0 and j<22
                    db.execute('INSERT INTO DSR VALUES(?,?,?,?,?,?,?,?,?,?,?)',(line,station,'2026-12-20 08:00:00','2026-12-22 08:00:00' if recovered else None,e+1.5,n-1.2,e+2,n-1 if recovered else None,f'DEMO-{i}-{j}','ROV A','ROV B' if recovered else None))
        for i in range(10):
            for j in range(100):
                db.execute('INSERT INTO SPPreplot VALUES(1,1,?,?,?,?)',(9001+2*i,2001+j,419600+25*j,6799800+300*i))
        db.execute('CREATE TABLE project_main(id INTEGER, epsg TEXT)')
        db.execute("INSERT INTO project_main VALUES(1,'32733')")
        db.execute('CREATE TABLE project_shapes(id INTEGER, FullName TEXT, FileName TEXT, isFilled INTEGER, FillColor TEXT, LineColor TEXT, LineWidth INTEGER, LineStyle TEXT)')
        vector=path.with_name('demo_survey_boundary.geojson')
        vector.write_text(json.dumps({"type":"FeatureCollection","crs":{"type":"name","properties":{"name":"EPSG:32733"}},"features":[
            {"type":"Feature","properties":{"name":"Synthetic boundary"},"geometry":{"type":"Polygon","coordinates":[[[419350,6799550],[423200,6799550],[423200,6803000],[419350,6803000],[419350,6799550]],[[420500,6801700],[420700,6801700],[420700,6801950],[420500,6801950],[420500,6801700]]]}}]}))
        db.execute('INSERT INTO project_shapes VALUES(1,?,?,1,?,?,1,?)',(str(vector),'Demo survey boundary','#abc9c0','#537d75','dash'))
        db.execute('CREATE TABLE BBox_Configs_List(ID INTEGER, Vessel_name TEXT, rov1_name TEXT, rov2_name TEXT)')
        db.execute("INSERT INTO BBox_Configs_List VALUES(1,'Demo vessel','DEMO ROV A','DEMO ROV B')")
        db.execute('CREATE TABLE BlackBox_Files(ID INTEGER, FileName TEXT, Config_FK INTEGER)')
        db.executemany('INSERT INTO BlackBox_Files VALUES(?,?,1)',[(1,'demo_20261220_0800.csv'),(2,'demo_20261220_1200.csv')])
        cols=','.join(f'ROV{i}_{part} REAL' for i in (1,2) for part in ('INS_Easting','INS_Northing','USBL_Easting','USBL_Northing','Depth','Depth1','Depth2','SOG'))
        db.execute(f'CREATE TABLE BlackBox(ID INTEGER PRIMARY KEY,TimeStamp TEXT,File_FK INTEGER,{cols})')
        for file in (1,2):
            start=datetime(2026,12,20,8 if file==1 else 12,tzinfo=timezone.utc)
            records=[]
            for j in range(901):
                t=j*2
                when=start+timedelta(seconds=t)
                stamp=when.strftime('%d/%m/%Y %H:%M:%S.0' if j%2 else '%Y-%m-%d %H:%M:%S')
                record=[stamp,file]
                for i in (1,2):
                    rate=.50 if i==1 else .45
                    depth=min(t*rate,300) if t<850 else max(0,300-(t-850)*(.40 if i==1 else .35))
                    e=420000+i*350+t*(.38 if i==1 else .4)
                    n=6800000+.08*t
                    record.extend([e,n,e+1,n-1,depth,depth+.2,depth-.1,(.39 if i==1 else .41)*3600/1852])
                records.append(record)
            db.executemany('INSERT INTO BlackBox(TimeStamp,File_FK,'+','.join(f'ROV{i}_{part}' for i in (1,2) for part in ('INS_Easting','INS_Northing','USBL_Easting','USBL_Northing','Depth','Depth1','Depth2','SOG'))+') VALUES('+','.join(['?']*18)+')',records)
    return path
