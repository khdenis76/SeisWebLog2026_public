"""Line Map: read-only receiver matching and distance sources."""
from contextlib import closing
from pathlib import Path
import sqlite3
import numpy as np
import pandas as pd


def _num(d, col):
    return pd.to_numeric(d[col], errors="coerce").replace([np.inf,-np.inf],np.nan) if col in d else pd.Series(np.nan,index=d.index,dtype=float)


def _text(d,col):
    return d[col].fillna("").astype(str).str.strip() if col in d else pd.Series("",index=d.index,dtype=str)


def _xy(d,x,y):
    e,n=_num(d,x),_num(d,y)
    valid=e.notna() & n.notna() & e.ne(0) & n.ne(0)
    return e.where(valid),n.where(valid)


def _identifier(value):
    if pd.isna(value):return ""
    s=str(value).strip().casefold()
    if s in {"", "0", "nan","none","null","na","n/a"}:return ""
    # SQLite/CSV readers may use integer-valued floats for numeric identifiers.
    if s.endswith(".0") and s[:-2].isdigit():s=s[:-2]
    return s


def _groups(d,col):
    groups={}
    for i,s in _num(d,col).items():
        if pd.notna(s):groups.setdefault(s,[]).append(i)
    return groups


def _known_positive(value):
    n=pd.to_numeric(value,errors="coerce")
    return n if pd.notna(n) and np.isfinite(n) and n>0 else None


def _unique_dsr_matches(fb,dsr):
    """Line/station first; refine by tier, shared planned line FK and exact node ID.
    Do not select arbitrary duplicate rows or pair multiple FB rows to one DSR row.
    """
    groups=_groups(dsr,"Station")
    result=[]
    for i,s in _num(fb,"Station").items():
        candidates=groups.get(s,[])[:]
        for a,b in (("TIER","TIER"),("Preplot_FK","RLPreplot_FK")):
            if a in fb and b in dsr and candidates:
                value=_known_positive(fb.at[i,a])
                if value is not None:
                    known=[j for j in candidates if _known_positive(dsr.at[j,b]) is not None]
                    if known:
                        candidates=[j for j in known if _known_positive(dsr.at[j,b])==value]
        node=_identifier(fb.at[i,"NODE_ID"]) if "NODE_ID" in fb else ""
        if node and candidates:
            exact=[j for j in candidates if node in {_identifier(dsr.at[j,k]) for k in ("Node","NODE_HEX_ID") if k in dsr}]
            if exact:candidates=exact
        result.append(candidates[0] if len(candidates)==1 else None)
    counts=pd.Series([i for i in result if i is not None],dtype=float).value_counts()
    return [i if i is not None and counts.get(i,0)==1 else None for i in result]


def _planned_pair(fb,planned,i,groups):
    """Optional RPPreplot fallback, allowing identical coordinates but not ambiguous ones."""
    sta=fb.at[i,"Station"]
    candidates=groups.get(sta,[])[:]
    for a,b in (("TIER","Tier"),("Preplot_FK","Line_FK")):
        if a in fb and b in planned and candidates:
            value=_known_positive(fb.at[i,a])
            if value is not None:
                known=[j for j in candidates if _known_positive(planned.at[j,b]) is not None]
                if known:candidates=[j for j in known if _known_positive(planned.at[j,b])==value]
    if not candidates:return None
    e,n=_xy(planned.loc[candidates],"X","Y")
    xy=pd.DataFrame({"e":e,"n":n}).dropna().drop_duplicates()
    return (float(xy.e.iloc[0]),float(xy.n.iloc[0])) if len(xy)==1 else None


def prepare_recdb_links(recdb,dsr,planned=None,line=None):
    """Construct plotting data for First Break, its Preplot and Primary Deployment.
    Inputs are copied; no project table is modified.
    """
    if recdb is None or len(recdb)==0:return pd.DataFrame()
    fb=recdb.copy().reset_index(drop=True)
    dsr=dsr.copy().reset_index(drop=True) if dsr is not None else pd.DataFrame()
    planned=planned.copy().reset_index(drop=True) if planned is not None else pd.DataFrame()
    # The reader filters by line, but also guard against accidental multi-line input.
    for f in (fb,dsr,planned):
        if line is not None and "Line" in f:
            f.drop(f.index[_num(f,"Line").ne(int(line))],inplace=True)
            f.reset_index(drop=True,inplace=True)
    if "Station" not in fb:fb["Station"]=_num(fb,"Point")
    fb["Station"]=_num(fb,"Station")
    fb["REC_X"],fb["REC_Y"]=_xy(fb,"REC_X","REC_Y")
    fb=fb.loc[fb.REC_X.notna() & fb.REC_Y.notna()].reset_index(drop=True)
    if fb.empty:return fb
    fb["Node"]=_text(fb,"NODE_ID") if "NODE_ID" in fb else _text(fb,"Node")
    if "REC_ID" in fb:fb["Node"]=fb.Node.where(fb.Node.ne(""),_text(fb,"REC_ID"))
    # Correct REC_DB schema is RPRE_X/RPRE_Y. PREP_X/Y is a legacy alternate.
    rpe,rpn=_xy(fb,"RPRE_X","RPRE_Y")
    legacy_e,legacy_n=_xy(fb,"PREP_X","PREP_Y")
    rpe,rpn=rpe.where(rpe.notna(),legacy_e),rpn.where(rpn.notna(),legacy_n)
    match=_unique_dsr_matches(fb,dsr)
    d=dsr.reindex([j if j is not None else -1 for j in match]).reset_index(drop=True)
    pp_e,pp_n=_xy(d,"PreplotEasting","PreplotNorthing")
    dep_e,dep_n=_xy(d,"PrimaryEasting","PrimaryNorthing")
    fb["PREP_X"],fb["PREP_Y"]=pp_e,pp_n
    fb["DEP_X"],fb["DEP_Y"]=dep_e,dep_n
    fb["PreplotSource"]=np.where(pp_e.notna(),"DSR preplot","")
    fb["MatchStatus"]=["Matched DSR station" if j is not None else "No unique DSR match" for j in match]
    fb["ROV"]=_text(d,"ROV")
    stamp=_text(d,"TimeStamp")
    fb["TimeStamp"]=stamp.where(stamp.ne(""),_text(fb,"DEPLOYTM"))
    groups=_groups(planned,"Point")
    for i in fb.index:
        if pd.notna(fb.at[i,"PREP_X"]):continue
        pair=_planned_pair(fb,planned,i,groups) if groups else None
        if pair is not None:
            fb.loc[i,["PREP_X","PREP_Y"]]=pair;fb.at[i,"PreplotSource"]="Project RPPreplot"
        elif pd.notna(rpe.at[i]) and pd.notna(rpn.at[i]):
            fb.loc[i,["PREP_X","PREP_Y"]]=[rpe.at[i],rpn.at[i]]
            fb.at[i,"PreplotSource"]="REC_DB stored preplot"
    fb["REC_DB_DistToPreplot"]=np.hypot(fb.REC_X-fb.PREP_X,fb.REC_Y-fb.PREP_Y)
    fb["REC_DB_DistToDeployment"]=np.hypot(fb.REC_X-fb.DEP_X,fb.REC_Y-fb.DEP_Y)
    for value,label in (("REC_DB_DistToPreplot","REC_DB_DistLabel"),("REC_DB_DistToDeployment","REC_DB_DepDistLabel")):
        fb[label]=fb[value].map(lambda x:f"{x:.1f} m" if pd.notna(x) and np.isfinite(x) else "")
    fb["Source"]="REC_DB"
    return fb


def _read_line(conn,table,line,required,fields,aliases=None):
    columns={r[1].casefold():r[1] for r in conn.execute('PRAGMA table_info("'+table+'")')}
    aliases=aliases or {}
    mapping={}
    for field in fields:
        for name in (field,*aliases.get(field,())):
            if name.casefold() in columns:
                mapping[field]=columns[name.casefold()];break
    if not all(n in mapping for n in required):return pd.DataFrame()
    def q(name):return '"'+name.replace('"','""')+'"'
    cols=", ".join(q(v)+" AS "+q(k) for k,v in mapping.items())
    return pd.read_sql_query("SELECT "+cols+" FROM "+q(table)+" WHERE "+q(mapping["Line"])+" = ?",conn,params=(int(line),))


def read_recdb_points_for_line(db_path,dsr,line):
    # Use only the selected line; do not open a nonexistent project database.
    try:
        uri=Path(db_path).resolve().as_uri()+"?mode=ro"
        with closing(sqlite3.connect(uri,uri=True)) as conn:
            rec=_read_line(conn,"REC_DB",line,("Line","Station","REC_X","REC_Y"),
                           ("Line","Station","NODE_ID","REC_ID","TIER","Preplot_FK","REC_X","REC_Y","RPRE_X","RPRE_Y","PREP_X","PREP_Y","DEPLOYTM"),
                           {"Station":("Point",),"NODE_ID":("Node",)})
            if rec.empty:return rec
            planned=_read_line(conn,"RPPreplot",line,("Line","Point","X","Y"),
                               ("Line","Point","X","Y","Tier","Line_FK"))
        return prepare_recdb_links(rec,dsr,planned,line)
    except (sqlite3.Error,pd.errors.DatabaseError,ValueError,OSError) as error:
        print("REC_DB Line Map lookup error:",error)
        return pd.DataFrame()


def distance_source(data,x0,y0,x1,y1,station_col="Station",node_col="Node",rov_col="ROV",time_col="TimeStamp"):
    """Return a compact source with valid pairs, preserving station and hover metadata."""
    if data is None or data.empty or not {x0,y0,x1,y1}.issubset(data):return pd.DataFrame()
    a,b=_xy(data,x0,y0);c,d=_xy(data,x1,y1)
    valid=a.notna() & b.notna() & c.notna() & d.notna()
    out=pd.DataFrame({x0:a,y0:b,x1:c,y1:d})
    for name in (station_col,node_col,rov_col,time_col,"PreplotSource","MatchStatus"):
        if name not in out:
            out[name]=_text(data,name)
    out=out.loc[valid].reset_index(drop=True)
    if out.empty:return out
    out["DIST_MID_X"]=(out[x0]+out[x1])/2
    out["DIST_MID_Y"]=(out[y0]+out[y1])/2
    out["DIST_VALUE"]=np.hypot(out[x1]-out[x0],out[y1]-out[y0])
    out=out.loc[np.isfinite(out.DIST_VALUE)].reset_index(drop=True)
    out["DIST_LABEL"]=out.DIST_VALUE.map(lambda x:f"{x:.1f} m")
    return out
