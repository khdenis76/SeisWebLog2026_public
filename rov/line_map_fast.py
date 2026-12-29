"""Read-only indexed Black Box lookup for the selected-line map.
Preserves UTC comparison, legacy timestamps and config filters.
"""
from contextlib import closing
from datetime import timedelta
from pathlib import Path
import sqlite3
import numpy as np
import pandas as pd
from .survey_time import parse_survey_timestamp, register_survey_time

COLUMNS = ("ID","TimeStamp","VesselEasting","VesselNorthing","VesselHDG",
           "ROV1_INS_Easting","ROV1_INS_Northing","ROV1_USBL_Easting","ROV1_USBL_Northing",
           "ROV2_INS_Easting","ROV2_INS_Northing","ROV2_USBL_Easting","ROV2_USBL_Northing",
           "File_FK","Config_FK")
# Standard padded date patterns. All other values go through the exact parser,
# including unpadded dates, whitespace, ISO basic/week dates and malformed data.
D = "[0-9]"
YEAR, MONTH, DAY = D*4,D*2,D*2
ISO = YEAR+"-"+MONTH+"-"+DAY+"*"
DMY_SLASH = DAY+"/"+MONTH+"/"+YEAR+"*"
DMY_DASH = DAY+"-"+MONTH+"-"+YEAR+"*"
YMD_SLASH = YEAR+"/"+MONTH+"/"+DAY+"*"


def _bounds(df):
    if "TimeStamp" not in df:
        return None,None,[]
    times = [t for t in (parse_survey_timestamp(v) for v in df["TimeStamp"]) if t is not None]
    return (min(times),max(times),times) if times else (None,None,[])


def _timestamp_index(conn):
    for row in conn.execute("PRAGMA index_list(BlackBox)"):
        if row[4]:  # partial indexes cannot cover all rows
            continue
        name = row[1]
        quoted = '"' + name.replace('"','""') + '"'
        cols = conn.execute("PRAGMA index_info("+quoted+")").fetchall()
        if cols and cols[0][2]=="TimeStamp":
            return " INDEXED BY "+quoted
    return ""


def _candidate_sql(start,end,index):
    # Widen by one UTC day at both ends: offset-aware inputs may carry an
    # adjacent local date. Exact UTC bounds are enforced AFTER normalizing.
    first=start.date()-timedelta(days=1)
    last=end.date()+timedelta(days=1)
    def branch(where):return 'SELECT ID, swl_iso_time(TimeStamp) AS ts FROM BlackBox'+index+' WHERE '+where
    parts=[branch("TimeStamp>=? AND TimeStamp<? AND TimeStamp GLOB ?")]
    args=[first.isoformat(),(last+timedelta(days=1)).isoformat(),ISO]
    patterns=[ISO]
    if (last-first).days<=21 and index:
        for i in range((last-first).days+1):
            day=first+timedelta(days=i)
            for fmt,pattern in (("%d/%m/%Y",DMY_SLASH),("%d-%m-%Y",DMY_DASH),("%Y/%m/%d",YMD_SLASH)):
                prefix=day.strftime(fmt)
                parts.append(branch("TimeStamp>=? AND TimeStamp<? AND TimeStamp GLOB ?"))
                args.extend((prefix,prefix+"\uffff",pattern))
        patterns.extend((DMY_SLASH,DMY_DASH,YMD_SLASH))
    # A cheap covering-index scan checks nonstandard strings. Python parsing
    # is performed only on those values and on dates within the selected range.
    parts.append(branch(" AND ".join("TimeStamp NOT GLOB ?" for _ in patterns)))
    args.extend(patterns)
    return " UNION ALL ".join(parts),args


def _sample(df, cap, station_times):
    if cap is None or len(df)<=cap:
        return df
    # Keep exact first/last rows, regularly spaced samples, and the two
    # nearest track samples to each actual deployment timestamp.
    n=len(df)
    seconds=pd.to_datetime(df.TimeStamp,errors="coerce").to_numpy(dtype="datetime64[us]")
    times=np.array(station_times,dtype="datetime64[us]")
    near=np.searchsorted(seconds,times)
    required=np.unique(np.clip(np.r_[0,n-1,near,near-1],0,n-1))
    remaining=max(0,cap-len(required))
    regular=np.linspace(0,n-1,remaining,dtype=int) if remaining else np.array([],dtype=int)
    return df.iloc[np.union1d(required,regular)].reset_index(drop=True)


def load_line_track(db_path,df,config_id,max_points=12000):
    start,end,stations=_bounds(df)
    if start is None:
        return pd.DataFrame(columns=COLUMNS)
    uri=Path(db_path).resolve().as_uri()+"?mode=ro"
    with closing(sqlite3.connect(uri,uri=True)) as conn:
        register_survey_time(conn)
        index=_timestamp_index(conn)
        # CTE materialization avoids evaluating the expensive parser repeatedly.
        if sqlite3.sqlite_version_info < (3,35,0):
            materialized=""
        else:
            materialized="MATERIALIZED "
        sql,args=_candidate_sql(start,end,index)
        selected=", ".join("bb."+c for c in COLUMNS if c not in ("TimeStamp","Config_FK"))
        query=f"""WITH candidates AS {materialized}({sql})
            SELECT {selected}, c.ts AS TimeStamp, bf.Config_FK
            FROM candidates c
            CROSS JOIN BlackBox bb ON bb.ID=c.ID
            CROSS JOIN BlackBox_Files bf ON bf.ID=bb.File_FK
            WHERE c.ts>=? AND c.ts<=? AND bf.Config_FK=?
            ORDER BY c.ts, bb.ID"""
        args.extend((start.isoformat(sep=" ",timespec="microseconds"),
                     end.isoformat(sep=" ",timespec="microseconds"),int(config_id)))
        result=pd.read_sql_query(query,conn,params=args)
    total=len(result)
    for c in COLUMNS:
        if c!="TimeStamp":
            result[c]=pd.to_numeric(result[c],errors="coerce")
    result=_sample(result,max_points,stations)
    result.attrs["total_points"]=total
    return result
