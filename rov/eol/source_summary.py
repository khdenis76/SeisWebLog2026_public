"""Read-only EOL source acquisition / receiver seabed timing report.

Uses current project template, source preplot, raw Shot Table and SPS data.
Never infer sail-line IDs from the mask and never count import-history rows.
"""
from collections import defaultdict, Counter
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import math
import pandas as pd

NA="—"
PURPOSE={1:"Production",2:"Non-Production",3:"Non-Production-Infill",4:"Production-Infill",5:"Test",6:"Other"}

def integer(x):
    if x is None:return None
    try:
        n=int(x)
        return n if float(x)==n else None
    except (ValueError,TypeError,OverflowError):return None

def txt(x):
    if x is None or pd.isna(x):return ""
    return str(x).strip()

def show(x):
    return NA if x is None or pd.isna(x) else str(x)

def stamp(x):
    if x is None or pd.isna(x):return NA
    # Preserve any measured fractional seconds (including shot microseconds).
    return x.strftime("%Y-%m-%d %H:%M:%S.%f").rstrip("0").rstrip(".")

def utc_times(series):
    raw=series.astype("string").str.strip()
    day=raw.str.match(r"^\d{1,2}[/\-]\d{1,2}[/\-]\d{4}",na=False)
    out=pd.Series(pd.NaT,index=series.index,dtype="datetime64[ns, UTC]")
    for mask,flag in ((day,True),(~day,False)):
        if mask.any():out.loc[mask]=pd.to_datetime(raw.loc[mask],format="mixed",dayfirst=flag,utc=True,errors="coerce")
    return out

def pair_times(a,b):
    vals=utc_times(pd.Series([a,b]))
    return tuple(None if pd.isna(t) else t for t in vals)

def col(df,name):
    return df[name] if name in df else pd.Series(None,index=df.index,dtype=object)

def receiver_window(df,planned):
    """Only confirm a full window when each planned station is unambiguous.
    DSR timestamps are proxies for seabed deployment/recovery events.
    """
    df=df.reset_index(drop=True)
    stations=col(df,"Station").map(integer)
    dep=utc_times(col(df,"TimeStamp"));rec=utc_times(col(df,"TimeStamp1"))
    required=set(planned)|set(stations[stations.notna() & (dep.notna()|rec.notna())].map(int))
    planned=set(planned)
    actual_dep=set(stations[stations.notna()&dep.notna()].map(int))
    actual_rec=set(stations[stations.notna()&rec.notna()].map(int))
    # Known timestamps can prove a conflict even when the full history is incomplete.
    def bounds(s):
        return (s.min(),s.max()) if s.notna().any() else (None,None)
    d0,d1=bounds(dep);r0,r1=bounds(rec)
    issues=[]
    if not planned:issues.append("receiver preplot missing")
    if not required:issues.append("no receiver stations")
    md=required-actual_dep;mr=required-actual_rec
    if md:issues.append(f"{len(md)} required/observed stations without deployment time")
    if mr:issues.append(f"{len(mr)} required/observed stations without recovery time")
    if ((dep.notna()|rec.notna())&stations.isna()).any():issues.append("timed record without station")
    bad=0
    for s in required:
        mask=stations==s
        ds=dep[mask].dropna().unique();rs=rec[mask].dropna().unique()
        nodes={txt(v) for v in col(df,"Node")[mask] if txt(v)}
        if len(ds)>1 or len(rs)>1 or len(nodes)>1 or (len(ds)==1 and len(rs)==1 and rs[0]<=ds[0]):bad+=1
    if bad:issues.append(f"{bad} station(s) with conflicting/reversed events")
    if d1 is not None and r0 is not None and r0<=d1:issues.append("no positive common seabed interval")
    verified=not issues and d1 is not None and r0 is not None
    rows=[
        ["Planned receiver stations",len(planned) if planned else NA],
        ["Planned stations with deployment time",len(planned&actual_dep) if planned else NA],
        ["Planned stations with recovery time",len(planned&actual_rec) if planned else NA],
        ["All observed deployed / recovered stations",f"{len(actual_dep)} / {len(actual_rec)}"],
        ["First deployment (UTC)",stamp(d0)],["Last deployment (UTC)",stamp(d1)],
        ["First recovery (UTC)",stamp(r0)],["Last recovery (UTC)",stamp(r1)],
        ["Common seabed interval",f"{stamp(d1)} — {stamp(r0)}" if d1 is not None and r0 is not None and d1<r0 else NA],
        ["Window duration (h)",f"{(r0-d1).total_seconds()/3600:.2f}" if d1 is not None and r0 is not None and d1<r0 else NA],
        ["Timing evidence","PASS" if verified else "NOT EVALUATED"],
        ["Window validation","All planned and observed stations have consistent deployment/recovery times." if verified else "; ".join(issues) or "Incomplete DSR dates."],
    ]
    return d1,r0,verified,rows

class Reader:
    def __init__(self,c):
        self.c=c
    def cols(self,table):
        return {r[1].lower():r[1] for r in self.c.execute(f'PRAGMA table_info("{table}")')}
    def has(self,table,*fields):
        cols=self.cols(table);return bool(cols) and all(f.lower() in cols for f in fields)
    def all(self,sql,args=()):
        return [dict(r) for r in self.c.execute(sql,args)]
    def projection(self,table,fields):
        cols=self.cols(table)
        return ",".join(f'"{cols[k.lower()]}" AS "{k}"' if k.lower() in cols else f'NULL AS "{k}"' for k in fields)
    def rows(self,table,fields,where="",args=()):
        if not self.cols(table):return []
        return self.all(f'SELECT {self.projection(table,fields)} FROM "{table}" {where}',args)
    def by_values(self,table,fields,key,values):
        if not self.has(table,key) or not values:return []
        out=[]
        vals=list(values)
        for i in range(0,len(vals),400):
            chunk=vals[i:i+400];ph=",".join("?" for _ in chunk)
            out+=self.rows(table,fields,f'WHERE "{key}" IN ({ph})',chunk)
        return out

def template_scope(r,line):
    """Production Monitor ordering: group order and ascending/descending
    source lines within each active group, then inclusive endpoints.
    """
    template=r.rows("project_template",["FirstSL","LastSL","LNum","Tier"],"WHERE RLine=?",(line,)) if r.has("project_template","RLine","FirstSL","LastSL") else []
    template.sort(key=lambda t:(integer(t['Tier']) or 0,integer(t['FirstSL']) or 0,integer(t['LastSL']) or 0))
    plan=r.rows("SLPreplot",["ID","Line","Tier","Points"])
    planned_by=defaultdict(list)
    for p in plan:
        k=integer(p["Line"])
        if k is not None:planned_by[k].append(p)
    raw=set(planned_by)
    configs=r.rows("project_template_sl_groups",["group_no","start_line","end_line","direction","is_active"])
    configs=[x for x in configs if integer(x["is_active"])!=0]
    groups=[]
    if configs:
        for g in sorted(configs,key=lambda v:integer(v["group_no"]) or 0):
            a,b=integer(g["start_line"]),integer(g["end_line"])
            if a is None or b is None:continue
            groups.append(sorted((x for x in raw if min(a,b)<=x<=max(a,b)),reverse=txt(g["direction"]).lower()=="desc"))
    elif raw:groups=[sorted(raw)]
    def expand(a,b):
        first=next((i for i,v in enumerate(groups) if a in v),None)
        last=next((i for i,v in enumerate(groups) if b in v),None)
        if first is None or last is None or first>last:return None
        if first==last:
            g=groups[first];i,j=g.index(a),g.index(b);return g[min(i,j):max(i,j)+1]
        return groups[first][groups[first].index(a):]+[x for g in groups[first+1:last] for x in g]+groups[last][:groups[last].index(b)+1]
    selected=[];seen=set();unresolved=[];scope_rows=[];provisional=[]
    for tr in template:
        a,b=integer(tr["FirstSL"]),integer(tr["LastSL"]);expected=integer(tr["LNum"])
        resolved=expand(a,b) if a is not None and b is not None else None
        if resolved is None:
            if not configs and a is not None and b is not None:
                # Missing source preplot/endpoints: show only known preplot
                # and real acquisition within numeric range, never fabricate integers.
                provisional.append((min(a,b),max(a,b)))
                resolved=sorted(x for x in raw if min(a,b)<=x<=max(a,b))
            else:resolved=[]
            detail="Unresolved template endpoints / source preplot"
            unresolved.append(detail)
        else:
            resolved=list(dict.fromkeys(resolved))
            detail="Resolved" if expected is not None and len(resolved)==expected else "LNum mismatch or missing"
            if detail!="Resolved":unresolved.append(detail)
        scope_rows.append([show(a),show(b),show(expected),show(tr["Tier"]),len(resolved),detail])
        for k in resolved:
            if k not in seen:selected.append(k);seen.add(k)
    if provisional:
        # Discover real acquired lines in unresolved ungrouped ranges, index
        # on Line/nav_line when available. Do NOT turn them into planned evidence.
        for a,b in provisional:
            for table,k in (("SLSolution","Line"),("SHOT_TABLE","nav_line")):
                if r.has(table,k):
                    for row in r.all(f'SELECT DISTINCT "{k}" AS sl FROM "{table}" WHERE "{k}" BETWEEN ? AND ?',(a,b)):
                        x=integer(row["sl"])
                        if x is not None and x not in seen:selected.append(x);seen.add(x)
    if not template:unresolved.append("No project-template association")
    return selected,planned_by,scope_rows,not unresolved and bool(selected),unresolved

def preplot_count(r,plans,solution,cache):
    if not plans:return None,"No source preplot"
    fk=integer(solution.get("PPLine_FK"))
    tier=integer(solution.get("Tier"))
    exact=[p for p in plans if fk is not None and fk>0 and integer(p["ID"])==fk]
    tier_match=[p for p in plans if tier is not None and tier>0 and integer(p["Tier"])==tier]
    if fk is not None and fk>0 and not exact:return None,"SPS preplot reference does not match line"
    candidates=exact or tier_match or plans
    if len(candidates)!=1:return None,"Ambiguous preplot tier"
    p=candidates[0];n=integer(p["Points"]);pid=integer(p["ID"])
    if n is not None and n>0:return n,""
    if pid is not None and r.has("SPPreplot","Line_FK","Point"):
        if pid not in cache:
            cache[pid]=r.c.execute("SELECT COUNT(DISTINCT Point) FROM SPPreplot WHERE Line_FK=?",(pid,)).fetchone()[0]
        if cache[pid]>0:return cache[pid],"Counted unique SPPreplot points"
    return None,"Planned shot count missing"

SOL_FIELDS=["ID","SailLine","Line","Seq","Attempt","Tier","PPLine_FK","Vessel_FK","purpose_id",
            "Start_Time","End_Time","Start_Production_Time","End_Production_Time",
            "ProductionCount","NonProductionCount","KillCount"]

def sps_stats(r,ids,prod):
    """Aggregate counts in SQLite, parse only selected source timestamps in
    bounded chunks to handle ISO and D/M/Y without lexicographic time errors."""
    out={}
    if not r.has("SPSolution","SailLine_FK") or not ids:return out
    has_pt=r.has("SPSolution","Point");has_time=r.has("SPSolution","TimeStamp")
    for i in range(0,len(ids),400):
        part=ids[i:i+400];ph=",".join("?" for _ in part)
        expr="COUNT(DISTINCT Point)" if has_pt else "NULL"
        pc="COUNT(DISTINCT CASE WHEN LENGTH(TRIM(FireCode))=1 AND INSTR(?,UPPER(TRIM(FireCode)))>0 THEN Point END)" if prod and has_pt and r.has("SPSolution","FireCode") else "NULL"
        args=([prod] if pc!="NULL" else [])+part
        for row in r.all(f"SELECT SailLine_FK AS id,COUNT(*) AS n,{expr} AS points,{pc} AS production FROM SPSolution WHERE SailLine_FK IN ({ph}) GROUP BY SailLine_FK",args):
            out[integer(row["id"])]=dict(n=row["n"],points=row["points"],production=row["production"],valid=0,lo=None,hi=None)
        if has_time:
            sql=f"SELECT SailLine_FK AS id,TimeStamp AS t FROM SPSolution WHERE SailLine_FK IN ({ph})"
            for chunk in pd.read_sql_query(sql,r.c,params=part,chunksize=50000):
                chunk["t"]=utc_times(chunk["t"])
                for sid,v in chunk.groupby("id")["t"]:
                    o=out[integer(sid)];valid=v.dropna()
                    if valid.empty:continue
                    lo,hi=valid.min(),valid.max();o["valid"]+=len(valid)
                    o["lo"]=min(o["lo"],lo) if o["lo"] is not None else lo
                    o["hi"]=max(o["hi"],hi) if o["hi"] is not None else hi
    return out

def st_stats(r,lines,prod):
    if not r.has("SHOT_TABLE","nav_line","nav_line_code") or not lines:return []
    c=r.cols("SHOT_TABLE")
    def f(k):return '"'+c[k.lower()]+'"' if k.lower() in c else "NULL"
    year,day,hh,mm,ss,us=[f(x) for x in ("shot_year","shot_day","shot_hour","shot_minute","shot_second","shot_microsecond")]
    # Lexically sortable integer YY... microsecond key, valid Gregorian DOY,
    # no per-record Python transfer. Missing fractional part = second precision.
    valid=f"""({year} BETWEEN 1900 AND 2199 AND {day} BETWEEN 1 AND
      (365+CASE WHEN {year}%4=0 AND ({year}%100!=0 OR {year}%400=0) THEN 1 ELSE 0 END)
      AND {hh} BETWEEN 0 AND 23 AND {mm} BETWEEN 0 AND 59 AND {ss} BETWEEN 0 AND 59
      AND COALESCE({us},0) BETWEEN 0 AND 999999)"""
    ts=f"""CASE WHEN {valid} THEN CAST({year} AS INTEGER)*1000000000000000+
       CAST({day} AS INTEGER)*1000000000000+CAST({hh} AS INTEGER)*10000000000+
       CAST({mm} AS INTEGER)*100000000+CAST({ss} AS INTEGER)*1000000+CAST(COALESCE({us},0) AS INTEGER) END"""
    fire=f("fire_code");station=f("nav_station")
    station_count=f"COUNT(DISTINCT {station})" if r.has("SHOT_TABLE","nav_station") else "NULL"
    pc=f"COUNT(DISTINCT CASE WHEN LENGTH(TRIM({fire}))=1 AND INSTR(?,UPPER(TRIM({fire})))>0 THEN {station} END)" if prod and r.has("SHOT_TABLE","fire_code","nav_station") else "NULL"
    args0=[prod] if pc!="NULL" else []
    out=[]
    for i in range(0,len(lines),400):
        part=lines[i:i+400];ph=",".join("?" for _ in part)
        seq,attempt,vessel=f("seq"),f("attempt"),f("vessel")
        q=f"""SELECT nav_line AS line,TRIM(nav_line_code) AS code,{seq} AS seq,{attempt} AS attempt,
            COUNT(*) AS n,{station_count} AS stations,{pc} AS production,
            COUNT({ts}) AS valid,MIN({ts}) AS lo,MAX({ts}) AS hi,
            MIN(NULLIF(TRIM({vessel}),'')) AS vessel,COUNT(DISTINCT NULLIF(TRIM({vessel}),'')) AS vessels
            FROM SHOT_TABLE WHERE nav_line IN ({ph})
            GROUP BY nav_line,TRIM(nav_line_code),{seq},{attempt}"""
        out+=r.all(q,args0+part)
    def convert(k):
        if k is None:return None
        s=str(k)
        try:return pd.Timestamp(datetime.strptime(s[:7],"%Y%j").replace(tzinfo=timezone.utc)+timedelta(hours=int(s[7:9]),minutes=int(s[9:11]),seconds=int(s[11:13]),microseconds=int(s[13:19])))
        except (ValueError,OverflowError):return None
    for o in out:o["lo"]=convert(o["lo"]);o["hi"]=convert(o["hi"])
    return out

def classify(lo,hi,complete,d1,r0,verified):
    # Any known outside timestamp proves a conflict; cannot assert PASS if
    # either source or receiver record coverage is incomplete.
    known=[x for x in (lo,hi) if x is not None]
    reasons=[]
    if d1 is not None and any(x<d1 for x in known):reasons.append("Acquisition before last deployment")
    if r0 is not None and any(x>r0 for x in known):reasons.append("Acquisition after first recovery")
    if reasons:return "FAIL","; ".join(reasons)
    if lo is None or hi is None or not complete:return "NOT EVALUATED","Incomplete or ambiguous acquisition timestamps"
    if not verified:return "NOT EVALUATED","Receiver seabed window not verified"
    return "PASS","Entire recorded acquisition interval within window"

def purpose_for(sol,st,fleet,assignments):
    vessel_id=integer(sol.get("Vessel_FK"))
    vessel=fleet.get(vessel_id) or txt(st.get("vessel"))
    if vessel_id is None and vessel:
        found=[k for k,v in fleet.items() if v.casefold()==vessel.casefold()]
        if len(found)==1:vessel_id=found[0]
    purpose=integer(sol.get("purpose_id"))
    if purpose not in PURPOSE:
        seq=integer(sol.get("Seq")) if sol else integer(st.get("seq"))
        found={integer(a["purpose_id"]) for a in assignments if integer(a["vessel_id"])==vessel_id and vessel_id is not None and seq is not None and integer(a["seq_first"]) is not None and integer(a["seq_last"]) is not None and min(integer(a["seq_first"]),integer(a["seq_last"]))<=seq<=max(integer(a["seq_first"]),integer(a["seq_last"]))}
        if len(found)==1:purpose=found.pop()
    return vessel or NA,PURPOSE.get(purpose,"Unassigned"),purpose

def build_source_summary(db_path,line,df,title="Source Summary"):
    # One read-only snapshot for all source queries. No schema migrations,
    # no reliance on potentially stale STFiles/SHOT_LineSummary metadata.
    with closing(sqlite3.connect(Path(db_path).resolve().as_uri()+"?mode=ro",uri=True)) as c:
        c.row_factory=sqlite3.Row;c.execute("BEGIN");r=Reader(c)
        rp=r.rows("RPPreplot",["Point"],"WHERE Line=?",(int(line),)) if r.has("RPPreplot","Line","Point") else []
        planned={integer(v["Point"]) for v in rp};planned.discard(None)
        d1,r0,verified,receiver=receiver_window(df,planned)
        lines,plans,scope,scope_ok,scope_issues=template_scope(r,int(line))
        sol=r.by_values("SLSolution",SOL_FIELDS,"Line",lines)
        ids=[integer(v["ID"]) for v in sol if integer(v["ID"]) is not None]
        config=r.rows("project_geometry",["production_code"])
        prod=txt(config[0]["production_code"]).upper() if config else ""
        # Fire codes normally single letters; remove separators, do not count blanks.
        prod="".join(ch for ch in prod if ch.isalnum())
        sps=sps_stats(r,ids,prod)
        st=st_stats(r,lines,prod)
        fleet={integer(v["id"]):txt(v["vessel_name"]) for v in r.rows("project_fleet",["id","vessel_name"]) if integer(v["id"]) is not None}
        assignments=[v for v in r.rows("sequence_vessel_assignment",["seq_first","seq_last","vessel_id","purpose_id","is_active"]) if integer(v["is_active"])!=0]
        by_sol=defaultdict(list);by_st=defaultdict(list)
        for z in sol:by_sol[(integer(z["Line"]),txt(z["SailLine"]))].append(z)
        for z in st:by_st[(integer(z["line"]),txt(z["code"]))].append(z)
        # Pair by exact full sail-line code and numerical Line, never by a substring
        # or an assumed mask; multiple conflicting records stay separate.
        pairs_by_line=defaultdict(list)
        for k in set(by_sol)|set(by_st):
            a,b=by_sol[k],by_st[k]
            if len(a)==1 and len(b)==1 and k[1] and (integer(a[0]["Seq"]) is None or integer(b[0]["seq"]) is None or integer(a[0]["Seq"])==integer(b[0]["seq"])) and (not txt(a[0]["Attempt"]) or not txt(b[0]["attempt"]) or txt(a[0]["Attempt"])==txt(b[0]["attempt"])):
                pairs_by_line[k[0]].append((k[1],a[0],b[0],False))
            else:
                ambiguous=not k[1] or len(a)>1 or len(b)>1 or (bool(a) and bool(b))
                pairs_by_line[k[0]].extend((k[1],z,{},ambiguous) for z in a)
                pairs_by_line[k[0]].extend((k[1],{},z,ambiguous) for z in b)
        rows=[];states=Counter();with_records=set();confirmed_prod=set();within_prod=set();cache={};count_mismatch=0
        for k in lines:
            pairs=pairs_by_line.get(k,[])
            if not pairs:
                p,note=preplot_count(r,plans[k],{},cache)
                rows.append([k,NA,NA,NA,NA,NA,show(p),NA,NA,NA,NA,"NO DATA","No acquired sail-line record"+("; "+note if note else "")])
                continue
            for code,ss,tt,ambiguous in sorted(pairs,key=lambda v:(integer(v[1].get("Seq") if v[1] else v[2].get("seq")) or 0,v[0],txt(v[1].get("Attempt") if v[1] else v[2].get("attempt")))):
                sr=sps.get(integer(ss.get("ID")),{})
                # Actual ST and raw SPS bounds validate the interval at recorded
                # shot resolution. Use summary bounds only as fallback/evidence.
                sl0,sl1=pair_times(ss.get("Start_Time"),ss.get("End_Time"))
                summary_count=[integer(ss.get(f)) for f in ("ProductionCount","NonProductionCount","KillCount")]
                summary_present=any(v is not None and v>0 for v in summary_count)
                has_st=bool(tt.get("n"));has_sps=bool(sr.get("n"))
                has_evidence=has_st or has_sps or summary_present
                if has_evidence:with_records.add(k)
                lo_candidates=[];hi_candidates=[];tags=[];details=[];complete=True
                if has_st:
                    lo_candidates.append(tt.get("lo"));hi_candidates.append(tt.get("hi"));tags.append("ST")
                    if tt["valid"]!=tt["n"] or tt.get("lo") is None or tt.get("hi") is None:complete=False;details.append(f"ST timestamps {tt['valid']}/{tt['n']}")
                if has_sps:
                    lo_candidates.append(sr.get("lo"));hi_candidates.append(sr.get("hi"));tags.append("SPS")
                    if sr["valid"]!=sr["n"] or sr.get("lo") is None or sr.get("hi") is None:complete=False;details.append(f"SPS timestamps {sr['valid']}/{sr['n']}")
                elif summary_present or sl0 is not None or sl1 is not None:
                    lo_candidates.append(sl0);hi_candidates.append(sl1);tags.append("SLSolution summary")
                    # Summary without raw shot data cannot verify every recorded shot.
                    complete=False;details.append("SPS raw points not available")
                # Compare raw SPS bounds with its summary; use the actual data
                # rather than stale summary dates where available.
                if has_sps and sl0 is not None and sl1 is not None and sr.get("lo") is not None and sr.get("hi") is not None and (sl0!=sr["lo"] or sl1!=sr["hi"]):
                    details.append("SLSolution times differ from raw SPS; raw times used")
                lo=min((x for x in lo_candidates if x is not None),default=None)
                hi=max((x for x in hi_candidates if x is not None),default=None)
                if lo is not None and hi is not None and hi<lo:complete=False
                if ambiguous:complete=False;details.append("Ambiguous sail-line identity; separate rows")
                if tt.get("vessels",0)>1:details.append("Mixed ST vessel names")
                p,note=preplot_count(r,plans[k],ss,cache)
                if note:details.append(note)
                vessel,purpose,purpose_id=purpose_for(ss,tt,fleet,assignments)
                summary_prod=integer(ss.get("ProductionCount"));raw_prod=integer(sr.get("production"))
                spsprod=raw_prod if raw_prod is not None else summary_prod
                if raw_prod is not None and summary_prod is not None and raw_prod!=summary_prod:details.append("SLSolution production count differs from raw SPS; raw count used")
                stprod=integer(tt.get("production"))
                if stprod is not None and spsprod is not None and stprod!=spsprod:
                    count_mismatch+=1;details.append("ST/SPS production counts differ")
                if has_st and has_sps and tt.get("stations") is not None and sr.get("points") is not None and tt.get("stations")!=sr.get("points"):
                    details.append("ST/SPS unique station counts differ")
                if has_evidence and purpose_id in (1,4) and any(v is not None and v>0 for v in (spsprod,stprod)):confirmed_prod.add(k)
                if not has_evidence:state,reason="NO DATA","No recorded shot evidence"
                else:state,reason=classify(lo,hi,complete,d1,r0,verified)
                if has_evidence:states[state]+=1
                if state=="PASS" and k in confirmed_prod and purpose_id in (1,4) and any(v is not None and v>0 for v in (spsprod,stprod)):within_prod.add(k)
                seq=ss.get("Seq") if ss else tt.get("seq")
                att=ss.get("Attempt") if ss else tt.get("attempt")
                rows.append([k,code or NA,f"{show(seq)} / {show(att)}",vessel+" / "+purpose,
                             stamp(lo),stamp(hi),show(p),show(tt.get("n")),show(tt.get("stations")),show(sr.get("points")),
                             f"{show(stprod)} / {show(spsprod)}",state,
                             (" + ".join(tags) or "No raw source data")+": "+reason+("; "+"; ".join(details) if details else "")])
        missing=set(lines)-with_records
        all_inside=scope_ok and verified and bool(lines) and not missing and not states["FAIL"] and not states["NOT EVALUATED"] and not states["NO DATA"] 
        all_prod=scope_ok and bool(lines) and set(lines)<=within_prod
        summary=[
            ["Required source lines resolved",len(lines) if scope_ok else f"{len(lines)} provisional / unresolved"],
            ["Source lines with recorded evidence",len(with_records)],
            ["Without recorded evidence",len(missing)],
            ["Production / infill lines with positive production-shot count",len(confirmed_prod)],
            ["Production / infill lines with verified in-window production sail line",len(within_prod)],
            ["Acquired sail-line records: in window",states["PASS"]],
            ["Acquired sail-line records: outside window",states["FAIL"]],
            ["Acquired sail-line records: not evaluated",states["NOT EVALUATED"]+states["NO DATA"]],
            ["ST/SPS production count discrepancies",count_mismatch],
            ["All associated acquisition timing","PASS" if all_inside else ("FAIL" if states["FAIL"] else "NOT EVALUATED")],
            ["Every required line has verified production timing","PASS" if all_prod and all_inside else ("FAIL" if states["FAIL"] else "NOT EVALUATED")],
        ]
        if scope_issues:summary.append(["Association validation","; ".join(dict.fromkeys(scope_issues))])
        notes=[
            "Receiver timing uses DSR deployment and recovery timestamps (UTC) as event proxies. The common seabed window is last deployment to first recovery; every planned station must have a consistent record before full timing is confirmed.",
            "Acquisition bounds use actual raw ST and SPS timestamps when present (earliest to latest across both), including non-production shots. Missing/conflicting dates cannot pass; a known out-of-window shot is a failure. SLSolution summary-only records are not independently verified. ST time uses year/DOY/time fields; absent fractional seconds are treated as second precision.",
            "Preplot shots = SLPreplot.Points for the full base source line (or unique SPPreplot points if missing); repeated attempts repeat this denominator, not additive. ST rows = actual SHOT_TABLE rows; ST points and SPS points are distinct nav_station / Point respectively. Production = distinct ST / SPS points under configured production codes (SLSolution.ProductionCount only when raw SPS fire-code counting is unavailable). Counts are not proof of point-by-point preplot completion.",
            "Required source lines follow Project Template and active source-line groups; unresolved endpoints or LNum mismatches prevent overall confirmation. Purpose is read from SLSolution or matching vessel/sequence assignment, not decoded from the sail-line name.",
        ]
        if not r.has("SHOT_TABLE","nav_line","nav_line_code"):notes.append("Shot Table unavailable; raw SPS evidence may still be evaluated.")
        if not r.has("SPSolution","SailLine_FK"):notes.append("Raw SPS table unavailable; Shot Table evidence may still be evaluated.")
        if not prod:notes.append("No configured production fire codes; ST production-shot counts not evaluated.")
        return dict(title=title,orientation="landscape",notes=notes,
            tables=[
                dict(title="Receiver deployment / recovery window (UTC)",headers=["Metric","Value"],rows=receiver),
                dict(title="Source acquisition timing summary",headers=["Metric","Value"],rows=summary),
                dict(title="Required source lines — Project Template",headers=["First SL","Last SL","LNum","Tier","Resolved lines","Association"],rows=scope),
                dict(title="Sail-line acquisition details (UTC)",headers=["SL","Sail line","Seq / attempt","Vessel / purpose","Start UTC","End UTC","Preplot shots","ST rows","ST points","SPS points","Prod. ST / SPS","Timing","Evidence / remarks"],rows=rows),
            ])
