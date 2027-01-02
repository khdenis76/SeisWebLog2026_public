"""Read-only source SPS export; independently testable without Django."""
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation
from pathlib import Path
from statistics import median
import io
import json
import math
import re
import sqlite3
import tempfile
import zipfile

class ExportError(ValueError):
    pass

def connect(db):
    c = sqlite3.connect(Path(db).resolve().as_uri() + "?mode=ro", uri=True, timeout=60)
    c.row_factory = sqlite3.Row
    return c

def stamp(row):
    raw = str(row["TimeStamp"] or "").strip()
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        for fmt in ("%d/%m/%Y %H:%M:%S.%f", "%d/%m/%Y %H:%M:%S"):
            try:
                dt = datetime.strptime(raw, fmt)
                break
            except ValueError:
                continue
        else:
            raise ExportError(f"Invalid shot UTC timestamp for {row['SailLine']} SP {row['Point']}: {raw!r}")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    dt=dt.astimezone(timezone.utc)
    if not dt.microsecond and row["Microsecond"] not in (None,"",0,"0"):
        try:
            us=int(row["Microsecond"])
            if not 0<=us<=999999: raise ValueError
            dt=dt.replace(microsecond=us)
        except (ValueError,TypeError):
            raise ExportError(f"Invalid microseconds at {row['SailLine']} SP {row['Point']}.")
    return dt

def number(v, width, decimals, label, *, low=None, high=None, zeros=False):
    try:
        d = Decimal(str(v))
        if not d.is_finite():
            raise InvalidOperation
        if low is not None and d < Decimal(str(low)) or high is not None and d > Decimal(str(high)):
            raise InvalidOperation
        if decimals == 0 and d != d.to_integral_value():
            raise InvalidOperation
        q = d.quantize(Decimal(1).scaleb(-decimals), rounding=ROUND_HALF_UP)
        if q == 0:
            q = abs(q)
        s = f"{q:.{decimals}f}"
    except (InvalidOperation, ValueError, TypeError):
        raise ExportError(f"{label}: {v!r} is invalid or out of range.") from None
    if len(s) > width:
        raise ExportError(f"{label}: {v!r} does not fit {width} SPS columns.")
    return s.zfill(width) if zeros else s.rjust(width)

def finite(v, label):
    try:
        result = float(v)
        if math.isfinite(result):
            return result
    except (TypeError, ValueError):
        pass
    raise ExportError(f"Invalid {label}: {v!r}")

def fire(row):
    code = str(row["PointCode"] or "").strip().upper()
    if not re.fullmatch(r"[A-Z][0-9A-Z]", code):
        raise ExportError(f"Invalid point code {code!r} at {row['SailLine']} SP {row['Point']}.")
    stored = str(row["FireCode"] or "").strip().upper()
    if stored and stored != code[0]:
        raise ExportError(f"Fire code disagrees with PointCode at {row['SailLine']} SP {row['Point']}.")
    return code

def array_id(row):
    code = fire(row)
    if code[-1] not in "123":
        raise ExportError(f"Array code must be 1, 2 or 3 for triple-source conversion: {code}.")
    stored = row["ArrayCode"]
    if stored not in (None, "", 0, "0") and int(stored) != int(code[-1]):
        raise ExportError(f"ArrayCode disagrees with PointCode at {row['SailLine']} SP {row['Point']}.")
    return int(code[-1])

def direction_and_offsets(rows):
    """Fit a common low-to-high SP vector within arrays, then project onto its right normal."""
    groups = defaultdict(list)
    for row in rows:
        a = array_id(row)
        groups[a].append((finite(row["Point"], "shot point"), finite(row["Easting"], "easting"), finite(row["Northing"], "northing")))
    if set(groups) != {1, 2, 3} or min(map(len, groups.values())) < 3:
        raise ExportError("Need at least three shots for each of the three arrays to confirm geometry.")
    sxx = sx = sy = 0.0
    for g in groups.values():
        means = [sum(v[i] for v in g)/len(g) for i in range(3)]
        for p,e,n in g:
            dp=p-means[0]; sxx+=dp*dp; sx+=dp*(e-means[1]); sy+=dp*(n-means[2])
    length = math.hypot(sx,sy)
    if not sxx or length/sxx < .01:
        raise ExportError("Cannot determine increasing-SP bearing from source coordinates.")
    e,n=sx/length,sy/length
    right=(n,-e)
    off={a:median(x*right[0]+y*right[1] for p,x,y in g) for a,g in groups.items()}
    offset={a:off[a]-off[2] for a in off}
    ordered=sorted(rows,key=lambda r:(stamp(r),r["ID"]))
    k=max(1,len(ordered)//10)
    diff=median(float(r["Point"]) for r in ordered[-k:])-median(float(r["Point"]) for r in ordered[:k])
    if not diff:
        raise ExportError("Cannot determine acquisition direction from UTC timestamps.")
    sign=1 if diff>0 else -1
    # A1 is on right of travel and A3 on left for the supplied vessels.
    if offset[1]*sign <= 1 or offset[3]*sign >= -1:
        raise ExportError("A1/A3 geometry contradicts shooting direction; check source array IDs and timestamps.")
    return sign, right, offset

def preplot_data(c, tier):
    return [dict(r) for r in c.execute("SELECT Line, StartX, StartY, EndX, EndY FROM SLPreplot WHERE COALESCE(Tier,1)=? AND Line IS NOT NULL ORDER BY Line",(tier,))]

def nominal_increment(pp):
    ls=sorted({int(r["Line"]) for r in pp})
    gaps=[b-a for a,b in zip(ls,ls[1:]) if b>a]
    if not gaps:
        raise ExportError("Need at least two preplot sail lines to infer increment; enter it manually.")
    counts=Counter(gaps)
    common,n=counts.most_common(1)[0]
    if sum(v==n for v in counts.values())>1 or any(g%common for g in gaps):
        raise ExportError("Preplot has ambiguous sail-line spacing; enter the nominal increment manually.")
    return common

def increasing_side(pp,right):
    by_line={}
    for r in pp:
        try:
            e=(finite(r["StartX"],"preplot E")+finite(r["EndX"],"preplot E"))/2
            n=(finite(r["StartY"],"preplot N")+finite(r["EndY"],"preplot N"))/2
            if e==0 and n==0: continue
            by_line[int(r["Line"])]=e*right[0]+n*right[1]
        except ExportError: continue
    values=sorted(by_line.items())
    slopes=[(b[1]-a[1])/(b[0]-a[0]) for a,b in zip(values,values[1:])]
    if not slopes:
        raise ExportError("Cannot establish increasing line-number direction from preplot; choose right or left manually.")
    s=median(slopes)
    if abs(s)<.1 or any(x*s<=0 for x in slopes):
        raise ExportError("Preplot does not have a consistent crossline numbering direction; choose manually after QC.")
    return 1 if s>0 else -1

def line_name(row, mapped, version, legacy):
    if mapped is not None:
        return str(mapped)
    if version=="1" or legacy:
        return str(row["SailLine"]).strip()
    return str(row["Line"])

def static_field(value):
    # Read the stored correction imported from the file. SPS reserves four
    # characters: an absent or exactly zero value is exported as four spaces.
    if value is None or str(value).strip() == "":
        return " " * 4
    try:
        if Decimal(str(value)) == 0:
            return " " * 4
    except (TypeError, ValueError, InvalidOperation):
        pass  # Let the normal range/format validator report any invalid value.
    return number(value,4,0,"Static correction",low=-999,high=999)

def record(row, name, version, dt, depth, elevation, micros, legacy, day_mode="calendar", start_year=None):
    code=fire(row)
    point=row["Point"]
    if version=="1":
        if not name or len(name)>16 or not name.isascii():
            raise ExportError("SPS 1.0 line identifier must contain 1–16 ASCII characters.")
        first="S"+name.ljust(16)+number(point,8,0,"Shot point")+number(row["PointIdx"],1,0,"Point index",low=1,high=9)+code
        # Legacy sample uses integer water depth when no decimal can fit.
        if depth<0: raise ExportError("Water depth cannot be negative.")
        wd=number(depth,4,1,"Water depth",low=0,high=99.9) if depth<=99.9 else number(Decimal(str(depth)).quantize(Decimal("1"),rounding=ROUND_HALF_UP),4,0,"Water depth",low=0,high=9999)
    else:
        if legacy:
            if len(name)>10 or not re.fullmatch(r"[0-9]+",name):
                raise ExportError("Extended SPS 2.1 legacy line identifier must be up to 10 digits.")
            lname=name.rjust(10)
        else:
            lname=number(name,10,2,"Line name",low=-999999.99,high=9999999.99)
        first="S"+lname+number(point,10,2,"Shot point",low=-999999.99,high=9999999.99)+"  "+number(row["PointIdx"],1,0,"Point index",low=1,high=9)+code
        wd=number(depth,6,1,"Water depth",low=0,high=9999.9)
    pd=finite(row["PointDepth"],"gun depth")
    pd_field=number(pd,4,1,"Gun depth",low=0,high=99.9) if pd<=99.9 else number(Decimal(str(pd)).quantize(Decimal("1"),rounding=ROUND_HALF_UP),4,0,"Gun depth (project integer extension)",low=0,high=9999)
    static=static_field(row["Static"])
    uphole=" "*2 if row["Uphole"] is None or row["Uphole"]==0 else number(row["Uphole"],2,0,"Uphole",low=0,high=99)
    day=int(dt.strftime("%j")) if day_mode=="calendar" else (dt.date()-datetime(int(start_year),1,1).date()).days+1
    tag=number(day,3,0,"Day of year",low=1,high=999,zeros=True)+dt.strftime("%H%M%S")
    output=(first+static+pd_field+number(row["Datum"] or 0,4,0,"Datum",low=-999,high=9999)+uphole+wd+
            number(row["Easting"],9,1,"Easting")+number(row["Northing"],10,1,"Northing")+
            number(elevation,6,1,"Elevation",low=-999.9,high=9999.9)+tag)
    if len(output)!=80: raise ExportError("Internal record width error.")
    if micros:
        output+=f".{dt.microsecond:06d}"
    return output

def safe_filename(v,label):
    v=str(v)
    if len(v)>100 or not re.fullmatch(r"[A-Za-z0-9_.-]*",v) or ".." in v or (v and v.startswith("." ) and label=="Prefix"):
        raise ExportError(f"{label} may contain only letters, digits, period, hyphen and underscore; no paths.")
    return v

def header_lines(template, version, dates, tide_mode, micros, legacy, project_name, vessels, day_mode="calendar", start_year=None):
    # Project-specific header is required; never reuse receiver header or stale record-layout comments.
    if not template.strip():
        raise ExportError("Provide a dedicated Source SPS header template (or turn off header export).")
    if len(template)>120000: raise ExportError("Source header template is too large.")
    src=[l.rstrip() for l in template.splitlines() if l.strip()]
    if any(not l.startswith("H") or not l.isascii() or len(l)>80 for l in src):
        raise ExportError("Header lines must start with H, be ASCII, and have at most 80 columns.")
    static=[]
    # Dynamic fields are regenerated from the actual exported points.
    for l in src:
        if re.match(r"^H(?:00 |01 |02 |021|990|991)",l): continue
        static.append(l)
    def h(code,label,value):
        out=code+label.ljust(32-len(code))+str(value)
        if len(out)>80: raise ExportError("Dynamic header field is longer than 80 columns.")
        return out
    version_text="SPS001,01.10.90(Shell EP 90-2935);" if version=="1" else "SPS REV 2.1, JANUARY 2006;"
    begin,end=min(dates),max(dates)
    now=datetime.now(timezone.utc)
    project_name=str(project_name).encode("ascii","replace").decode()[:46]
    res=[h("H00 ","SPS format version num.",version_text),h("H01 ","Description of survey area",project_name+";"),
           h("H02 ","Date of survey",f"{begin:%d.%m.%Y},{end:%d.%m.%Y};"),
           h("H021","Post-plot date of issue",f"{now:%d.%m.%Y %H:%M:%S} UTC;")]
    res.extend(static)
    for v in sorted(vessels):
        res.append(("H26 Exported source vessel: "+str(v)).encode("ascii","replace").decode()[:80])
    res.extend(["H26 Source coordinate location: centre of source.",
                "H26 Gun depth: from sea surface; units metres.",
                ("H26 Time basis: UTC; day of year resets on 1 January." if day_mode=="calendar" else f"H26 Time basis: UTC; continuous day numbering from 1 Jan {start_year}.")])
    if tide_mode=="raw":
        res.append("H26 Water depth reduced to MSL using project tide predictions.")
        res.append("H26 Surface elevation field holds the signed predicted MSL tide.")
    elif tide_mode=="level":
        res.append("H26 Water depth unchanged; signed predicted MSL tide in elevation.")
    else:
        res.append("H26 Water depth and surface elevation exported unchanged.")
    if micros: res.append("H26 Nonstandard extension: decimal UTC seconds in columns 81-87.")
    if legacy: res.append("H26 Nonstandard SPS 2.1 line identifier: integer characters 2-11.")
    if version=="1": res.append("H26 Legacy water depth: decimal <=99.9 m; integer above 99.9 m.")
    res.append("H26 SOURCE POINT RECORD LAYOUT (1-based inclusive columns):")
    if version=="1":
        res.append("H26 Line 2-17; Point 18-25; Index 26; Code 27-28; Static 29-32")
        res.append("H26 Gun depth 33-36; Datum 37-40; Uphole 41-42; Water 43-46")
    else:
        res.append("H26 Line 2-11; Point 12-21; Index 24; Code 25-26; Static 27-30")
        res.append("H26 Gun depth 31-34; Datum 35-38; Uphole 39-40; Water 41-46")
    res.append("H26 E 47-55; N 56-65; Elevation 66-71; JDay 72-74; UTC 75-80")
    res.append(h("H990","Export date",f"{now:%d.%m.%Y};"))
    res.append(h("H991","Export UTC time",f"{now:%H:%M:%S};"))
    return [l.ljust(80) for l in res]

def options(db):
    with closing(connect(db)) as c:
        lines=[dict(r) for r in c.execute("SELECT SailLine, Line, Seq, Attempt, Tier FROM SLSolution ORDER BY Line,Seq,Attempt")]
        codes=[r[0] for r in c.execute("SELECT DISTINCT UPPER(FireCode) FROM SPSolution WHERE FireCode IS NOT NULL AND TRIM(FireCode)<>'' ORDER BY 1")]
        g=c.execute("SELECT production_code,non_production_code,kill_code FROM project_geometry LIMIT 1").fetchone()
        return {"lines":lines,"codes":codes,"production":g[0] if g else "AP","nonproduction":g[1] if g else "LRMXTK","kill":g[2] if g else "K"}

def export(db, cfg, project_name="", tide_provider=None):
    version=cfg["version"]; output_mode=cfg["output"]; mode=cfg["line_mode"]
    tide_mode=cfg.get("tide_mode","none")
    day_mode=cfg.get("day_mode","calendar")
    start_year=cfg.get("start_year","")
    if day_mode not in ("calendar","continuous") or day_mode=="continuous" and (not str(start_year).isdigit() or not 1900<=int(start_year)<=2200):
        raise ExportError("Continuous day numbering requires a survey start year (1900–2200).")
    micros=bool(cfg.get("micros")); legacy=bool(cfg.get("legacy")) and version=="2" and mode=="sail"
    if version not in ("1","2") or output_mode not in ("single","combined") or mode not in ("sail","source") or tide_mode not in ("none","raw","level"):
        raise ExportError("Invalid export options.")
    if tide_mode=="raw" and not cfg.get("confirm"):
        raise ExportError("Confirm that input water depths are uncorrected raw depths to avoid double reduction.")
    selected=cfg.get("selected",[])
    scope=cfg.get("scope")
    if scope not in ("selected","all") or scope=="selected" and not selected: raise ExportError("Select at least one sail line, or choose all sail lines.")
    codes=set(cfg.get("codes",[]))
    if not codes or any(not re.fullmatch(r"[A-Z]",x) for x in codes): raise ExportError("Select valid fire codes.")
    prefix=safe_filename(cfg.get("prefix",""),"Prefix"); suffix=safe_filename(cfg.get("suffix",".S01"),"Suffix")
    if not suffix: raise ExportError("Enter a file suffix, e.g. .HR.S01.")
    combined=safe_filename(cfg.get("combined_name","ALL"),"Combined name")
    if not combined: raise ExportError("Enter a combined filename label.")
    files=defaultdict(list); dates=defaultdict(list); vessels=defaultdict(set); stats=[]; seen=defaultdict(set)
    with closing(connect(db)) as c:
        c.execute("BEGIN")
        q="""SELECT s.*, COALESCE(f.vessel_name,'') AS vessel_name FROM SPSolution s LEFT JOIN project_fleet f ON f.id=s.Vessel_FK ORDER BY s.SailLine,s.TimeStamp,s.ID"""
        tier_cache={}
        import itertools
        for sail,group in itertools.groupby(c.execute(q),key=lambda r:str(r["SailLine"])):
            if scope=="selected" and sail not in selected: continue
            full=list(group)
            if not full: continue
            rows=[r for r in full if fire(r)[0] in codes]
            if not rows: continue
            line=int(full[0]["Line"]); tier=int(full[0]["Tier"] or 1)
            if any(int(r["Line"])!=line or int(r["Tier"] or 1)!=tier for r in full): raise ExportError(f"Sail line {sail} contains inconsistent line/tier data.")
            mapping=None; offsets=None; inc=None; sign=None
            if mode=="source":
                if tier not in tier_cache: tier_cache[tier]=preplot_data(c,tier)
                pp=tier_cache[tier]
                inc=int(cfg.get("increment") or nominal_increment(pp))
                if inc<=0 or inc%3: raise ExportError(f"Sail-line increment {inc} must be positive and divisible by three.")
                sign,right,offsets=direction_and_offsets(full)
                side=cfg.get("side","auto")
                side_sign=increasing_side(pp,right) if side=="auto" else 1 if side=="right" else -1 if side=="left" else None
                if side_sign is None: raise ExportError("Invalid line-number direction.")
                delta=inc//3
                mapping={a:line+(2-a)*delta*sign*side_sign for a in (1,2,3)}
                if min(mapping.values())<0: raise ExportError("Converted line number is negative.")
            dts=[stamp(r) for r in rows]
            if tide_mode!="none":
                if tide_provider is None:
                    from rov.tides import TideStore
                    import pandas as pd
                    levels,_=TideStore(db).interpolate(pd.Series(dts))
                else:
                    levels=tide_provider(dts)
                if len(levels)!=len(rows): raise ExportError("Tide prediction did not cover all shots.")
                levels=list(levels)
            else: levels=[None]*len(rows)
            fkey=sail if output_mode=="single" else combined
            safe_filename(fkey,"Sail line identifier")
            for r,dt,tide in zip(rows,dts,levels):
                pd=finite(r["WaterDepth"],"water depth")
                el=finite(r["Elevation"],"surface elevation")
                if tide is not None:
                    tide=finite(tide,"predicted MSL tide")
                    if tide_mode=="raw": pd-=tide
                    el=tide
                name=line_name(r,mapping[array_id(r)] if mapping else None,version,legacy)
                key=(name,int(r["Point"]),int(r["PointIdx"]))
                if key in seen[fkey]:
                    raise ExportError(f"Duplicate SPS line/point/index {key} in {fkey}: export attempts separately or choose distinct sequences.")
                seen[fkey].add(key)
                files[fkey].append(record(r,name,version,dt,pd,el,micros,legacy,day_mode,start_year))
                dates[fkey].append(dt)
                if r["vessel_name"]: vessels[fkey].add(r["vessel_name"])
            stats.append({"sail":sail,"rows":len(rows),"increment":inc,"direction":"increasing" if sign==1 else "decreasing" if sign==-1 else None,"mapping":mapping,"offsets":offsets})
    if not files: raise ExportError("No SPS records match the selected lines and fire codes.")
    # Return a complete validated export; no partial output on failure.
    result={}
    for k,records in files.items():
        filename=prefix+k+suffix
        if len(filename)>180 or filename.lower() in (n.lower() for n in result): raise ExportError("Output filename collision or excessive length.")
        header=header_lines(cfg.get("header_text",""),version,dates[k],tide_mode,micros,legacy,project_name,vessels[k],day_mode,start_year) if cfg.get("header") else []
        result[filename]=("\r\n".join(header+records)+"\r\n").encode("ascii")
    return result,stats
