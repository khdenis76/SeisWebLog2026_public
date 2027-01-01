"""Survey Manager battery estimates for SeisWebLog (read-only DSR snapshot)."""
from __future__ import annotations

from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
import math
from fnmatch import fnmatchcase
import re
import sqlite3

UTC = timezone.utc
TYPES = ("ZXPLR", "MASS", "Z700", "OBX2-125")
RISKS = ("Expired", "Critical", "Warning", "Normal", "Unknown")
COLORS = dict(zip(RISKS, ("#9c2857", "#d94c42", "#e9a026", "#16836c", "#8493a4")))
MARKERS = dict(zip((*TYPES, "Unknown"), ("circle", "square", "triangle", "diamond", "x")))
MPL_MARKERS = dict(zip((*TYPES, "Unknown"), ("o", "s", "^", "D", "x")))
CUSTOM_MARKERS=("hex","cross","inverted_triangle","star","circle","square","diamond","triangle")
MARKER_MPL={"circle":"o","square":"s","triangle":"^","diamond":"D","x":"x","hex":"h","cross":"P","inverted_triangle":"v","star":"*"}
DEFAULTS = dict(caps={"ZXPLR": 135, "MASS": 130, "Z700": 60, "OBX2-125": 125},
                ranges={"ZXPLR": "290000001-297080001", "Z700": "268620004", "OBX2-125": "20125"},
                mass_buffer=0, obx_buffer=0, critical=5, warning=15, legacy_zxplr=True, models=[])
FIELDS = ("Line", "Station", "Node", "RemoteUnit", "AUQRCode", "Status",
          "StartTimeEpoch", "StartTimeUTC", "DeployTimeEpoch", "DeployTimeUTC",
          "PickupTimeEpoch", "PickupTimeUTC", "PickedUp", "ActualX", "ActualY",
          "TimeStamp", "TimeStamp1")
REQUIRED = {"Line", "Station", "RemoteUnit", "AUQRCode", "Status", "StartTimeEpoch",
            "StartTimeUTC", "DeployTimeUTC", "ActualX", "ActualY"}

class ReportError(ValueError):
    pass

def clean(v):
    s = str(v).strip() if v is not None else ""
    return "" if s.lower() in ("", "nan", "none", "null", "nat", "-1", "n/a") else s

def number(v):
    try:
        x = float(clean(v).replace(",", "."))
        return x if math.isfinite(x) else None
    except (ValueError, TypeError):
        return None

def ident(v):
    s = clean(v)
    return s[:-3] if re.fullmatch(r"\d+\.00", s) else s[:-2] if re.fullmatch(r"\d+\.0", s) else s

def fmt(t):
    return t.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S UTC") if t else ""

def parse_epoch(v):
    x = number(v)
    if x is None or x <= 0:
        return None
    try:
        if x > 1e17: x /= 1e9
        elif x > 1e14: x /= 1e6
        elif x > 1e11: x /= 1e3
        dt = datetime.fromtimestamp(x, UTC)
        return dt if 2000 <= dt.year <= 2200 else None
    except (ValueError, OSError, OverflowError):
        return None

def parse_time(v):
    s = clean(v)
    if not s or s == "0": return None
    try:
        d = datetime.fromisoformat(s.replace(" UTC", "+00:00").replace("Z", "+00:00"))
        d = d.replace(tzinfo=UTC) if d.tzinfo is None else d.astimezone(UTC)
        return d if 2000 <= d.year <= 2200 else None
    except ValueError:
        pass
    s = re.sub(r"\s*UTC$", "", s)
    for date in ("%m/%d/%Y", "%d/%m/%Y", "%Y/%m/%d", "%d.%m.%Y", "%m/%d/%y", "%d/%m/%y"):
        for time in (" %H:%M:%S.%f", " %H:%M:%S", " %I:%M:%S %p", " %H:%M"):
            try:
                d = datetime.strptime(s, date + time).replace(tzinfo=UTC)
                if 2000 <= d.year <= 2200: return d
            except ValueError:
                continue
    return None

def parse_ranges(s):
    if not isinstance(s, str) or len(s) > 220:
        raise ReportError("Invalid part-number range.")
    out = []
    for part in re.split(r"[,;]", s):
        part = part.strip()
        if not part: continue
        match = re.fullmatch(r"(\d{1,12})(?:\s*-\s*(\d{1,12}))?", part)
        if not match: raise ReportError(f"Invalid part-number range: {part}")
        a, b = int(match[1]), int(match[2] or match[1])
        if a > b: raise ReportError("Part-number range must be ascending.")
        out.append((a,b))
    return out

def config(payload=None):
    if payload is None: payload = {}
    if not isinstance(payload, dict): raise ReportError("Invalid report configuration.")
    caps, ranges = payload.get("caps", {}), payload.get("ranges", {})
    if not isinstance(caps, dict) or not isinstance(ranges, dict): raise ReportError("Invalid caps or ranges.")
    def integer(v, name, low, high):
        if isinstance(v, bool) or not re.fullmatch(r"-?\d+",str(v)):
            raise ReportError(f"{name} must be a whole number.")
        v = int(v)
        if not low <= v <= high: raise ReportError(f"{name} must be between {low} and {high}.")
        return v
    c = {
        "caps": {t:integer(caps.get(t,DEFAULTS["caps"][t]),t,1,365) for t in TYPES},
        "ranges": {t:ranges.get(t,DEFAULTS["ranges"][t]) for t in DEFAULTS["ranges"]},
        "mass_buffer":integer(payload.get("mass_buffer",0),"MASS buffer",-30,30),
        "obx_buffer":integer(payload.get("obx_buffer",0),"OBX2 buffer",-30,0),
        "critical":integer(payload.get("critical",5),"Critical threshold",1,90),
        "warning":integer(payload.get("warning",15),"Warning threshold",2,120),
        "legacy_zxplr":payload.get("legacy_zxplr", True),
        "models":[],
    }
    if c["critical"] >= c["warning"]: raise ReportError("Warning threshold must exceed the critical threshold.")
    if type(c["legacy_zxplr"]) is not bool: raise ReportError("Invalid ZXPLR fallback setting.")
    parsed={k:parse_ranges(v) for k,v in c["ranges"].items()}
    for i,(typ,rr) in enumerate(parsed.items()):
        for other,rr2 in list(parsed.items())[i+1:]:
            if any(a<=d and c0<=b for a,b in rr for c0,d in rr2):
                raise ReportError(f"Part-number ranges overlap: {typ} and {other}.")
    raw=payload.get("models",[])
    if not isinstance(raw,list) or len(raw)>8: raise ReportError("Define up to 8 additional node models.")
    names={t.casefold() for t in (*TYPES,"All","Unknown")}
    for i,model in enumerate(raw,1):
        if not isinstance(model,dict): raise ReportError(f"Invalid model rule #{i}.")
        name=str(model.get("name","")).strip()
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 _.-]{0,23}",name) or name.casefold() in names:
            raise ReportError(f"Model #{i}: use a unique name of 1–24 characters.")
        names.add(name.casefold())
        masks={}
        for key in ("part_mask","remote_mask","au_mask"):
            mask=model.get(key,"")
            if not isinstance(mask,str) or len(mask)>160 or (mask.strip() and not re.fullmatch(r"[A-Za-z0-9#?*/_.:; -]+",mask)):
                raise ReportError(f"{name}: invalid {key}.")
            masks[key]=";".join(x.strip().upper() for x in mask.split(";") if x.strip())
        if not any(masks.values()): raise ReportError(f"{name}: enter at least one identifying mask.")
        marker=model.get("marker","hex")
        if marker not in CUSTOM_MARKERS: raise ReportError(f"{name}: unsupported marker.")
        mode=model.get("start_mode","deploy_fallback")
        if mode not in ("start_only","deploy_fallback"): raise ReportError(f"{name}: select a start-time policy.")
        cap=integer(model.get("cap",130),f"{name} cap",1,365)
        buf=integer(model.get("buffer",0),f"{name} buffer",-30,30)
        if mode=="start_only" and buf: raise ReportError(f"{name}: set buffer to 0 for start-only policy.")
        c["models"].append(dict(name=name,cap=cap,buffer=buf,start_mode=mode,marker=marker,**masks))
        c["caps"][name]=cap
    return c

def model_types(report):
    return (*TYPES,*(m["name"] for m in report["config"].get("models",[])))

def marker_for(kind,c):
    return next((m["marker"] for m in c.get("models",[]) if m["name"]==kind),MARKERS.get(kind,"x"))

def mask_match(mask,values):
    if not mask: return True
    return any(fnmatchcase(v.upper(),p.replace("#","[0-9]")) for v in values if v
               for p in mask.split(";") if p)

def match_models(ru,au,c):
    # Test both the original Survey Manager 'part/serial' and SeisWebLog's
    # 'serial part' representation. Masks are anchored to the whole field.
    normalized=" ".join(ru.split())
    original=normalized
    if "/" in normalized:
        a,b=normalized.split("/",1); normalized=f"{b.strip()} {a.strip()}"
    elif len(normalized.split())==2:
        serial,part=normalized.split();original=f"{part}/{serial}"
    token=part_token(ru)
    part=part_number(ru)
    parts=list(dict.fromkeys([v for v in (token,str(part) if part is not None else "") if v]))
    return [m for m in c.get("models",[]) if mask_match(m["part_mask"],parts)
            and mask_match(m["remote_mask"],[ru,normalized,original])
            and mask_match(m["au_mask"],[au])]

def part_token(ru):
    """SM original part/serial or SeisWebLog-normalised serial part."""
    if "/" in ru: return ru.split("/",1)[0].strip()
    # SM loader reverses '297080001/13471' into '13471 297080001'.
    return ru.split()[-1] if ru.split() else ""

def part_number(ru):
    p=part_token(ru)
    return int(p) if p.isdigit() else None

def classify(ru, au, c):
    matches=match_models(ru,au,c)
    if len(matches)>1: return "Unknown","Ambiguous masks: "+", ".join(m["name"] for m in matches)
    if matches: return matches[0]["name"],"Custom model mask"
    if ru and au: return "MASS", "RU and AU QR"
    if not ru: return "Unknown", "Missing remote unit"
    part = part_number(ru)
    for kind in ("OBX2-125","Z700","ZXPLR"):
        if part is not None and any(a <= part <= b for a,b in parse_ranges(c["ranges"][kind])):
            return kind, "Part-number match"
    u=ru.upper()
    if re.search(r"\bOBX2(?:-125)?\b",u): return "OBX2-125","Text match"
    if re.search(r"\bZ700\b",u): return "Z700","Text match"
    if re.search(r"\bZXPLR\b",u): return "ZXPLR","Text match"
    if c["legacy_zxplr"]: return "ZXPLR","V5 default (unmatched RU)"
    return "Unknown","Unmatched remote unit"

def start_time(row, kind, c, as_of):
    # Actual start epoch first. MASS uses DSR deployment time when available,
    # otherwise SM deployment; other models use SM timestamps only.
    epoch=parse_epoch(row.get("StartTimeEpoch"))
    if epoch:
        return epoch,"Start epoch",0,epoch > as_of
    custom=next((m for m in c.get("models",[]) if m["name"]==kind),None)
    buf = custom["buffer"] if custom else c["mass_buffer"] if kind=="MASS" else c["obx_buffer"] if kind=="OBX2-125" else 0
    use_deploy=(custom["start_mode"]=="deploy_fallback") if custom else kind in ("MASS","Z700","OBX2-125")
    dep = parse_time(row.get("DeployTimeUTC"))
    dep_epoch = parse_epoch(row.get("DeployTimeEpoch"))
    start = parse_time(row.get("StartTimeUTC"))
    dsr_deploy = parse_time(row.get("TimeStamp")) if kind == "MASS" else None
    if dsr_deploy:
        basis,t="DSR deployment UTC",dsr_deploy
    elif use_deploy:
        basis, t = ("Deploy UTC",dep) if dep else ("Deploy epoch",dep_epoch) if dep_epoch else ("Start UTC fallback",start)
    else:
        basis,t="Start UTC",start
    if not t: return None,"Missing start",0,False
    return t+timedelta(days=buf),basis,buf,t>as_of

def risk(days,c):
    if days is None: return "Unknown"
    return "Expired" if days<=0 else "Critical" if days<=c["critical"] else "Warning" if days<=c["warning"] else "Normal"

def recovery_conflict(row):
    return (clean(row.get("PickedUp")).lower() in ("yes","true","1")
            or parse_epoch(row.get("PickupTimeEpoch")) is not None
            or parse_time(row.get("PickupTimeUTC")) is not None
            or parse_time(row.get("TimeStamp1")) is not None)

def physical_key(ru,au):
    if au: return ("AU",au.upper())
    if not ru: return None
    if "/" in ru:
        a,b=ru.split("/",1); ru=f"{b.strip()} {a.strip()}"
    return ("RU", " ".join(ru.upper().split()))

def make_snapshot(rows, cfg=None, *, as_of=None, meta=None):
    c=config(cfg)
    as_of = (as_of or datetime.now(UTC)).astimezone(UTC)
    meta=dict(meta or {})
    status_counts=Counter()
    selected=[]; issues=[]; conflicts=0; missing_sm=0
    def issue(row,reason):
        issues.append(dict(line=ident(row.get("Line")),station=ident(row.get("Station")),
                           node=clean(row.get("AUQRCode")) or clean(row.get("RemoteUnit")) or clean(row.get("Node")),
                           issue=reason))
    for row in rows:
        status=clean(row.get("Status"))
        status_counts[status or "(no SM status)"]+=1
        if status.casefold()!="deployed":
            if not status and parse_time(row.get("TimeStamp")) and not recovery_conflict(row):
                missing_sm+=1; issue(row,"DSR deployed; missing SM status")
            continue
        if recovery_conflict(row):
            conflicts+=1; issue(row,"SM Deployed conflicts with recovery evidence; excluded")
            continue
        selected.append(row)
    ids=Counter(physical_key(clean(r.get("RemoteUnit")),clean(r.get("AUQRCode"))) for r in selected)
    nodes=[]; duplicates=0
    for r in selected:
        ru,au=clean(r.get("RemoteUnit")),clean(r.get("AUQRCode"))
        key=physical_key(ru,au)
        if key and ids[key]>1:
            duplicates+=1; issue(r,"Repeated active node ID; all conflicting records excluded")
            continue
        kind, classification=classify(ru,au,c)
        start,basis,buffer,future=start_time(r,kind,c,as_of)
        flags=[]
        if kind=="Unknown": flags.append("Unclassified node: "+classification)
        if "V5 default" in classification: flags.append("Unmatched RU assigned ZXPLR by V5 fallback")
        if start is None: flags.append("Missing valid start timestamp")
        if future: flags.append("Unadjusted start is after report UTC")
        x,y=number(r.get("ActualX")),number(r.get("ActualY"))
        if x is None or y is None or (x==0 and y==0):
            x=y=None; flags.append("Missing/invalid SM coordinates")
        age=max(0,(as_of-start).total_seconds()/86400) if start and not future else None
        # When MASS delayed start is in the future (raw fallback not future), expiry
        # remains adjusted start + cap, not report time + cap.
        cap=c["caps"].get(kind)
        expiry=start+timedelta(days=cap) if start and cap and not future else None
        days=(expiry-as_of).total_seconds()/86400 if expiry else None
        if days is not None and start>as_of:
            flags.append("Configured delayed start not yet reached")
        if not ident(r.get("Line")) or not ident(r.get("Station")): flags.append("Missing line or station")
        for f in flags: issue(r,f)
        nodes.append(dict(line=ident(r.get("Line")),station=ident(r.get("Station")),node=au or ru or clean(r.get("Node")),
          remote=ru,au=au,kind=kind,classification=classification,basis=basis,buffer=buffer,start=fmt(start),
          deploy=fmt(parse_time(r.get("DeployTimeUTC")) or parse_epoch(r.get("DeployTimeEpoch"))),
          expiry=fmt(expiry),age=age,
          days=days,cap=cap,risk=risk(days,c),
          x=x,y=y,marker=marker_for(kind,c),color=COLORS[risk(days,c)],flags="; ".join(flags)))
    nodes.sort(key=lambda r:(r["days"] is None, r["days"] if r["days"] is not None else 0,r["line"],r["station"]))
    grouped=defaultdict(list)
    for n in nodes: grouped[n["line"],n["kind"]].append(n)
    lines=[]
    for (line,typ), ns in grouped.items():
        d=[n["days"] for n in ns if n["days"] is not None]
        rc=Counter(n["risk"] for n in ns)
        valid=[n for n in ns if n["days"] is not None]
        first=min(valid,key=lambda n:n["days"]) if valid else None
        lines.append(dict(line=line,kind=typ,total=len(ns),minimum=min(d) if d else None,
            mean=sum(d)/len(d) if d else None,maximum=max(d) if d else None,
            first_station=first["station"] if first else "",expiry=first["expiry"] if first else "",
            **{k.lower():rc[k] for k in RISKS}))
    lines.sort(key=lambda r:(r["minimum"] is None,r["minimum"] or 0,r["line"],r["kind"]))
    return dict(as_of=fmt(as_of),meta=meta,config=c,nodes=nodes,lines=lines,issues=issues,
         status_counts=dict(status_counts),conflicts=conflicts,duplicates=duplicates,missing_sm=missing_sm)

def read_project(db_path, project_name="", cfg=None, *, as_of=None, prepared_by="", demo=False):
    """Read the exact DSR columns populated by rov.dsrclass.load_sm_file_to_db."""
    p=Path(db_path).resolve()
    if not p.is_file(): raise ReportError("Active project database was not found.")
    try:
        with closing(sqlite3.connect(p.as_uri()+"?mode=ro", uri=True, timeout=20)) as con:
            con.row_factory=sqlite3.Row
            con.execute("PRAGMA query_only=ON")
            con.execute("BEGIN")
            cols={r[1] for r in con.execute("PRAGMA table_info(DSR)")}
            if not REQUIRED <= cols:
                raise ReportError("DSR SM fields not found: "+", ".join(sorted(REQUIRED-cols))+". Update the project schema first.")
            projection=", ".join(f'"{col}"' if col in cols else f'NULL AS "{col}"' for col in FIELDS)
            rows=(dict(r) for r in con.execute(f'SELECT {projection} FROM DSR'))
            meta={"project":project_name or "Unnamed project","prepared_by":prepared_by,
                  "source":"DSR (imported Survey Manager fields)","demo":bool(demo)}
            table_cols={r[1] for r in con.execute("PRAGMA table_info(project_main)")}
            if table_cols:
                fields=[f for f in ("name","client","contractor","location","area","epsg","project_client_id","project_contractor_id") if f in table_cols]
                if fields:
                    data=con.execute("SELECT "+",".join(fields)+" FROM project_main LIMIT 1").fetchone()
                    if data: meta.update({k:clean(data[k]) for k in fields if clean(data[k])})
            if not project_name and meta.get("name"): meta["project"]=meta["name"]
            report=make_snapshot(rows,cfg,as_of=as_of,meta=meta)
            # Read the complete planned receiver grid independently of deployed SM rows.
            # Keep the active read-only transaction and never infer preplot from actual positions.
            rp_cols={r[1] for r in con.execute("PRAGMA table_info(RPPreplot)")}
            report["preplot"]=[]
            if {"X","Y"} <= rp_cols:
                report["preplot"]=valid_preplot(con.execute('SELECT DISTINCT "X", "Y" FROM RPPreplot'))
            if report["preplot"]:
                report["meta"]["preplot_source"]="Project receiver preplot (RPPreplot)"
            return report
    except sqlite3.Error as exc: raise ReportError("Unable to read DSR Survey Manager fields: "+str(exc)) from exc

def valid_preplot(rows):
    """Return unique, finite plan coordinates, excluding the 0/0 sentinel."""
    points = set()
    for raw_x,raw_y in rows:
        x,y=number(raw_x),number(raw_y)
        if x is not None and y is not None and (x != 0 or y != 0):
            points.add((x,y))
    return sorted(points)

def summary(report):
    nodes=report["nodes"]
    risks=Counter(n["risk"] for n in nodes)
    types=[]
    for kind in present_types(report,include_unknown=True):
        ns=[n for n in nodes if n["kind"]==kind]
        values=[n["days"] for n in ns if n["days"] is not None]
        row=dict(kind=kind,total=len(ns),known=len(values),minimum=min(values) if values else None,
                 mean=sum(values)/len(values) if values else None,maximum=max(values) if values else None,
                 cap=report["config"]["caps"].get(kind))
        row.update({r.lower():sum(n["risk"]==r for n in ns) for r in RISKS})
        types.append(row)
    return dict(total=len(nodes),known=sum(n["days"] is not None for n in nodes),mapped=sum(n["x"] is not None for n in nodes),
                risks=risks,types=types, fallback=sum("V5 default" in n["classification"] for n in nodes))

# One shared fixed 10-day palette, not a node-specific nominal endurance.
# The top colour is also used for overflow (>130); raw days are never clipped.
ENDURANCE_PALETTE = ("#d73027","#e64b32","#f16d43","#f78e51","#fbb45d",
                     "#fdd477","#f6e99e","#dce995","#b4da78","#83c56b",
                     "#52ad60","#258b50","#08683e")
EXPIRED_COLOR = "#812965"
UNKNOWN_COLOR = COLORS["Unknown"]
ENDURANCE_LABELS = ("<=0", *[f"{i+1}-{i+10}" for i in range(0,130,10)], ">130", "Unknown")
ENDURANCE_COLORS = (EXPIRED_COLOR,*ENDURANCE_PALETTE,ENDURANCE_PALETTE[-1],UNKNOWN_COLOR)

def present_types(report, include_unknown=False):
    """Node types actually represented in the active snapshot, in configuration order."""
    seen={n["kind"] for n in report["nodes"]}
    return tuple(k for k in (*model_types(report), *(("Unknown",) if include_unknown else ())) if k in seen)

def endurance_bin(days):
    if days is None or not math.isfinite(days): return len(ENDURANCE_LABELS)-1
    if days<=0: return 0
    if days>130: return len(ENDURANCE_LABELS)-2
    return int(math.ceil(days/10))

def endurance_color(days):
    return ENDURANCE_COLORS[endurance_bin(days)]

def distribution(report,kind):
    counts=[0]*len(ENDURANCE_LABELS)
    for n in report["nodes"]:
        if n["kind"]==kind: counts[endurance_bin(n["days"])]+=1
    return list(ENDURANCE_LABELS),counts

def activation_distribution(report):
    # Activation age uses the same day intervals, but age zero is a valid first bin.
    labels=list(ENDURANCE_LABELS[1:])
    counts=[0]*len(labels)
    for node in report["nodes"]:
        age=node["age"]
        idx=max(0,endurance_bin(age)-1)
        counts[idx]+=1
    return labels,counts

def activation_audit(report):
    groups=[]
    for kind in ("All",*model_types(report),"Unknown"):
        valid=[n for n in report["nodes"] if n["days"] is not None and (kind=="All" or n["kind"]==kind)]
        if not valid: continue
        for scope, node in (("Oldest",min(valid,key=lambda n:n["start"])),("Newest",max(valid,key=lambda n:n["start"])),
                            ("First expiry",min(valid,key=lambda n:n["days"]))):
            groups.append(dict(scope=scope,kind=kind,**{k:node[k] for k in ("line","station","node","start","basis","buffer","age","days","expiry")}))
    return groups

def forecast(report, horizon=60):
    """Cumulative count with estimated expiry on/before as-of plus N days."""
    days=sorted(n["days"] for n in report["nodes"] if n["days"] is not None)
    from bisect import bisect_right
    x=list(range(horizon+1))
    return x,[bisect_right(days,i) for i in x]

def display(v):
    return "—" if v is None else f"{v:.1f}" if isinstance(v,float) else str(v)
