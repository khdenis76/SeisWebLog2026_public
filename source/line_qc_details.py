"""Read-only shot record table and line statistics for Source QC."""
import colorsys
import hashlib
import math
import sqlite3
from contextlib import closing

import numpy as np
import pandas as pd


# Each complete SPS point code has a stable, theme-specific swatch.
# The same function is called by every shot-level chart and table.
_CODE_COLORS = {
    # Full code: base, 1, 2, 3. Distinct hues for typical array codes.
    "A": ("#166534","#15803d","#1d4ed8","#7e22ce", "#86efac","#4ade80","#60a5fa","#c084fc"),
    "P": ("#075985","#047857","#0f766e","#3730a3", "#93c5fd","#34d399","#2dd4bf","#a5b4fc"),
    "K": ("#991b1b","#b91c1c","#b45309","#be123c", "#fca5a5","#f87171","#fbbf24","#fb7185"),
    "L": ("#6b21a8","#0e7490","#92400e","#5b21b6", "#d8b4fe","#22d3ee","#fde68a","#bda4f9"),
    "R": ("#9a3412","#a16207","#9f1239","#9d174d", "#fb923c","#facc15","#fda4af","#f9a8d4"),
    "M": ("#be185d","#a21caf","#86198f","#6d28d9", "#f472b6","#e879f9","#f0abfc","#a78bfa"),
    "X": ("#155e75","#0369a1","#165c69","#1a6588", "#a5f3fc","#38bdf8","#67e8f9","#80cce9"),
    "T": ("#57534e","#78716c","#525252","#44403c", "#d6d3d1","#a8a29e","#b8b8b8","#e7e5e4"),
}

def code_color(code, dark=False):
    """Stable full PointCode swatch, independent of the selected shot subset."""
    code = str(code or "").strip().upper()
    if not code:
        return "#94a3b8" if dark else "#64748b"
    family = _CODE_COLORS.get(code[0])
    suffix = code[1:]
    if family is not None and (not suffix or suffix in ("1","2","3")):
        i = int(suffix or "0")
        return family[i + (4 if dark else 0)]
    digest = int.from_bytes(hashlib.sha256(code.encode("utf-8")).digest()[:4], "big")
    # Stable high-contrast hue plus saturation/lightness variation for other codes.
    h = (digest % 3600) / 3600
    sat = .58 + ((digest >> 12) % 23)/100
    light = (.68 if dark else .30) + ((digest >> 20) % 9)/100
    r, g, b = colorsys.hls_to_rgb(h, light, sat)
    return f"#{round(r*255):02x}{round(g*255):02x}{round(b*255):02x}"


# Field order follows the SPS shot record. Internal relationship FKs are not
# QC measurements; retain the record ID for troubleshooting and duplicates.
_COLUMNS = [
    ("SailLine","Sail line","text",None), ("Line","Line","number",0),
    ("Seq","Seq","number",0), ("Attempt","Attempt","text",None),
    ("Tier","Tier","number",0), ("Point","SP","number",None),
    ("PointIdx","Point index","number",0), ("PointCode","Point code","text",None),
    ("FireCode","Fire code","text",None), ("ArrayCode","Array","text",None),
    ("PointDepth","Gun depth (m)","number",2), ("WaterDepth","Water depth (m)","number",2),
    ("Easting","Easting (m)","number",2), ("Northing","Northing (m)","number",2),
    ("Elevation","Elevation (m)","number",2), ("Static","Static (ms)","number",None),
    ("Datum","Datum (m)","number",None), ("TimeStamp","Time (UTC)","time",None),
    ("JDay","JDay","number",0), ("Hour","Hour","number",0), ("Minute","Min","number",0),
    ("Second","Sec","number",0), ("Microsecond","Microsecond","number",0),
    ("Year","Year","number",0), ("YearDay","Year day","number",None),
    ("Month","Month","number",0), ("Week","Week","number",0), ("Day","Day","number",0),
    ("ID","ID","number",0),
]


def _read_records(db_path, scope):
    from .line_qc_plots import _read_shots
    with closing(sqlite3.connect(str(db_path), timeout=120)) as conn:
        conn.execute("BEGIN")
        fields = {str(r[1]).lower() for r in conn.execute("PRAGMA table_info(SPSolution)")}
        columns = [c for c in _COLUMNS if c[0].lower() in fields]
        df = _read_shots(conn, scope, ", ".join('"' + c[0] + '"' for c in columns))
    return df, columns


def _normalize_codes(df):
    for name in ("PointCode","FireCode"):
        df[name] = df[name].fillna("").astype(str).str.strip().str.upper()
    df["QCCode"] = df["PointCode"].where(df["PointCode"].ne(""), df["FireCode"])
    return df


def _json_value(value):
    if value is None or pd.isna(value):
        return None
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def shot_table(db_path, scope, query, *, dark=False):
    """Page only the selected SPS rows; sorts/filter apply to the entire selection."""
    from .line_qc_plots import _shot_times
    df, columns = _read_records(db_path, scope)
    _normalize_codes(df)
    total = len(df)
    codes = [{"code": str(k), "count": int(v), "color": code_color(k, dark)}
             for k, v in df.QCCode.value_counts().sort_index().items()]
    selected_code = query.get("point_code", "")
    if selected_code:
        df = df.loc[df.QCCode == ("" if selected_code == "__blank__" else selected_code.upper())]
    search = str(query.get("q", "")).strip()[:120]
    if search:
        mask = pd.Series(False, index=df.index)
        for name, *_ in columns:
            mask |= df[name].astype("string").str.contains(search, case=False, regex=False, na=False)
        df = df.loc[mask]
    sort = query.get("sort", "Point")
    colmap = {c[0]:c for c in columns}
    if sort not in colmap:
        sort = "Point"
    descending = query.get("dir") == "desc"
    if colmap[sort][2] == "time":
        key = _shot_times(df[sort])
    elif colmap[sort][2] == "number":
        key = pd.to_numeric(df[sort], errors="coerce")
    else:
        key = df[sort].astype("string").str.casefold()
    # Stable sorting keeps repeated points and attempts rather than dropping them.
    df = df.loc[key.sort_values(ascending=not descending, kind="stable", na_position="last").index]
    count = len(df)
    page_size = 250
    pages = max(1, (count + page_size - 1)//page_size)
    try:
        page = min(pages, max(1, int(query.get("page", 1))))
    except (TypeError, ValueError):
        page = 1
    page_rows = df.iloc[(page-1)*page_size:page*page_size].copy()
    if "TimeStamp" in page_rows:
        original = page_rows["TimeStamp"]
        stamp = _shot_times(original)
        page_rows["TimeStamp"] = stamp.dt.strftime("%Y-%m-%d %H:%M:%S.%f").where(stamp.notna(), original)
    rows = []
    for record in page_rows.to_dict("records"):
        rows.append({"values": [_json_value(record[c[0]]) for c in columns],
                     "color": code_color(record["QCCode"], dark)})
    return {
        "columns": [{"key":k,"label":label,"kind":kind,"decimals":decimals}
                    for k,label,kind,decimals in columns],
        "rows": rows, "codes": codes, "total": total, "count": count,
        "page": page, "pages": pages, "page_size": page_size,
        "sort": sort, "dir": "desc" if descending else "asc",
    }, f"{scope.label} | {total:,} SPS records"


def _number_stats(vals):
    arr = pd.to_numeric(vals, errors="coerce").replace([np.inf,-np.inf], np.nan).dropna()
    if arr.empty:
        return {"n":0, "min":None, "max":None, "avg":None, "std":None}
    return {"n":len(arr), "min":float(arr.min()), "max":float(arr.max()), "avg":float(arr.mean()),
            "std":float(arr.std()) if len(arr)>1 else None}


def _utc(value):
    return value.strftime("%Y-%m-%d %H:%M:%S") if pd.notna(value) else None


def _span(df):
    valid = df.UTC.dropna()
    if valid.empty:
        return None,None,None
    start, end = valid.min(), valid.max()
    return _utc(start), _utc(end), float((end-start).total_seconds())


def _duration_groups(df):
    """Only positive chronological intervals within one sail line.
    Repeated simultaneous shot times from multi-array records are deduplicated.
    """
    intervals = []
    for _, group in df.groupby("SailLine", dropna=False, sort=False):
        unique = group.UTC.dropna().drop_duplicates().sort_values()
        intervals.extend(unique.diff().dt.total_seconds().dropna().tolist())
    return pd.Series(intervals, dtype=float)


def line_statistics(db_path, scope, geometry, gun_qc, *, dark=False, apply_tide=True):
    from .line_qc_plots import _shot_times, _source_tides, load_offsets, _limit
    df, _ = _read_records(db_path, scope)
    _normalize_codes(df)
    df["UTC"] = _shot_times(df.TimeStamp)
    for k in ("Point","PointDepth","WaterDepth"):
        df[k] = pd.to_numeric(df[k],errors="coerce").replace([np.inf,-np.inf], np.nan)
    df["WaterDepth"] = df.WaterDepth.where(df.WaterDepth > 0)
    # Prefer the real FireCode; fall back to first letter only if missing.
    fires = df.FireCode.where(df.FireCode.ne(""), df.QCCode.str[:1])
    def configured(name):
        return set(str(getattr(geometry,name,"") or "").upper()) - {","," ",";","|","\t"}
    prod, nonprod, kill = [configured(name) for name in ("production_code","non_production_code","kill_code")]
    # Mutually exclusive counts. If codes overlap, kill takes precedence.
    is_kill = fires.isin(kill)
    is_prod = ~is_kill & fires.isin(prod)
    is_nonprod = ~is_kill & ~is_prod & fires.isin(nonprod)
    df["QCClass"] = np.select([is_kill,is_prod,is_nonprod],["Kill","Production","Non-production"], default="Other")
    start,end,elapsed = _span(df)
    ps,pe,pdura = _span(df.loc[is_prod])
    def per_sail(g):
        a,b,secs = _span(g)
        pp = g.loc[g.QCClass=="Production"]
        c,d,psecs = _span(pp)
        valid = g.loc[g.UTC.notna()].sort_values("UTC",kind="stable")
        return {"sail":str(g.SailLine.iloc[0]),"rows":len(g),"production":len(pp),
            "nonprod":int((g.QCClass=="Non-production").sum()),"kill":int((g.QCClass=="Kill").sum()),
            "other":int((g.QCClass=="Other").sum()),"start":a,"end":b,"elapsed":secs,
            "prod_start":c,"prod_end":d,"prod_duration":psecs,
            "fsp":_json_value(valid.Point.iloc[0]) if len(valid) else None,
            "lsp":_json_value(valid.Point.iloc[-1]) if len(valid) else None}
    by_sail = [per_sail(g) for _,g in df.groupby("SailLine", sort=True, dropna=False)]
    tide_msg = ""
    try:
        df["TideLevel"], _, tide_msg = _source_tides(db_path, df.UTC)
    except (sqlite3.Error, KeyError, TypeError, ValueError):
        df["TideLevel"] = np.nan
        tide_msg = "Cannot read tide prediction. Check Preplot & Shapes > Tides."
    df["WaterDepthMSL"] = df.WaterDepth - df.TideLevel if apply_tide else np.nan
    intervals = _duration_groups(df)
    metrics = []
    def add(label,unit,vals,decimals=2,limit=None,center=None):
        row = dict(label=label,unit=unit,decimals=decimals,**_number_stats(vals))
        if limit is not None and row["n"]:
            v = pd.to_numeric(vals,errors="coerce").replace([np.inf,-np.inf],np.nan).dropna()
            error = (v-center).abs() if center is not None else v
            row["in_spec"] = float((error<=limit).mean()*100)
        metrics.append(row)
    nominal = getattr(gun_qc,"depth",None)
    try:
        nominal = float(nominal)
        if not math.isfinite(nominal):
            nominal = None
    except (ValueError,TypeError):
        nominal = None
    add("Gun depth","m",df.PointDepth,limit=_limit(getattr(gun_qc,"depth_tolerance",None)) if nominal is not None else None,center=nominal)
    add("Measured water depth","m",df.WaterDepth)
    if apply_tide:
        add("MSL-corrected water depth","m",df.WaterDepthMSL)
    add("Tide level","m",df.TideLevel,3)
    add("Shot interval (unique times within sail line)","s",intervals,3)
    offset_msg = ""
    try:
        heading = float(geometry.sl_heading)
        if not math.isfinite(heading):
            raise ValueError("Invalid SL heading")
        offsets, counts = load_offsets(db_path, scope, heading)
        offset_msg = (f"Preplot matches: {counts['matched']:,}/{counts['total']:,} | "
                      f"{counts['unmatched']:,} unmatched | {counts['ambiguous']:,} ambiguous | {counts['invalid']:,} invalid.")
        for field,label,limit,center in [
            ("dE","ΔEasting",None,None),("dN","ΔNorthing",None,None),
            ("Radial","Radial offset",_limit(getattr(gun_qc,"max_radial_offset",None)),None),
            ("IL","Inline offset",_limit(getattr(gun_qc,"max_il_offset",None)),0),
            ("XL","Crossline offset",_limit(getattr(gun_qc,"max_xl_offset",None)),0)]:
            add(label,"m",offsets[field] if field in offsets else pd.Series([],dtype=float),limit=limit,center=center)
    except (sqlite3.Error, ValueError, TypeError, AttributeError):
        offset_msg = "Preplot offset statistics unavailable; check preplot geometry and coordinates."
    production = int(is_prod.sum())
    payload = {"total":len(df),"unique_points":int(df.Point.nunique()), "sail_count":len(by_sail),
        "production":production, "nonprod":int(is_nonprod.sum()),"kill":int(is_kill.sum()),
        "other":int((df.QCClass=="Other").sum()),"invalid_time":int(df.UTC.isna().sum()),
        "start":start,"end":end,"elapsed":elapsed,"prod_start":ps,"prod_end":pe,"prod_duration":pdura,
        "sail_duration_sum":sum(s["elapsed"] for s in by_sail if s["elapsed"] is not None) if any(s["elapsed"] is not None for s in by_sail) else None,
        "metrics":metrics,"sails":by_sail,
        "codes":[{"code":str(k),"count":int(v),"color":code_color(k,dark)} for k,v in df.QCCode.value_counts().sort_index().items()],
        "note": "Durations are elapsed first-to-last times, not net shooting time. Repeated SP records and attempts are retained.",
        "tide":tide_msg + ("" if apply_tide else " MSL correction disabled."),"offset":offset_msg,
        "classification":"Production: "+", ".join(sorted(prod))+" | Non-production: "+", ".join(sorted(nonprod))+" | Kill: "+", ".join(sorted(kill))}
    return payload, scope.label
