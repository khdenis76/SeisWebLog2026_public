"""Read-only estimates of metric survey intervals from imported preplot tables."""
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from itertools import groupby
import math
import re

from .project_settings_service import connect, SettingsError

MIN_SEPARATION = 1e-3  # metres: discard coincident points and duplicate lines
MIN_PARALLEL_DOT = math.cos(math.radians(15))

@dataclass(frozen=True)
class Line:
    center: tuple
    axis: tuple
    ends: tuple

def metres_per_unit(epsg):
    """Never interpret degrees as metres; handle metric/imperial projected CRS."""
    code = str(epsg or "").strip()
    match = re.fullmatch(r"(?:EPSG\s*:\s*)?(\d+)(?:\.0+)?", code, re.I)
    if not match:
        raise SettingsError("Set a valid projected EPSG code before calculating intervals.")
    number = int(match[1])
    # WGS84 UTM (north/south); avoid importing optional modules for these common projects.
    if 32601 <= number <= 32660 or 32701 <= number <= 32760:
        return 1.0
    try:
        from pyproj import CRS
    except ImportError:
        try:
            from osgeo import osr
            crs = osr.SpatialReference()
            if crs.ImportFromEPSG(number) != 0 or not crs.IsProjected():
                raise ValueError
            factor = float(crs.GetLinearUnits())
        except ImportError:
            raise SettingsError("CRS validation requires the existing GDAL or pyproj library for this EPSG code.") from None
        except Exception:
            raise SettingsError("A valid projected CRS with linear units is required to estimate intervals.") from None
    else:
        try:
            crs = CRS.from_epsg(number)
            if not crs.is_projected:
                raise ValueError
            factors = [float(axis.unit_conversion_factor) for axis in crs.axis_info[:2]]
            if len(factors) != 2 or not math.isclose(*factors):
                raise ValueError
            factor = factors[0]
        except Exception:
            raise SettingsError("A valid projected CRS with linear units is required to estimate intervals.") from None
    if not math.isfinite(factor) or factor <= 0:
        raise SettingsError("Cannot determine conversion to metres for the project CRS.")
    return factor

def coordinates(row, factor):
    try:
        x, y = float(row[3])*factor, float(row[4])*factor
        point = float(row[2])
    except (TypeError, ValueError, OverflowError):
        return None
    if not all(map(math.isfinite, (x, y, point))) or (x == 0 and y == 0):
        return None
    return x, y

def fit_line(points):
    if len(points) < 2:
        return None
    n = len(points)
    cx = math.fsum(p[0] for p in points)/n
    cy = math.fsum(p[1] for p in points)/n
    shifted = [(x-cx,y-cy) for x,y in points]
    xx = math.fsum(x*x for x,y in shifted)
    yy = math.fsum(y*y for x,y in shifted)
    xy = math.fsum(x*y for x,y in shifted)
    if xx+yy <= MIN_SEPARATION**2:
        return None
    theta = 0.5*math.atan2(2*xy, xx-yy)
    ux, uy = math.cos(theta), math.sin(theta)
    # A fitted straight line is inappropriate for a roughly circular/scattered cloud.
    major = (xx+yy+math.hypot(xx-yy,2*xy))/2
    if major/(xx+yy) < 0.9:
        return None
    t = [x*ux+y*uy for x,y in shifted]
    lo, hi = min(t), max(t)
    if hi-lo <= MIN_SEPARATION:
        return None
    return Line((cx,cy),(ux,uy),((cx+lo*ux,cy+lo*uy),(cx+hi*ux,cy+hi*uy)))

def line_distance(a, b):
    """Cross-line distance at midpoint of overlapping fitted line spans, in metres."""
    ax, ay = a.axis
    bx, by = b.axis
    dot = ax*bx+ay*by
    if abs(dot) < MIN_PARALLEL_DOT:
        return None
    sign = 1 if dot >= 0 else -1
    tx, ty = ax+sign*bx, ay+sign*by
    norm = math.hypot(tx,ty)
    tx, ty = tx/norm,ty/norm
    nx, ny = -ty,tx
    ox, oy = a.center
    def projected(line):
        return sorted(((x-ox)*tx+(y-oy)*ty,(x-ox)*nx+(y-oy)*ny) for x,y in line.ends)
    ap, bp = projected(a), projected(b)
    lo, hi = max(ap[0][0],bp[0][0]), min(ap[1][0],bp[1][0])
    if hi-lo <= MIN_SEPARATION:
        return None
    def at(p, t):
        (t0,n0),(t1,n1) = p
        return n0+(n1-n0)*(t-t0)/(t1-t0)
    left, right = at(bp,lo)-at(ap,lo), at(bp,hi)-at(ap,hi)
    # Crossing and effectively coincident lines are not independent parallel neighbours.
    if left*right <= 0 or min(abs(left),abs(right)) <= MIN_SEPARATION:
        return None
    return abs((left+right)/2)

def estimate_kind(conn, points_table, lines_table, factor):
    # Tables are constants defined in estimate_intervals; no dynamic user SQL.
    expected = [(points_table, {"Line_FK","Point","PointIndex","ID","X","Y"}),
                (lines_table, {"ID","Tier"})]
    for table, wanted in expected:
        seen = {r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')}
        if not wanted <= seen:
            return {"point_interval":None,"line_interval":None,"point_segments":0,
                    "lines_used":0,"valid_lines":0,"reason":"Preplot tables unavailable or incompatible."}
    rows = conn.execute(f'''
        SELECT p.Line_FK, COALESCE(l.Tier,1), p.Point, p.X, p.Y
        FROM "{points_table}" p JOIN "{lines_table}" l ON l.ID=p.Line_FK
        ORDER BY p.Line_FK,p.Point,p.PointIndex,p.ID
    ''')
    tiers = defaultdict(list)
    segment_count = 0
    line_totals = []
    valid_lines = 0
    for (_,tier), group in groupby(rows, key=lambda r:(r[0],r[1])):
        points = []
        last_point = None
        for row in group:
            xy = coordinates(row, factor)
            if xy is None or row[2] == last_point:
                continue
            # A station may have multiple point indexes; take the first valid one.
            points.append(xy)
            last_point = row[2]
        if not points:
            continue
        valid_lines += 1
        distances = [math.hypot(x1-x0,y1-y0) for (x0,y0),(x1,y1) in zip(points,points[1:])]
        distances = [d for d in distances if math.isfinite(d) and d > MIN_SEPARATION]
        segment_count += len(distances)
        line_totals.append(math.fsum(distances))
        fitted = fit_line(points)
        if fitted:
            tiers[tier].append(fitted)
    nearest = []
    for lines in tiers.values():
        best = [math.inf]*len(lines)
        for i, a in enumerate(lines):
            for j in range(i+1,len(lines)):
                d = line_distance(a,lines[j])
                if d is not None:
                    best[i] = min(best[i],d)
                    best[j] = min(best[j],d)
        nearest.extend(d for d in best if math.isfinite(d))
    def mean(total, count):
        return round(total/count,3) if count else None
    return {
        "point_interval":mean(math.fsum(line_totals),segment_count),
        "line_interval":mean(math.fsum(nearest),len(nearest)),
        "point_segments":segment_count,
        "lines_used":len(nearest),
        "valid_lines":valid_lines,
        "reason": "" if valid_lines else "No valid uploaded preplot stations."
    }

def estimate_intervals(db_path):
    with closing(connect(db_path)) as conn:
        conn.execute("BEGIN")  # consistent read snapshot, no writes
        row = conn.execute("SELECT epsg FROM project_main WHERE id=1").fetchone()
        if row is None:
            raise SettingsError("Project CRS is missing.")
        factor = metres_per_unit(row[0])
        receiver = estimate_kind(conn,"RPPreplot","RLPreplot",factor)
        source = estimate_kind(conn,"SPPreplot","SLPreplot",factor)
    return {
        "intervals":{"rpi":receiver["point_interval"],"rli":receiver["line_interval"],
                     "spi":source["point_interval"],"sli":source["line_interval"]},
        "details":{"receiver":receiver,"source":source},
        "epsg":str(row[0])
    }
