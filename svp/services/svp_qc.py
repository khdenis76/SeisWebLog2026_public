"""SVP cast identity, geographic coordinates and reproducible QC statistics."""
from __future__ import annotations

import math
import re
from datetime import datetime
from pathlib import PurePosixPath
from statistics import fmean, harmonic_mean


def finite(value):
    try:
        value = float(value)
        return value if math.isfinite(value) else None
    except (ValueError, TypeError, OverflowError):
        return None


def filename_identity(filename):
    stem = PurePosixPath(str(filename or "").replace("\\", "/")).stem
    # Both YYYYMMDD_HHMM and YYYYMMDDHHMM naming conventions.
    match = re.search(r"(?i)(?:^|_)(?P<date>20\d{6})_?(?P<time>\d{4})(?:_|$)(?P<serial>\d{4,8})?(?:_|$)", stem)
    timestamp = None
    serial = None
    if match:
        try:
            timestamp = datetime.strptime(match["date"] + match["time"], "%Y%m%d%H%M").strftime("%Y-%m-%d %H:%M:%S")
            serial = match["serial"]
        except ValueError:
            pass
    unit = re.search(r"(?i)(?:^|_)SVP_([A-Za-z0-9-]+)_", stem)
    return {"timestamp": timestamp, "serial": serial, "unit_type": unit[1].upper() if unit else None}


def dive_from_name(name):
    match = re.search(r"(?i)(?:^|[/\\ _-])dive[ _-]*(\d+)(?=$|[/\\ ._-])", str(name or ""))
    return int(match[1]) if match else None


def parse_utm_epsg(value):
    if value in (None, ""):
        return None
    try:
        code = int(value)
    except (TypeError, ValueError):
        raise ValueError("Enter WGS 84 UTM EPSG 32601–32660 (north) or 32701–32760 (south).")
    if not (32601 <= code <= 32660 or 32701 <= code <= 32760):
        raise ValueError("Enter WGS 84 UTM EPSG 32601–32660 (north) or 32701–32760 (south).")
    return code


def utm_label(epsg):
    epsg = parse_utm_epsg(epsg)
    if epsg is None:
        return "CRS not set"
    return f"WGS84 UTM{epsg % 100:02d} {'S' if epsg >= 32700 else 'N'}"


def utm_to_wgs84(easting, northing, epsg):
    """Inverse WGS84 UTM. pyproj if present; standard TM series fallback."""
    epsg = parse_utm_epsg(epsg)
    easting, northing = finite(easting), finite(northing)
    if epsg is None or easting is None or northing is None:
        return None, None
    if not (100000 <= easting <= 900000 and 0 <= northing <= 10000000):
        raise ValueError("Easting/Northing are outside the normal WGS84 UTM coordinate range.")
    try:
        from pyproj import Transformer
        lon, lat = Transformer.from_crs(epsg, 4326, always_xy=True).transform(easting, northing)
        if not (math.isfinite(lat) and math.isfinite(lon)):
            raise ValueError("Invalid UTM coordinate.")
        return lat, lon
    except ImportError:
        pass
    # WGS84 ellipsoid, inverse Transverse Mercator (Snyder's series).
    a, f, k0 = 6378137.0, 1 / 298.257223563, 0.9996
    e2 = f * (2 - f)
    ep2 = e2 / (1 - e2)
    x = easting - 500000
    y = northing - (10000000 if epsg >= 32700 else 0)
    m = y / k0
    mu = m / (a * (1 - e2/4 - 3*e2**2/64 - 5*e2**3/256))
    e1 = (1 - math.sqrt(1 - e2)) / (1 + math.sqrt(1 - e2))
    p = (mu + (3*e1/2 - 27*e1**3/32)*math.sin(2*mu)
         + (21*e1**2/16 - 55*e1**4/32)*math.sin(4*mu)
         + 151*e1**3/96*math.sin(6*mu) + 1097*e1**4/512*math.sin(8*mu))
    n1 = a / math.sqrt(1 - e2*math.sin(p)**2)
    r1 = a*(1-e2) / (1 - e2*math.sin(p)**2)**1.5
    t1, c1 = math.tan(p)**2, ep2*math.cos(p)**2
    d = x/(n1*k0)
    lat = p - n1*math.tan(p)/r1*(d*d/2 - (5+3*t1+10*c1-4*c1*c1-9*ep2)*d**4/24
          + (61+90*t1+298*c1+45*t1*t1-252*ep2-3*c1*c1)*d**6/720)
    lon = (d - (1+2*t1+c1)*d**3/6 + (5-2*c1+28*t1-3*c1*c1+8*ep2+24*t1*t1)*d**5/120)/math.cos(p)
    return math.degrees(lat), (epsg % 100)*6 - 183 + math.degrees(lon)


def dms(value, latitude):
    value = finite(value)
    if value is None:
        return None
    # Round total arc-milliseconds before splitting, to carry 59.9995 correctly.
    total = round(abs(value)*3600*1000)
    deg, rem = divmod(total, 3600000)
    minute, millis = divmod(rem, 60000)
    hemi = ("N" if value >= 0 else "S") if latitude else ("E" if value >= 0 else "W")
    return f"{deg:0{2 if latitude else 3}d}°{minute:02d}'{millis/1000:06.3f}\"{hemi}"


def summarize_points(points):
    """The log's harmonic velocity, arithmetic density and endpoint velocities.

    Use one value per distinct nonnegative depth; average repeated samples at
    the same depth before statistics. Processed common-format .svp has a 1 m grid.
    """
    by_depth = {}
    for row in points:
        depth, vel = finite(row.get("depth_m")), finite(row.get("velocity_mps"))
        if depth is None or depth < 0 or vel is None or vel <= 0:
            continue
        by_depth.setdefault(depth, []).append(row)
    if not by_depth:
        raise ValueError("No valid nonnegative-depth sound-velocity samples.")
    depths = sorted(by_depth)
    def average(rows, key):
        values = [v for r in rows if (v := finite(r.get(key))) is not None]
        return fmean(values) if values else None
    speeds = [average(by_depth[d], "velocity_mps") for d in depths]
    densities = [v for d in depths if (v := average(by_depth[d], "density_kgm3")) is not None]
    return {"surface_velocity": speeds[0], "mean_velocity": harmonic_mean(speeds),
            "seabed_velocity": speeds[-1], "bottom_depth": depths[-1],
            "mean_density": fmean(densities) if densities else None,
            "temperature_surface": average(by_depth[depths[0]], "temperature_c"),
            "salinity_surface": average(by_depth[depths[0]], "salinity_psu")}


def profile_for_display(profile):
    p = dict(profile)
    identity = filename_identity(p.get("source_svp_file") or p.get("source_000_file") or p.get("name"))
    p["unit_type"] = p.get("unit_type") or identity["unit_type"] or p.get("instrument_model")
    p["serial"] = p.get("serial") or identity["serial"]
    p["timestamp"] = p.get("timestamp") or identity["timestamp"]
    p["date_utc"] = None
    p["time_utc"] = None
    try:
        dt = datetime.fromisoformat(str(p["timestamp"]))
        p["date_utc"], p["time_utc"] = dt.strftime("%Y%m%d"), dt.strftime("%H%M")
    except (ValueError, TypeError):
        pass
    # Old records with no CRS are not silently reprojected: their latitude
    # header may be a processing setting, not survey position.
    if p.get("coord_epsg"):
        p["latitude_dms"] = dms(p.get("latitude"), True)
        p["longitude_dms"] = dms(p.get("longitude"), False)
        p["crs_label"] = utm_label(p["coord_epsg"])
    else:
        p["latitude_dms"] = p["longitude_dms"] = None
        p["crs_label"] = "CRS not set"
    return p
