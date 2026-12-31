"""Project-wide radial-offset maxima, evaluated only when Source Statistics is requested."""
import math
import sqlite3
from contextlib import closing
from pathlib import Path


def add_radial_maxima(db_path, summary):
    """Attach maxima to the same vessel/purpose groups as the existing summary view.

    A planned key is (Tier, Line, Point); use PointIndex to disambiguate when
    the key has different coordinates. Repeated identical preplot coordinates
    are not ambiguous. Reject zero/non-numeric coordinates and unmatched rows.
    No database fields are updated, and no stale SPSolution.RadialOffset is used.
    """
    sql = """
    WITH valid_pp AS (
        SELECT Tier, Line, Point, PointIndex, X, Y
        FROM SPPreplot
        WHERE typeof(X) IN ('integer','real') AND typeof(Y) IN ('integer','real')
          AND X != 0 AND Y != 0 AND abs(X) < 1e100 AND abs(Y) < 1e100
    ),
    pp AS (
        SELECT Tier, Line, Point, min(X) AS x, min(Y) AS y,
               CASE WHEN min(X)=max(X) AND min(Y)=max(Y) THEN 1 ELSE 0 END AS unique_xy
        FROM valid_pp GROUP BY Tier, Line, Point
    ),
    pp_idx AS (
        SELECT v.Tier, v.Line, v.Point, v.PointIndex, min(v.X) AS x, min(v.Y) AS y
        FROM valid_pp v
        JOIN pp p USING(Tier, Line, Point)
        WHERE p.unique_xy=0
        GROUP BY v.Tier,v.Line,v.Point,v.PointIndex
        HAVING min(v.X)=max(v.X) AND min(v.Y)=max(v.Y)
    ),
    matched AS (
        SELECT sl.Vessel_FK, sva.purpose_id, sva.purpose,
               s.Easting - CASE WHEN p.unique_xy=1 THEN p.x ELSE i.x END AS dx,
               s.Northing - CASE WHEN p.unique_xy=1 THEN p.y ELSE i.y END AS dy
        FROM SPSolution s
        JOIN SLSolution sl ON sl.ID=s.SailLine_FK
        JOIN pp p ON p.Tier=s.Tier AND p.Line=s.Line AND p.Point=s.Point
        LEFT JOIN pp_idx i ON p.unique_xy=0
                         AND i.Tier=s.Tier AND i.Line=s.Line AND i.Point=s.Point
                         AND i.PointIndex=s.PointIdx
        LEFT JOIN sequence_vessel_assignment sva
               ON sva.vessel_id=sl.Vessel_FK
              AND sl.Seq BETWEEN sva.seq_first AND sva.seq_last
              AND sva.is_active=1
        WHERE typeof(s.Easting) IN ('integer','real')
          AND typeof(s.Northing) IN ('integer','real')
          AND s.Easting != 0 AND s.Northing != 0
          AND abs(s.Easting)<1e100 AND abs(s.Northing)<1e100
          AND (p.unique_xy=1 OR i.x IS NOT NULL)
    )
    SELECT Vessel_FK, purpose_id, purpose, max(dx*dx+dy*dy)
    FROM matched
    GROUP BY Vessel_FK, purpose_id, purpose
    """
    # Read-only connection: no schema creation, indexes or other database writes.
    uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=120)) as conn:
        results = conn.execute(sql).fetchall()
    by_group = {(vessel, purpose_id, purpose): math.sqrt(max(0.0, squared))
                for vessel,purpose_id,purpose,squared in results if squared is not None and math.isfinite(squared)}
    for row in summary["rows"]:
        row["MaxRadialOffset"] = by_group.get((row.get("Vessel_FK"),row.get("purpose_id"),row.get("purpose")))
    summary["totals"]["MaxRadialOffset"] = max(by_group.values(), default=None)
    return summary
