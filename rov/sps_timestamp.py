"""Read-only SPS receiver timestamp calculation for SeisWebLog."""
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from contextlib import closing
import sqlite3

import numpy as np
import pandas as pd


class SPSTimestampError(ValueError):
    pass


def parse_utc(values):
    # SQLite normally stores UTC ISO timestamps, with or without an offset.
    kwargs = {"errors": "coerce", "utc": True}
    if int(pd.__version__.split(".")[0]) >= 2:
        kwargs["format"] = "mixed"
    return pd.to_datetime(values, **kwargs)


def _has_value(values):
    return values.notna() & values.astype(str).str.strip().ne("")


def _bad_rows(df, mask, reason):
    rows = df.loc[mask]
    if not rows.empty:
        sample = ", ".join(
            f"RL {int(r.Line)} / RP {int(r.Station)}"
            for r in rows.head(8).itertuples()
        )
        raise SPSTimestampError(f"{reason}: {len(rows)} record(s). Examples: {sample}.")


def _template_lines(conn, receiver_lines):
    """Mirror the app's template group order, including descending groups."""
    preplot = sorted({
        int(r[0]) for r in conn.execute(
            "SELECT DISTINCT Line FROM SLPreplot WHERE Line IS NOT NULL"
        )
    })
    if not preplot:
        raise SPSTimestampError("No source preplot lines are available.")
    groups = []
    if conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='project_template_sl_groups'"
    ).fetchone():
        for no, start, end, direction in conn.execute(
            "SELECT group_no, start_line, end_line, direction "
            "FROM project_template_sl_groups WHERE is_active=1 ORDER BY group_no"
        ):
            low, high = sorted((int(start), int(end)))
            group_lines = [sl for sl in preplot if low <= sl <= high]
            if str(direction).lower() == "desc":
                group_lines.reverse()
            groups.append(group_lines)
    if not groups:
        groups = [preplot]

    location = {}
    for g, lines in enumerate(groups):
        for i, sl in enumerate(lines):
            location.setdefault(sl, (g, i))

    allowed = defaultdict(set)
    invalid = set()
    for rl, start, end in conn.execute(
        "SELECT RLine, FirstSL, LastSL FROM project_template WHERE RLine IS NOT NULL"
    ):
        rl = int(rl)
        if rl not in receiver_lines:
            continue
        if start is None or end is None:
            invalid.add(rl)
            continue
        a = location.get(int(start))
        b = location.get(int(end))
        if a is None or b is None or a[0] > b[0]:
            invalid.add(rl)
            continue
        ga, ia = a
        gb, ib = b
        if ga == gb:
            lo, hi = sorted((ia, ib))
            allowed[rl].update(groups[ga][lo:hi + 1])
        else:
            allowed[rl].update(groups[ga][ia:])
            for g in range(ga + 1, gb):
                allowed[rl].update(groups[g])
            allowed[rl].update(groups[gb][:ib + 1])

    missing = sorted(rl for rl in receiver_lines if not allowed[rl] or rl in invalid)
    if missing:
        example = ", ".join(map(str, missing[:12]))
        raise SPSTimestampError(
            f"Missing or invalid shooting-template ranges for {len(missing)} "
            f"receiver line(s): {example}. Check FirstSL, LastSL and source preplot/groups."
        )
    return allowed


def _shot_times(conn, lines):
    """Load production shot times once per allowed SL, keeping nanosecond arrays."""
    row = conn.execute("SELECT production_code FROM project_geometry LIMIT 1").fetchone()
    codes = str(row[0] or "").strip().upper() if row else ""
    if not codes:
        raise SPSTimestampError("No production fire codes are configured in project geometry.")

    result = {}
    ids = sorted(lines)
    for offset in range(0, len(ids), 400):
        chunk = ids[offset:offset + 400]
        placeholders = ",".join("?" for _ in chunk)
        shot_df = pd.read_sql_query(
            f"""
            SELECT l.Line AS SL, s.TimeStamp AS TS
            FROM SLSolution l
            JOIN SPSolution s ON s.SailLine_FK = l.ID
            WHERE l.Line IN ({placeholders})
              AND s.TimeStamp IS NOT NULL AND TRIM(s.TimeStamp) <> ''
              AND s.FireCode IS NOT NULL AND TRIM(s.FireCode) <> ''
              AND INSTR(?, UPPER(TRIM(s.FireCode))) > 0
            """, conn, params=[*chunk, codes]
        )
        if shot_df.empty:
            continue
        shot_df["TS"] = parse_utc(shot_df["TS"])
        shot_df = shot_df.dropna(subset=["TS"])
        for sl, shots in shot_df.groupby("SL"):
            times = shots["TS"].astype("int64").to_numpy()
            result[int(sl)] = np.unique(times)
    return result


def resolve_sps_timestamps(db_path, df, timestamp_source):
    """Return UTC timestamps aligned with the rows in the SPS export dataframe."""
    if timestamp_source not in {"deployment", "recovery", "first_shot"}:
        raise SPSTimestampError("Unknown SPS timestamp source.")
    if timestamp_source == "deployment":
        result = parse_utc(df["TimeStamp"])
        _bad_rows(df, result.isna(), "Missing or invalid deployment time")
        return result
    if "TimeStamp1" not in df:
        raise SPSTimestampError("DSR recovery timestamp column TimeStamp1 is unavailable.")
    recovered = parse_utc(df["TimeStamp1"])
    if timestamp_source == "recovery":
        _bad_rows(df, recovered.isna(), "Missing or invalid recovery time")
        return recovered

    deployed = parse_utc(df["TimeStamp"])
    _bad_rows(df, deployed.isna(), "Missing or invalid deployment time")
    _bad_rows(df, _has_value(df["TimeStamp1"]) & recovered.isna(),
              "Invalid recovery time")
    if "ROV1" in df:
        _bad_rows(df, _has_value(df["ROV1"]) & recovered.isna(),
                  "Receiver has a recovery ROV but no valid recovery time")
    _bad_rows(df, recovered.notna() & (recovered < deployed),
              "Recovery time is earlier than deployment")

    try:
        with closing(sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            conn.execute("BEGIN")
            allowed = _template_lines(conn, set(df["Line"].astype(int)))
            times_by_sl = _shot_times(conn, set().union(*allowed.values()))
    except (sqlite3.Error, TypeError, ValueError) as exc:
        if isinstance(exc, SPSTimestampError):
            raise
        raise SPSTimestampError("Could not read the source/shot/template data. "
                                "Check the active project database.") from exc

    # For each receiver deployment find the first eligible production shot on
    # ANY of its template lines. Binary search handles station-specific start times.
    limit = np.iinfo(np.int64).max
    best = np.full(len(df), limit, dtype=np.int64)
    dep_ns = deployed.astype("int64").to_numpy()
    rec_ns = recovered.astype("int64").to_numpy()
    rec_valid = recovered.notna().to_numpy()
    for rl, positions in df.groupby("Line", sort=False).indices.items():
        dep = dep_ns[positions]
        end = np.where(rec_valid[positions], rec_ns[positions], limit)
        earliest = np.full(len(positions), limit, dtype=np.int64)
        for sl in allowed[int(rl)]:
            ts = times_by_sl.get(sl)
            if ts is None or ts.size == 0:
                continue
            i = np.searchsorted(ts, dep, side="left")
            candidate = np.where(i < ts.size, ts[np.minimum(i, ts.size - 1)], limit)
            earliest = np.minimum(earliest, candidate)
        best[positions] = np.where(earliest <= end, earliest, limit)
    missing = pd.Series(best == limit, index=df.index)
    _bad_rows(df, missing, "No eligible production shot in shooting template and receiver deployment window")
    return pd.Series(pd.to_datetime(best, utc=True), index=df.index)


# SWL_SPS_DAY_NUMBERING_V1
def project_sps_start_year(start_project):
    """The stored survey start date, never the computer's current year."""
    try:
        # project_main.start_project is stored as ISO YYYY-MM-DD.
        value = str(start_project or "").strip()
        year = datetime.strptime(value, "%Y-%m-%d").year
        return str(year) if 1900 <= year <= 2200 else ""
    except (ValueError, TypeError):
        return ""


def resolve_sps_day_options(day_mode, start_year, start_project):
    """Resolve the explicit selection to a validated year (or None).

    No mode preserves existing API behavior, including the historical mixed-year
    safety check. Explicit calendar mode is the operator's chosen reset convention.
    """
    if day_mode is None:
        return None, start_year
    if day_mode not in ("continuous", "calendar"):
        raise SPSTimestampError("Invalid SPS day numbering mode.")
    if day_mode == "calendar":
        return day_mode, None

    year = str(start_year or "").strip() or project_sps_start_year(start_project)
    if len(year) != 4 or not year.isascii() or not year.isdigit() or not 1900 <= int(year) <= 2200:
        raise SPSTimestampError(
            "Continuous SPS numbering requires the original survey start year (1900–2200). "
            "Set the project start date or enter a year in SPS Export."
        )
    return day_mode, year


def sps_time_fields(timestamps, start_year=None, *, day_mode=None):
    """Format day and HHMMSS from the original UTC timestamps."""
    if day_mode not in (None, "continuous", "calendar"):
        raise SPSTimestampError("Invalid SPS day numbering mode.")
    if day_mode == "calendar":
        # Explicit non-SEG option; day 001 on every January 1, also in mixed-year selections.
        days = timestamps.dt.dayofyear
    elif start_year in (None, ""):
        if day_mode == "continuous":
            raise SPSTimestampError("Enter the original SPS survey start year.")
        # Legacy requests without an explicit mode must not silently reset across years.
        if timestamps.dt.year.nunique() > 1:
            raise SPSTimestampError(
                "Timestamps span calendar years. Enter SPS survey start year for continuous day count."
            )
        days = timestamps.dt.dayofyear
    else:
        try:
            year = int(start_year)
            if not 1900 <= year <= 2200:
                raise ValueError
            day0 = pd.Timestamp(datetime(year, 1, 1, tzinfo=timezone.utc))
        except (ValueError, TypeError, OverflowError) as exc:
            raise SPSTimestampError("Invalid SPS survey start year.") from exc
        days = (timestamps.dt.normalize() - day0).dt.days + 1
    if not days.between(1, 999).all():
        raise SPSTimestampError(
            "SPS day count is outside 001–999. Check the original survey start year."
        )
    return days.astype(int), timestamps.dt.hour.astype(int), timestamps.dt.minute.astype(int), timestamps.dt.second.astype(int)
