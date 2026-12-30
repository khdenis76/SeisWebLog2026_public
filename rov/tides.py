"""Project-specific UTC tide predictions and non-destructive SPS depth reduction."""
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from contextlib import closing
import math
import re
import sqlite3

import numpy as np
import pandas as pd

from .sps_timestamp import parse_utc, resolve_sps_timestamps, SPSTimestampError


class TideError(ValueError):
    pass


@dataclass(frozen=True)
class TidePrediction:
    latitude: float
    longitude: float
    interval_seconds: int
    samples: tuple  # (UTC Unix seconds, signed tide in metres)


def _utc_text(seconds):
    return datetime.fromtimestamp(seconds, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def parse_tide_file(raw):
    """Parse the supplied DD-MM-YYYY HH:MM Water Level format, requiring metres/UTC."""
    if len(raw) > 20 * 1024 * 1024:
        raise TideError("Tide file exceeds the 20 MB limit.")
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise TideError("Tide file must be UTF-8 or ASCII text.") from exc
    headers = {}
    samples = []
    interval = None
    started = False
    for n, line in enumerate(text.splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        if not started and re.fullmatch(r"Date/Time\s+Water Level", line, re.I):
            started = True
            continue
        if not started:
            match = re.fullmatch(r"(Latitude|Longitude|Units|Time Zone):\s*(.+)", line, re.I)
            if not match:
                raise TideError(f"Line {n}: unsupported tide header.")
            key = match[1].lower()
            if key in headers:
                raise TideError(f"Line {n}: duplicate tide header {key}.")
            headers[key] = match[2].strip()
            continue
        match = re.fullmatch(r"(\d{2}-\d{2}-\d{4})\s+(\d{2}:\d{2})(?::(\d{2}))?\s+([+-]?(?:\d+(?:\.\d*)?|\.\d+))", line)
        if not match:
            raise TideError(f"Line {n}: invalid tide date/time or water level.")
        try:
            stamp = datetime.strptime(f"{match[1]} {match[2]}:{match[3] or '00'}",
                                      "%d-%m-%Y %H:%M:%S").replace(tzinfo=timezone.utc)
            epoch, tide = int(stamp.timestamp()), float(match[4])
        except ValueError as exc:
            raise TideError(f"Line {n}: invalid tide date/time or water level.") from exc
        if not math.isfinite(tide):
            raise TideError(f"Line {n}: non-finite water level.")
        if samples:
            diff = epoch - samples[-1][0]
            if diff <= 0:
                raise TideError(f"Line {n}: dates must be strictly increasing (no duplicates).")
            if interval is None:
                interval = diff
            elif diff != interval:
                raise TideError(f"Line {n}: irregular interval or gap; expected {interval} seconds.")
        samples.append((epoch, tide))
    if not started or len(samples) < 2:
        raise TideError("No complete tide prediction series found.")
    if headers.get("units", "").lower() not in {"m", "metre", "metres", "meter", "meters"}:
        raise TideError("Tide file units must be metres.")
    if headers.get("time zone", "").upper() != "UTC":
        raise TideError("Tide file time zone must be UTC.")
    try:
        lat, lon = float(headers["latitude"]), float(headers["longitude"])
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise ValueError
    except (KeyError, ValueError) as exc:
        raise TideError("Invalid or missing latitude/longitude in the prediction file.") from exc
    return TidePrediction(lat, lon, interval, tuple(samples))


def parse_range(start, end):
    """Parse inclusive UTC bounds; naive browser datetime-local values mean UTC."""
    def parse(value, name):
        try:
            stamp = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            if stamp.microsecond:
                raise ValueError
            return int(stamp.timestamp())
        except (TypeError, ValueError, OverflowError, OSError) as exc:
            raise TideError(f"Enter a valid {name} UTC date and time (whole seconds).") from exc
    lo, hi = parse(start, "start"), parse(end, "end")
    if lo > hi:
        raise TideError("Start must be at or before end (UTC).")
    return lo, hi


class TideStore:
    """One project tide dataset, with transactional merge, replace and deletion."""

    def __init__(self, db_path):
        self.db_path = Path(db_path)

    def _connect(self, readonly=False):
        uri = self.db_path.resolve().as_uri() + ("?mode=ro" if readonly else "?mode=rw")
        conn = sqlite3.connect(uri, uri=True, timeout=30)
        conn.row_factory = sqlite3.Row
        return conn

    @staticmethod
    def _ensure_schema(conn):
        # Compatible with the original tide importer; no migration is needed.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS TidePrediction (
                epoch_seconds INTEGER PRIMARY KEY,
                water_level_m REAL NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS TidePredictionInfo (
                id INTEGER PRIMARY KEY CHECK(id=1),
                filename TEXT NOT NULL,
                latitude REAL NOT NULL,
                longitude REAL NOT NULL,
                vertical_datum TEXT NOT NULL,
                timezone TEXT NOT NULL,
                units TEXT NOT NULL,
                interval_seconds INTEGER NOT NULL,
                first_epoch INTEGER NOT NULL,
                last_epoch INTEGER NOT NULL,
                sample_count INTEGER NOT NULL,
                minimum_m REAL NOT NULL,
                maximum_m REAL NOT NULL,
                imported_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)

    @staticmethod
    def _info(conn):
        table = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='TidePredictionInfo'").fetchone()
        if not table:
            return None
        row = conn.execute("SELECT * FROM TidePredictionInfo WHERE id=1").fetchone()
        if row is None:
            return None
        info = dict(row)
        info["start_utc"] = _utc_text(info["first_epoch"])
        info["end_utc"] = _utc_text(info["last_epoch"])
        return info

    @staticmethod
    def _series_stats(conn, interval):
        """Compute actual data coverage, allowing whole missing sample intervals."""
        row = conn.execute("""
            SELECT COUNT(*) AS n, MIN(epoch_seconds) AS lo, MAX(epoch_seconds) AS hi,
                   MIN(water_level_m) AS low, MAX(water_level_m) AS high
            FROM TidePrediction
        """).fetchone()
        times = [val[0] for val in conn.execute(
            "SELECT epoch_seconds FROM TidePrediction ORDER BY epoch_seconds")]
        gap_count, missing, irregular = 0, 0, 0
        examples = []
        for a, b in zip(times, times[1:]):
            diff = b - a
            if interval <= 0 or diff % interval != 0:
                irregular += 1
                continue
            if diff > interval:
                gap_count += 1
                absent = diff // interval - 1
                missing += absent
                if len(examples) < 5:
                    examples.append({"start_utc": _utc_text(a + interval),
                                     "end_utc": _utc_text(b - interval), "missing_samples": absent})
        return {
            "sample_count": row["n"], "first_epoch": row["lo"], "last_epoch": row["hi"],
            "minimum_m": row["low"], "maximum_m": row["high"], "gap_count": gap_count,
            "missing_samples": missing, "irregular_intervals": irregular, "gap_examples": examples,
        }

    @classmethod
    def _status(cls, conn):
        info = cls._info(conn)
        if not info:
            return None
        stats = cls._series_stats(conn, info["interval_seconds"])
        info["metadata_consistent"] = all(info[k] == stats[k] for k in
            ("sample_count", "first_epoch", "last_epoch", "minimum_m", "maximum_m"))
        info.update(stats)
        if stats["sample_count"]:
            info["start_utc"], info["end_utc"] = _utc_text(stats["first_epoch"]), _utc_text(stats["last_epoch"])
        else:
            info["start_utc"] = info["end_utc"] = None
        return info

    def status(self):
        with closing(self._connect(readonly=True)) as conn:
            conn.execute("BEGIN")
            return self._status(conn)

    @classmethod
    def _refresh_info(cls, conn, *, filename=None, prediction=None):
        """After mutation, atomically rebuild summary; keep prior provenance on deletion."""
        old = cls._info(conn)
        interval = prediction.interval_seconds if prediction else old["interval_seconds"]
        row = conn.execute("""
            SELECT COUNT(*), MIN(epoch_seconds), MAX(epoch_seconds), MIN(water_level_m), MAX(water_level_m)
            FROM TidePrediction
        """).fetchone()
        n, first, last, low, high = row
        if n == 0:
            conn.execute("DELETE FROM TidePredictionInfo")
            return None
        if prediction:
            conn.execute("""
                INSERT INTO TidePredictionInfo (
                    id, filename, latitude, longitude, vertical_datum, timezone, units,
                    interval_seconds,first_epoch,last_epoch,sample_count,minimum_m,maximum_m,imported_at
                ) VALUES (1,?,?,?,'MSL','UTC','m',?,?,?,?,?,?,CURRENT_TIMESTAMP)
                ON CONFLICT(id) DO UPDATE SET
                    filename=excluded.filename, latitude=excluded.latitude,
                    longitude=excluded.longitude, vertical_datum=excluded.vertical_datum,
                    timezone=excluded.timezone, units=excluded.units,
                    interval_seconds=excluded.interval_seconds, first_epoch=excluded.first_epoch,
                    last_epoch=excluded.last_epoch, sample_count=excluded.sample_count,
                    minimum_m=excluded.minimum_m, maximum_m=excluded.maximum_m,
                    imported_at=excluded.imported_at
            """, (Path(filename).name, prediction.latitude, prediction.longitude,
                  interval, first, last, n, low, high))
        else:
            conn.execute("""
                UPDATE TidePredictionInfo SET first_epoch=?,last_epoch=?,
                    sample_count=?,minimum_m=?,maximum_m=? WHERE id=1
            """, (first, last, n, low, high))
        return cls._status(conn)

    def upload(self, raw, filename, datum="MSL", replace=False, *, mode=None, return_counts=False):
        """Default preserves legacy behavior; mode=merge/upsert or replace is explicit."""
        if str(datum).strip().upper() != "MSL":
            raise TideError("Confirm that the prediction water levels are relative to MSL.")
        mode = mode or ("replace" if replace else "new")
        if mode not in {"new", "merge", "replace"}:
            raise TideError("Unknown tide import mode.")
        prediction = parse_tide_file(raw)
        samples = prediction.samples
        with closing(self._connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            self._ensure_schema(conn)
            old = self._info(conn)
            # Do not unknowingly merge orphaned records from a manually damaged database.
            existing_count = conn.execute("SELECT COUNT(*) FROM TidePrediction").fetchone()[0]
            if mode == "new" and (old or existing_count):
                raise TideError("A tide prediction already exists. Choose Merge or Replace.")
            if mode == "merge" and existing_count and (not old or old["sample_count"] != existing_count):
                raise TideError("Stored tide metadata does not match the data. Use Replace with a verified prediction.")
            if mode == "merge" and old and existing_count:
                if old["vertical_datum"] != "MSL" or old["timezone"] != "UTC" or old["units"] != "m":
                    raise TideError("Existing tide data must be MSL, metres and UTC before merge.")
                # Tiny tolerance allows textual numeric formatting only, not another site.
                if abs(old["latitude"] - prediction.latitude) > 1e-6 or abs(old["longitude"] - prediction.longitude) > 1e-6:
                    raise TideError("Prediction location differs from the active dataset. Merge refused; use Replace only if intended.")
                if old["interval_seconds"] != prediction.interval_seconds:
                    raise TideError("Sampling intervals differ. Merge refused; use a prediction with the same interval.")
                if (samples[0][0] - old["first_epoch"]) % prediction.interval_seconds:
                    raise TideError("Prediction timestamps are not on the existing UTC sample grid.")
                checks = self._status(conn)
                if not checks["metadata_consistent"] or checks["irregular_intervals"]:
                    raise TideError("Stored tide data has inconsistent metadata or sample alignment. Reload a verified prediction.")
            removed = 0
            if mode == "replace":
                removed = existing_count
                conn.execute("DELETE FROM TidePrediction")
            old_values = dict(conn.execute(
                "SELECT epoch_seconds,water_level_m FROM TidePrediction WHERE epoch_seconds BETWEEN ? AND ?",
                (samples[0][0], samples[-1][0])).fetchall())
            added = sum(t not in old_values for t, _ in samples)
            updated = sum(t in old_values and old_values[t] != v for t, v in samples)
            unchanged = len(samples) - added - updated
            conn.executemany("""
                INSERT INTO TidePrediction(epoch_seconds,water_level_m) VALUES (?,?)
                ON CONFLICT(epoch_seconds) DO UPDATE SET water_level_m=excluded.water_level_m
                WHERE TidePrediction.water_level_m IS NOT excluded.water_level_m
            """, samples)
            info = self._refresh_info(conn, filename=filename, prediction=prediction)
            counts = {"added": added, "updated": updated, "unchanged": unchanged, "deleted": removed}
            return (info, counts) if return_counts else info

    def delete(self, *, start=None, end=None, all_records=False):
        bounds = None if all_records else parse_range(start, end)
        with closing(self._connect()) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            if not self._info(conn):
                return None, 0
            if all_records:
                cur = conn.execute("DELETE FROM TidePrediction")
            else:
                cur = conn.execute("DELETE FROM TidePrediction WHERE epoch_seconds BETWEEN ? AND ?", bounds)
            count = cur.rowcount
            return self._refresh_info(conn), count

    def chart(self, start=None, end=None, *, max_points=200000):
        with closing(self._connect(readonly=True)) as conn:
            conn.execute("BEGIN")
            info = self._info(conn)
            if not info:
                return {"x": [], "y": [], "sample_count": 0}
            bounds = parse_range(start, end) if start or end else (info["first_epoch"], info["last_epoch"])
            samples = conn.execute("""
                SELECT epoch_seconds,water_level_m FROM TidePrediction
                WHERE epoch_seconds BETWEEN ? AND ? ORDER BY epoch_seconds LIMIT ?
            """, (*bounds, max_points + 1)).fetchall()
            if len(samples) > max_points:
                raise TideError(f"Chart range exceeds {max_points:,} samples. Select a shorter date range or export CSV.")
            x, y = [], []
            prev = None
            for t, v in samples:
                if prev is not None and t - prev != info["interval_seconds"]:
                    # Null separates the two observed intervals on the Plotly trace.
                    x.append(_utc_text(prev + (t - prev) // 2))
                    y.append(None)
                x.append(_utc_text(t))
                y.append(v)
                prev = t
            return {"x": x, "y": y, "sample_count": len(samples)}

    def csv_rows(self):
        """Stream the entire active dataset in chronological order."""
        yield ("DateTimeUTC", "WaterLevel_m")
        with closing(self._connect(readonly=True)) as conn:
            conn.execute("BEGIN")
            if self._info(conn):
                for t, v in conn.execute("SELECT epoch_seconds,water_level_m FROM TidePrediction ORDER BY epoch_seconds"):
                    yield (_utc_text(t), v)

    def interpolate(self, timestamps):
        """Interpolate only between adjacent expected UTC samples. Exact samples
        remain valid at either side of a gap; never extrapolate or bridge gaps."""
        stamps = parse_utc(timestamps)
        if stamps.isna().any():
            raise TideError("One or more selected SPS tide reference timestamps are invalid.")
        with closing(self._connect(readonly=True)) as conn:
            conn.execute("BEGIN")
            info = self._info(conn)
            if not info:
                raise TideError("No tide prediction is loaded. Open Preplot & Shapes > Tides and upload a tide file before SPS export.")
            if info["vertical_datum"] != "MSL":
                raise TideError("The active tide prediction is not confirmed as MSL.")
            samples = np.asarray(conn.execute(
                "SELECT epoch_seconds,water_level_m FROM TidePrediction ORDER BY epoch_seconds"
            ).fetchall(), dtype=float)
        if len(samples) != info["sample_count"] or len(samples) == 0:
            raise TideError("Stored tide prediction is incomplete. Reload the file in Preplot & Shapes > Tides.")
        times = samples[:, 0]
        interval = info["interval_seconds"]
        if (times[0] != info["first_epoch"] or times[-1] != info["last_epoch"]
                or interval <= 0 or not np.all(np.diff(times) % interval == 0)
                or not np.isfinite(samples[:, 1]).all()):
            raise TideError("Stored tide prediction has inconsistent timestamps or levels. Reload the file in Preplot & Shapes > Tides.")
        query = np.asarray([x.value / 1e9 for x in stamps], dtype=float)
        outside = (query < times[0]) | (query > times[-1])
        if np.any(outside):
            example = stamps.iloc[np.flatnonzero(outside)[0]].strftime("%Y-%m-%d %H:%M:%S UTC")
            raise TideError(
                f"SPS export cancelled: {int(outside.sum())} selected tide reference timestamp(s) outside tide coverage. "
                f"Example: {example}. Loaded period: {info['start_utc']} to {info['end_utc']} UTC. "
                "Open Preplot & Shapes > Tides and upload or merge new tide data covering the requested times."
            )
        right = np.searchsorted(times, query, side="left")
        safe_right = np.minimum(right, len(times) - 1)
        exact = times[safe_right] == query
        left = np.maximum(safe_right - 1, 0)
        gap = ~exact & ((times[safe_right] - times[left]) != interval)
        if np.any(gap):
            i = np.flatnonzero(gap)[0]
            example = stamps.iloc[i].strftime("%Y-%m-%d %H:%M:%S UTC")
            raise TideError(
                f"SPS export cancelled: {int(gap.sum())} selected tide reference timestamp(s) in a missing/deleted interval. "
                f"Example: {example}; surrounding samples {_utc_text(times[left[i]])} and "
                f"{_utc_text(times[safe_right[i]])} UTC. "
                "Open Preplot & Shapes > Tides and upload or merge the missing tide data."
            )
        return pd.Series(np.interp(query, times, samples[:, 1]), index=stamps.index), info

def correct_sps_depths(db_path, df, *, scope="none", tide_time_source="deployment",
                       timestamp_source="deployment"):
    """Return positive metre depths and correction metadata; never modify DSR/REC_DB.

    Positive tide means water is above MSL: depth_MSL = abs(raw_depth) - tide.
    DepthFromDSR identifies the actual depth origin, including REC_DB fallbacks.
    """
    if scope not in {"none", "dsr_only", "recdb_only", "all"}:
        raise TideError("Unknown tide correction scope.")
    raw_depths = pd.to_numeric(df["Z"], errors="coerce").abs()
    if scope == "none":
        return raw_depths, {"scope": "none", "corrected_count": 0}
    if tide_time_source not in {"deployment", "first_shot", "recovery"}:
        raise TideError("Unknown tide reference time.")
    # A distinct boolean mask is used for the source of the actual depth, not
    # just the requested coordinate mode (REC_DB may fall back to DSR).
    is_dsr = df["DepthFromDSR"].astype(bool)
    mask = is_dsr if scope == "dsr_only" else ~is_dsr if scope == "recdb_only" else pd.Series(True,index=df.index)
    if not mask.any():
        raise TideError("No exported depths match the selected tide correction scope.")
    selected = df.loc[mask].copy()
    depth = raw_depths.loc[mask]
    invalid = depth.isna() | ~np.isfinite(depth) | (depth <= 0)
    if invalid.any():
        raise TideError(f"{int(invalid.sum())} selected raw depth(s) are missing, zero or invalid. Tide correction cancelled.")
    if tide_time_source == timestamp_source and "SPS_TS" in df.columns:
        ts = selected["SPS_TS"]
    else:
        ts = resolve_sps_timestamps(db_path, selected, tide_time_source)
    level, info = TideStore(db_path).interpolate(ts)
    # The exported SPS time can differ from the selected tide lookup time.
    # Require coverage for both for corrected receivers, as requested; only
    # the chosen tide reference is used to calculate the correction.
    if tide_time_source != timestamp_source and "SPS_TS" in selected.columns:
        sps_times = parse_utc(selected["SPS_TS"])
        if sps_times.isna().any():
            raise TideError("SPS export cancelled: invalid exported SPS timestamp.")
        sps_epoch = np.asarray([x.value / 1e9 for x in sps_times], dtype=float)
        outside = (sps_epoch < info["first_epoch"]) | (sps_epoch > info["last_epoch"])
        if np.any(outside):
            example = sps_times.iloc[np.flatnonzero(outside)[0]].strftime("%Y-%m-%d %H:%M:%S UTC")
            raise TideError(
                f"SPS export cancelled: {int(outside.sum())} SPS record timestamp(s) outside tide coverage. "
                f"Example: {example}. Loaded period: {info['start_utc']} to {info['end_utc']} UTC. "
                "Open Preplot & Shapes > Tides and upload or merge new tide data covering the requested times."
            )
    corrected = depth - level
    if (corrected < 0).any():
        raise TideError("Tide correction would result in a negative water depth. Check the depth datum.")
    result = raw_depths.copy()
    result.loc[mask] = corrected
    return result, {
        "scope": scope, "time_source": tide_time_source,
        "corrected_count": int(mask.sum()), "uncorrected_count": int((~mask).sum()),
        "dsr_corrected": int((mask & is_dsr).sum()), "recdb_corrected": int((mask & ~is_dsr).sum()),
        "min_tide_m": float(level.min()), "max_tide_m": float(level.max()),
        "datum": "MSL", "file": info["filename"],
    }
