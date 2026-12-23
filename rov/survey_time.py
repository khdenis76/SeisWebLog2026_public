"""Explicit survey timestamp parsing.

Naive survey timestamps are UTC. Slash dates are day/month/year (not US).
Keep microsecond precision and convert explicitly zoned values to UTC.
"""
from datetime import datetime, timezone
import re

_DAY_FIRST = re.compile(r"^(\d{1,2})([/\-])(\d{1,2})\2(\d{4})(?=$|[ T])")
_YEAR_SLASH = re.compile(r"^(\d{4})/(\d{1,2})/(\d{1,2})(?=$|[ T])")
_MISSING = {"", "nan", "nat", "null", "none", "<na>"}


def parse_survey_timestamp(value):
    """Return a timezone-naive UTC datetime, or None for missing/invalid values."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if str(value).lower() == "nat":
            return None
        dt = value
    else:
        text = str(value).strip()
        if text.lower() in _MISSING:
            return None
        match = _DAY_FIRST.match(text)
        if match:
            day, _, month, year = match.groups()
            text = f"{int(year):04d}-{int(month):02d}-{int(day):02d}" + text[match.end():]
        else:
            match = _YEAR_SLASH.match(text)
            if match:
                year, month, day = match.groups()
                text = f"{int(year):04d}-{int(month):02d}-{int(day):02d}" + text[match.end():]
        if text.endswith(("Z", "z")):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except (TypeError, ValueError, OverflowError):
            return None
    try:
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except (ValueError, OverflowError):
        return None


def normalize_timestamp(value):
    """Chronologically sortable, SQLite-compatible UTC timestamp; NULL if invalid."""
    parsed = parse_survey_timestamp(value)
    return parsed.isoformat(sep=" ", timespec="microseconds") if parsed is not None else None


def normalize_import_timestamp(value):
    """Normalize valid times; retain malformed nonempty source text for diagnosis."""
    text = "" if value is None else str(value).strip()
    if text.lower() in _MISSING:
        return None
    normalized = normalize_timestamp(value)
    return normalized if normalized is not None else text


def timestamp_epoch(value):
    parsed = parse_survey_timestamp(value)
    if parsed is None:
        return None
    return (parsed - datetime(1970, 1, 1)).total_seconds()


def register_survey_time(conn):
    """Connection-local SQL functions; never register a persistent expression index."""
    conn.create_function("swl_iso_time", 1, normalize_timestamp, deterministic=True)
    conn.create_function("swl_epoch_time", 1, timestamp_epoch, deterministic=True)
