"""Transactional, streaming smart H26 SHOT import, scoped by nav_line_code."""
from __future__ import annotations

import csv
import hashlib
import math
import os
import re
import sqlite3
from dataclasses import dataclass

# File_FK is provenance, not shot content. Keep all other stored shot values,
# including the fields derived from the active mask and sequence assignment.
COLUMNS = (
    "sail_line", "shot_station", "shot_index", "shot_status", "nav_line_code",
    "nav_line", "attempt", "seq", "post_point_code", "fire_code",
    "gun_depth", "water_depth", "shot_x", "shot_y", "shot_day", "shot_hour",
    "shot_minute", "shot_second", "shot_microsecond", "shot_year", "vessel",
    "array_id", "source_id", "nav_station", "shot_group_id", "elevation", "Seq_FK",
)
COL_SQL = ", ".join(COLUMNS)
INSERT_SQL = (
    "INSERT INTO SHOT_TABLE (" + COL_SQL + ", File_FK) VALUES (" +
    ",".join("?" for _ in range(len(COLUMNS) + 1)) + ")"
)
CODE_IDX = 4
STATION_IDX = 23
MOD_MASK = (1 << 256) - 1
CACHE = "SWLShotLineFingerprintV1"
TRIGGERS = {
    "swl_shot_fp_v1_insert": ("INSERT", "NEW"),
    "swl_shot_fp_v1_update": ("UPDATE", "NEW"),
    "swl_shot_fp_v1_delete": ("DELETE", "OLD"),
}
COUNT_RE = re.compile(r"^H26\s+Number of shot records:\s*([0-9]+)\s*$", re.I)
HEADER_RE = re.compile(r"^[Hh][0-9]{2}(?:\s|$)")


@dataclass
class Fingerprint:
    count: int = 0
    digest_sum: int = 0
    byte_start: int = 0
    byte_end: int = 0
    first_station: int | None = None
    last_station: int | None = None

    def add(self, values, start=0, end=0):
        # Hash every typed stored field. Modular addition of 256-bit row hashes
        # is independent of order and retains multiplicity (unlike XOR).
        digest = hashlib.blake2b(repr(tuple(values)).encode("utf-8"),
                                 digest_size=32, person=b"SWL-shot-v1").digest()
        self.digest_sum = (self.digest_sum + int.from_bytes(digest, "big")) & MOD_MASK
        station = values[STATION_IDX]
        if not self.count:
            self.byte_start = start
            self.first_station = self.last_station = station
        else:
            if station is not None:
                if self.first_station is None or station < self.first_station:
                    self.first_station = station
                if self.last_station is None or station > self.last_station:
                    self.last_station = station
        self.count += 1
        self.byte_end = end

    @property
    def checksum(self):
        return f"{self.digest_sum:064x}"

    @property
    def key(self):
        return self.count, self.checksum

    def ranges(self):
        return {
            "byte_start": self.byte_start, "byte_end": self.byte_end,
            "first_nav_station": self.first_station, "last_nav_station": self.last_station,
            "row_count": self.count, "checksum": self.checksum,
        }


def _chunks(items, size=300):
    items = list(items)
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _ensure_cache(conn):
    # Never executescript: it implicitly commits an active sqlite transaction.
    conn.execute(f"""CREATE TABLE IF NOT EXISTS {CACHE} (
        nav_line_code TEXT PRIMARY KEY, row_count INTEGER NOT NULL,
        checksum TEXT NOT NULL
    ) WITHOUT ROWID""")
    present = {r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='SHOT_TABLE'")}
    if not set(TRIGGERS).issubset(present):
        # If SHOT_TABLE was recreated, the old triggers disappear. Discard the
        # cache; its old fingerprints cannot be trusted.
        conn.execute(f"DELETE FROM {CACHE}")
    for name, (event, image) in TRIGGERS.items():
        old = (f"DELETE FROM {CACHE} WHERE nav_line_code = OLD.nav_line_code;"
               if event == "UPDATE" else "")
        conn.execute(f"""CREATE TRIGGER IF NOT EXISTS {name}
            AFTER {event} ON SHOT_TABLE BEGIN
            DELETE FROM {CACHE} WHERE nav_line_code = {image}.nav_line_code;
            {old}
            END""")


def _write_cache(conn, entries):
    conn.executemany(f"""INSERT INTO {CACHE}(nav_line_code,row_count,checksum)
        VALUES (?, ?, ?) ON CONFLICT(nav_line_code) DO UPDATE SET
        row_count=excluded.row_count, checksum=excluded.checksum""", entries)


def _current_fingerprints(conn, codes):
    """Cache miss reads actual SQLite data once, without per-shot queries."""
    found = {}
    for group in _chunks(sorted(codes)):
        bind = ",".join("?" for _ in group)
        for code, count, checksum in conn.execute(
            f"SELECT nav_line_code,row_count,checksum FROM {CACHE} WHERE nav_line_code IN ({bind})", group
        ):
            found[code] = (count, checksum)
    missing = sorted(set(codes) - found.keys())
    baseline_rows = 0
    for group in _chunks(missing):
        accum = {code: Fingerprint() for code in group}
        bind = ",".join("?" for _ in group)
        for row in conn.execute(f"SELECT {COL_SQL} FROM SHOT_TABLE WHERE nav_line_code IN ({bind})", group):
            values = tuple(row)
            accum[values[CODE_IDX]].add(values)
            baseline_rows += 1
        for code, item in accum.items():
            found[code] = item.key
        _write_cache(conn, ((code, item.count, item.checksum) for code, item in accum.items()))
    return found, baseline_rows


def _int(v):
    return int(v) if v else None


def _float(v):
    if not v:
        return None
    number = float(v)
    if not math.isfinite(number):
        raise ValueError("non-finite numeric value")
    return 0.0 if number == 0 else number


def _decode(row, sd, seq_cache, nav_cache):
    # Validated H26 format, mirroring SourceData._parse_shot_csv_row.
    # Strip field padding but preserve meaningful identifiers.
    r = [x.strip() for x in row[:22]]
    if len(r) != 22:
        raise ValueError("expected 22 H26 columns")
    code = r[18]
    if code not in nav_cache:
        nav_line, attempt, seq = sd.decode_nav_line(code)
        if nav_line is None or seq is None:
            raise ValueError(f"invalid nav_line_code {code!r} for Sail Line Mask {sd._shot_nav_mask!r}")
        nav_cache[code] = (nav_line, str(attempt or ""), seq, seq_cache.get(seq))
    line, att, seq, seq_fk = nav_cache[code]
    parts = r[0].split()
    sail = _int(parts[1] if len(parts) == 2 and parts[0].upper() == "S" else r[0])
    station = _int(r[1])
    nav_station = _int(r[19])
    if sail is None or station is None or nav_station is None:
        raise ValueError("missing sail line or shot station")
    ppc = r[4].upper()
    return (
        sail, station, _int(r[2]), _int(r[3]), code, line, att, seq,
        ppc, ppc[:1], _float(r[5]), _float(r[6]), _float(r[7]), _float(r[8]),
        _int(r[9]), _int(r[10]), _int(r[11]), _int(r[12]), _int(r[13]),
        _int(r[14]), r[15] or None, r[16] or None, _int(r[17]), nav_station,
        _int(r[20]), _float(r[21]), seq_fk,
    )


def _records(file_obj, name, sd, seq_cache, nav_cache, wanted=None):
    """Yield physical byte offsets and parsed rows. Second pass skips decoding
    records for unaffected lines; the first pass validates every row."""
    file_obj.seek(0)
    declared = None
    count = 0
    total = 0
    while True:
        start = file_obj.tell()
        raw = file_obj.readline()
        if not raw:
            break
        total += 1
        end = file_obj.tell()
        try:
            text = raw if isinstance(raw, str) else raw.decode("utf-8")
            if total == 1:
                text = text.lstrip("\ufeff")
            text = text.strip()
            if not text:
                continue
            if HEADER_RE.match(text):
                m = COUNT_RE.match(text)
                if m:
                    n = int(m.group(1))
                    if declared is not None and declared != n:
                        raise ValueError("conflicting H26 shot counts")
                    declared = n
                continue
            row = next(csv.reader([text], delimiter=",", skipinitialspace=True, strict=True))
            if len(row) < 22:
                raise ValueError("expected at least 22 H26 columns; extract ZIP files before upload")
            count += 1
            if wanted is not None and row[18].strip() not in wanted:
                continue
            yield start, end, _decode(row, sd, seq_cache, nav_cache)
        except (UnicodeError, ValueError, csv.Error, OverflowError) as exc:
            raise ValueError(f"{name}, row {total}: {exc}; smart import cancelled.") from exc
    if declared is not None and count != declared:
        raise ValueError(f"{name}: header declares {declared} shots, but read {count}; smart import cancelled.")
    if count == 0:
        raise ValueError(f"{name}: no valid SHOT records; smart import cancelled.")


def load_shot_table_smart(sd, uploaded_file, *, conn, chunk_size=20000,
                          track_line_bytes=True, restore_deleted_lines=False,
                          seen_codes=None, debug=True):
    """Called from source_upload_files, inside its existing BEGIN IMMEDIATE.

    Complete lines are authoritative. The scan uses O(number of sail lines)
    memory plus a bounded insert batch. A second pass inserts changed rows only.
    """
    if not conn.in_transaction:
        raise RuntimeError("Smart SHOT import requires an active transaction.")
    sd.load_shot_nav_mask(conn=conn)
    if not sd.seq_ranges:
        sd.load_sequence_mapping(conn=conn)
    # Resolve the mapping lazily for encountered sequences via SourceData.
    # Construct the cache with the same range precedence as the existing import.
    seq_cache = {}
    for first, last, seq_id, _ in sd.seq_ranges:
        for s in range(int(first), int(last) + 1):
            seq_cache[s] = seq_id
    name = os.path.basename(getattr(uploaded_file, "name", str(uploaded_file)))
    f = getattr(uploaded_file, "file", uploaded_file)
    nav_cache = {}
    incoming = {}
    for start, end, values in _records(f, name, sd, seq_cache, nav_cache):
        code = values[CODE_IDX]
        item = incoming.get(code)
        if item is None:
            item = incoming[code] = Fingerprint()
        item.add(values, start, end)
    file_end = f.tell()
    if seen_codes is not None:
        overlap = set(incoming).intersection(seen_codes)
        if overlap:
            raise ValueError("Smart import cancelled: multiple uploaded files contain the same "
                             "sail line (" + ", ".join(sorted(overlap)[:5]) +
                             "). Upload one complete snapshot or non-overlapping files.")
        seen_codes.update(incoming)
    deleted = sd.list_deleted_shot_lines(conn=conn)
    skipped = set(incoming).intersection(deleted) if not restore_deleted_lines else set()
    active = set(incoming) - skipped
    _ensure_cache(conn)
    current, baseline_rows = _current_fingerprints(conn, active)
    unchanged = {code for code in active if incoming[code].key == current[code]}
    # Explicit restore must remove the manual-deletion marker even if there is
    # unexpectedly already an exact copy of the line in SHOT_TABLE.
    restored = active.intersection(deleted)
    changed = active - unchanged
    new = {code for code in changed if current[code][0] == 0}
    replaced = changed - new
    skipped_shots = sum(incoming[code].count for code in skipped)
    unchanged_shots = sum(incoming[code].count for code in unchanged)
    replaced_shots = sum(current[code][0] for code in replaced)
    if debug:
        print(f"[SHOT SMART] {name}: new {len(new)}, modified {len(replaced)}, "
              f"unchanged {len(unchanged)}, manually deleted {len(skipped)}, "
              f"baseline rows read {baseline_rows}", flush=True)

    previous = sd.get_latest_stfile(name, conn=conn)
    stfile_id = sd.insert_stfile_record(uploaded_file, conn=conn, previous=previous,
                                      start_byte=0, import_mode="smart")
    # Record original upload, not a synthetic subset. All writes, including
    # history and cache, roll back together if the upload or QC refresh fails.
    for group in _chunks(sorted(replaced)):
        bind = ",".join("?" for _ in group)
        removed = conn.execute(f"DELETE FROM SHOT_TABLE WHERE nav_line_code IN ({bind})", group).rowcount
        if removed != sum(current[code][0] for code in group):
            raise RuntimeError("SHOT records changed during replacement; smart import cancelled.")
    inserted = 0
    verify = {}
    if changed:
        batch = []
        for start, end, values in _records(f, name, sd, seq_cache, nav_cache, wanted=changed):
            code = values[CODE_IDX]
            item = verify.get(code)
            if item is None:
                item = verify[code] = Fingerprint()
            item.add(values)
            batch.append(values + (stfile_id,))
            if len(batch) >= chunk_size:
                try:
                    conn.executemany(INSERT_SQL, batch)
                except sqlite3.IntegrityError as exc:
                    raise ValueError("Duplicate or invalid SHOT key in changed lines; smart import cancelled.") from exc
                inserted += len(batch)
                batch.clear()
        if batch:
            try:
                conn.executemany(INSERT_SQL, batch)
            except sqlite3.IntegrityError as exc:
                raise ValueError("Duplicate or invalid SHOT key in changed lines; smart import cancelled.") from exc
            inserted += len(batch)
        if set(verify) != changed or any(verify[c].key != incoming[c].key for c in changed):
            raise ValueError("SHOT file changed between scan and import; smart import cancelled.")
        _write_cache(conn, ((code, incoming[code].count, incoming[code].checksum)
                            for code in changed))
    if restored:
        for group in _chunks(sorted(restored)):
            sd.unmark_shot_lines_deleted(group, conn=conn)
    # Rebuild missing summary rows too, e.g. when enabling smart mode on a
    # project where the summary table was only just created.
    summary_present = set()
    for group in _chunks(sorted(unchanged)):
        bind = ",".join("?" for _ in group)
        summary_present.update(r[0] for r in conn.execute(
            f"SELECT nav_line_code FROM SHOT_LineSummary WHERE nav_line_code IN ({bind})", group))
    refresh = changed | (unchanged - summary_present) | restored
    if track_line_bytes:
        sd.save_stfile_line_ranges(stfile_id, {code: incoming[code].ranges() for code in active}, conn=conn)
    sd.finalize_stfile_record(stfile_id, end_byte=file_end,
        row_count=sum(incoming[code].count for code in active),
        inserted_count=inserted, duplicate_count=0, changed_lines_count=len(changed), conn=conn)
    return {
        "stfile_id": stfile_id, "file_name": name, "import_mode": "smart",
        "start_byte": 0, "end_byte": file_end, "inserted": inserted, "duplicates": 0,
        "metadata_repaired": 0, "unparsed_nav_rows": 0, "skipped_deleted": skipped_shots,
        "restored_deleted": len(restored), "replaced_lines": len(replaced),
        "replaced_shots": replaced_shots, "new_lines": len(new),
        "unchanged_lines": len(unchanged), "unchanged_shots": unchanged_shots,
        "baseline_rows": baseline_rows, "changed_lines": sorted(changed),
        "refresh_lines": sorted(refresh), "deleted_lines": [],
        "tracked_lines": len(active) if track_line_bytes else 0,
    }
