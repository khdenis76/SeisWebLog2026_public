"""ROV V1 additive database migration and safe Black Box CSV preparation."""
from __future__ import annotations

import hashlib
import json
import math
from contextlib import closing
import sqlite3

import pandas as pd

from rov.bbox_dop_qc import resolve_csv_mapping
from rov.survey_time import normalize_timestamp, register_survey_time


def ensure_indexes(conn):
    """Call before a write transaction. Never replace or drop user data."""
    cols = {r[1] for r in conn.execute("PRAGMA table_info(BlackBox)")}
    if cols and "TimeStampUTC" not in cols:
        conn.execute('ALTER TABLE BlackBox ADD COLUMN TimeStampUTC TEXT')
    if cols:
        conn.execute('CREATE INDEX IF NOT EXISTS ix_swl_bbox_utc ON BlackBox(TimeStampUTC)')
        conn.execute('CREATE INDEX IF NOT EXISTS ix_swl_bbox_file_utc ON BlackBox(File_FK, TimeStampUTC)')
        # Old/external writers may change raw times. A stale shadow is worse
        # than a NULL (the latter safely uses the legacy conversion path).
        conn.execute("""CREATE TRIGGER IF NOT EXISTS swl_bbox_utc_invalidate
            AFTER UPDATE OF TimeStamp ON BlackBox
            WHEN NEW.TimeStamp IS NOT OLD.TimeStamp AND NEW.TimeStampUTC IS OLD.TimeStampUTC
            BEGIN UPDATE BlackBox SET TimeStampUTC=NULL WHERE ID=NEW.ID; END""")
        conn.execute("""CREATE TABLE IF NOT EXISTS SWL_ROV_BBoxImports (
            File_FK INTEGER PRIMARY KEY REFERENCES BlackBox_Files(ID) ON DELETE CASCADE,
            Sha256 TEXT NOT NULL, MappingHash TEXT NOT NULL, RowCount INTEGER NOT NULL,
            Revision INTEGER NOT NULL DEFAULT 1, ImportedAt TEXT DEFAULT CURRENT_TIMESTAMP
        )""")
    for table, columns, name in (
        ("RLPreplot", ("Line","Tier"), "ix_swl_rl_line_tier"),
        ("REC_DB", ("Preplot_FK",), "ix_swl_rec_preplot"),
        ("DSR", ("Day","ROV"), "ix_swl_dsr_day_rov"),
        ("DSR", ("Day1","ROV1"), "ix_swl_dsr_day1_rov1"),
    ):
        have = {r[1].casefold() for r in conn.execute(f"PRAGMA table_info({table})")}
        if all(c.casefold() in have for c in columns):
            conn.execute(f'CREATE INDEX IF NOT EXISTS {name} ON {table}({",".join(columns)})')


def prepare_database(db_path, *, backfill=False, progress=None):
    """Explicit, idempotent migration. Raw TimeStamp and all source rows survive."""
    with closing(sqlite3.connect(str(db_path), timeout=30)) as conn:
        register_survey_time(conn)
        conn.execute("PRAGMA foreign_keys=ON")
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            ensure_indexes(conn)
        if not backfill or not conn.execute("PRAGMA table_info(BlackBox)").fetchall():
            return 0, 0
        last_id = -1
        valid = invalid = 0
        while True:
            # Batch commit, resumable, no persistent UDF-based indexes.
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                rows = conn.execute("""SELECT ID,TimeStamp FROM BlackBox
                    WHERE ID>? AND TimeStampUTC IS NULL ORDER BY ID LIMIT 25000""",
                    (last_id,)).fetchall()
                if not rows:
                    break
                prepared = [(normalize_timestamp(t), i) for i,t in rows]
                conn.executemany("UPDATE BlackBox SET TimeStampUTC=? WHERE ID=? AND TimeStampUTC IS NULL",
                                 [(t,i) for t,i in prepared if t is not None])
                valid += sum(t is not None for t,_ in prepared)
                invalid += sum(t is None for t,_ in prepared)
                last_id = rows[-1][0]
            if progress:
                progress(valid, invalid)
        return valid, invalid


def upload_signature(uploaded_file, mapping):
    h = hashlib.sha256()
    uploaded_file.seek(0)
    while True:
        chunk = uploaded_file.read(1024 * 1024)
        if not chunk:
            break
        h.update(chunk)
    uploaded_file.seek(0)
    mh = hashlib.sha256(json.dumps(mapping, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    return h.hexdigest(), mh


def write_bbox_samples(conn, uploaded_file, mapping, file_fk, chunk_rows=5000):
    """Validated CSV write into caller's transaction. No commits or deletes here."""
    cols = [r[1] for r in conn.execute("PRAGMA table_info(BlackBox)")
            if r[1] not in ("ID", "File_FK", "TimeStampUTC")]
    uploaded_file.seek(0)
    header = pd.read_csv(uploaded_file, nrows=0)
    mapped = resolve_csv_mapping(mapping, header.columns)
    resolved = {k:v for k,v in mapped.items() if k in cols and v in header.columns}
    if "TimeStamp" not in resolved:
        raise ValueError("Black Box configuration must map TimeStamp to a valid CSV column.")
    missing = sorted(k for k,v in mapping.items() if v and k not in resolved)
    if missing:
        raise ValueError("Active Black Box fields missing from CSV: " + ", ".join(missing)
                         + ". Correct the mapping or deactivate unavailable fields.")
    selected = list(dict.fromkeys(resolved.values()))
    uploaded_file.seek(0)
    insert_cols = list(resolved) + ["File_FK", "TimeStampUTC"]
    sql = "INSERT INTO BlackBox (" + ",".join('"' + c + '"' for c in insert_cols) + ") VALUES (" + ",".join("?" for _ in insert_cols) + ")"
    seen = set()
    total = cleaned = 0
    # Reference-station IDs are text, including leading zeros. Prevent pandas
    # from inferring integers/floats for numeric-looking station identifiers.
    text_dtypes = {source: str for field, source in resolved.items()
                   if field == "TimeStamp" or field.endswith("_RefStation")}
    for chunk in pd.read_csv(uploaded_file, usecols=selected, chunksize=chunk_rows, low_memory=False,
                             dtype=text_dtypes):
        out = {}
        ts = chunk[resolved["TimeStamp"]].map(normalize_timestamp)
        if ts.isna().any():
            raise ValueError(f"Invalid or empty Black Box timestamp near data row {total + 1}; no data saved.")
        for t in ts:
            if t in seen:
                raise ValueError(f"Duplicate timestamp within this Black Box file: {t}; no data saved.")
            seen.add(t)
        for field, source in resolved.items():
            if field == "TimeStamp":
                out[field] = ts
            elif field.endswith("_RefStation"):
                v = chunk[source]
                bad = v.astype(str).str.strip().isin(("-2147483648", "-2147483648.0"))
                cleaned += int(bad.sum())
                out[field] = v.mask(bad).map(lambda x: None if pd.isna(x) else str(x))
            else:
                v = pd.to_numeric(chunk[source], errors="coerce")
                # INT32 no-fix sentinel, not ordinary negative elevations.
                bad = (v == -2147483648) | v.isin([float("inf"), float("-inf")])
                cleaned += int(bad.sum())
                out[field] = v.mask(bad)
        out["File_FK"] = int(file_fk)
        out["TimeStampUTC"] = ts
        frame = pd.DataFrame(out, index=chunk.index).astype(object)
        frame = frame.where(pd.notna(frame), None)
        conn.executemany(sql, frame[insert_cols].itertuples(index=False, name=None))
        total += len(chunk)
    if not total:
        raise ValueError("Black Box file contains no samples.")
    return total, cleaned, min(seen), max(seen)


def file_identity(conn, file_id=0, file_name=""):
    """Resolve one exact file including its current configuration labels."""
    where, value = ("bf.ID=?", int(file_id)) if file_id else ("bf.FileName=?", file_name)
    rows = conn.execute(f"""SELECT bf.ID AS FileID,bf.FileName,bf.Config_FK,
        cfg.rov1_name,cfg.rov2_name,cfg.gnss1_name,cfg.gnss2_name,
        cfg.Vessel_name,cfg.Depth1_name,cfg.Depth2_name
        FROM BlackBox_Files bf LEFT JOIN BBox_Configs_List cfg ON cfg.ID=bf.Config_FK
        WHERE {where}""", (value,)).fetchall()
    if len(rows) != 1:
        raise ValueError("Black Box file missing or ambiguous. Select the file by its row ID.")
    return dict(rows[0])
