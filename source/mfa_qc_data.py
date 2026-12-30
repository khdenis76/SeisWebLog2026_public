"""Read-only access to imported MFA plot pages; no schema changes."""
from contextlib import closing
from pathlib import Path
import math
import sqlite3


def _connect(db_path):
    # mode=ro avoids accidentally creating a blank project database.
    conn = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    return conn


def _file(conn, file_id):
    result = conn.execute(
        """SELECT ID, FileName, LineName, Line, Seq, Attempt,
                  FirstOnlineShot, LastOnlineShot
             FROM MFA_Files WHERE ID = ?""", (file_id,)
    ).fetchone()
    if result is None:
        raise LookupError("The selected MFA file was not found. Refresh the file list.")
    return dict(result)


def list_pages(db_path, file_id):
    """Only metadata, without fetching any plot samples."""
    with closing(_connect(db_path)) as conn:
        conn.execute("BEGIN")
        file = _file(conn, file_id)
        pages = conn.execute(
            """SELECT ID, PageNo, PageTitle, FirstOnlineShot, LastOnlineShot,
                      RowCount, ColumnCount
                 FROM MFA_Pages WHERE File_FK = ? ORDER BY PageNo, ID""",
            (file_id,),
        ).fetchall()
        return {"file": file, "pages": [dict(row) for row in pages]}


def _finite(value):
    try:
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def page_data(db_path, file_id, page_id):
    """Read channels and samples for exactly one page of the selected file.

    Sample order follows RowNo, not shot number (duplicates are retained).
    Missing/non-finite values remain null. Quality flags are not interpreted
    as thresholds and never override recorded measurements.
    """
    with closing(_connect(db_path)) as conn:
        conn.execute("BEGIN")
        file = _file(conn, file_id)
        page = conn.execute(
            """SELECT ID, PageNo, PageTitle, FirstOnlineShot, LastOnlineShot,
                      RowCount, ColumnCount
                 FROM MFA_Pages WHERE ID = ? AND File_FK = ?""",
            (page_id, file_id),
        ).fetchone()
        if page is None:
            raise LookupError("This page does not belong to the selected MFA file.")
        page = dict(page)
        rows = conn.execute(
            """SELECT ID, Shot FROM MFA_Rows
                 WHERE Page_FK = ? AND Shot IS NOT NULL ORDER BY RowNo""",
            (page_id,),
        ).fetchall()
        shots = [row["Shot"] for row in rows]
        offsets = {row["ID"]: i for i, row in enumerate(rows)}
        count = len(shots)
        # ColumnIndex, not the label, is the channel identity: duplicate names
        # are possible in imported files. Retain all numeric channels.
        values = {}
        flags = {}
        for row in conn.execute(
            """SELECT r.ID AS RowID, v.ColumnIndex, v.ColumnName, v.ColumnType,
                      v.ValueReal, v.Quality
                 FROM MFA_Rows r JOIN MFA_Values v ON v.Row_FK = r.ID
                WHERE r.Page_FK = ? AND r.Shot IS NOT NULL
                ORDER BY r.RowNo, v.ColumnIndex""", (page_id,)
        ):
            i = offsets[row["RowID"]]
            index = row["ColumnIndex"]
            name = row["ColumnName"] or f"Channel {index}"
            if name.lower().endswith(" quality"):
                entry = flags.setdefault(index, {"name": name[:-8].strip(), "values": [None] * count})
                q = _finite(row["Quality"] if row["Quality"] is not None else row["ValueReal"])
                entry["values"][i] = q
                continue
            entry = values.setdefault(index, {
                "index": index, "name": name, "type": row["ColumnType"],
                "values": [None] * count, "valid_count": 0,
            })
            value = _finite(row["ValueReal"])
            entry["values"][i] = value
            if value is not None:
                entry["valid_count"] += 1
        series = []
        for index, entry in sorted(values.items()):
            if not entry["valid_count"]:
                continue
            paired = flags.get(index + 1)
            if not paired or paired["name"].casefold() != entry["name"].casefold():
                matches = [flag for flag in flags.values() if flag["name"].casefold() == entry["name"].casefold()]
                paired = matches[0] if len(matches) == 1 else None
            entry["quality"] = paired["values"] if paired else None
            series.append(entry)
        return {"file": file, "page": page, "shots": shots, "series": series,
                "missing_shot_rows": max(0, int(page["RowCount"] or 0) - count)}


TABLE_PAGE_SIZE = 100


def page_table(db_path, file_id, page_id, offset=0):
    """Return a bounded slice of the stored page, including original value text."""
    with closing(_connect(db_path)) as conn:
        conn.execute("BEGIN")
        file = _file(conn, file_id)
        page = conn.execute(
            "SELECT ID, PageNo, PageTitle FROM MFA_Pages WHERE File_FK = ? AND ID = ?",
            (file_id, page_id),
        ).fetchone()
        if page is None:
            raise LookupError("This page does not belong to the selected MFA file.")
        total = conn.execute(
            "SELECT COUNT(*) FROM MFA_Rows WHERE Page_FK = ?", (page_id,)
        ).fetchone()[0]
        offset = max(0, min(int(offset), max(0, total - 1)))
        offset = (offset // TABLE_PAGE_SIZE) * TABLE_PAGE_SIZE
        # The importer stores every measurement/quality column for every row.
        # ColumnIndex preserves the source order and distinguishes duplicate names.
        columns = conn.execute(
            """SELECT ColumnIndex, ColumnName, ColumnType FROM MFA_Values
               WHERE Row_FK = (SELECT ID FROM MFA_Rows WHERE Page_FK = ?
                               ORDER BY RowNo LIMIT 1)
               ORDER BY ColumnIndex""", (page_id,)
        ).fetchall()
        prefix = ["SP number", "Date", "Time"]
        suffix = ["Raw Time", "Preplot Name", "Line Name", "Vessel Name"]
        headers = prefix + [c["ColumnName"] for c in columns] + suffix
        column_positions = {c["ColumnIndex"]: len(prefix) + i for i, c in enumerate(columns)}
        selected = conn.execute(
            """SELECT ID, Shot, DateText, Time, RawTime, PreplotName, LineName, VesselName
               FROM MFA_Rows WHERE Page_FK = ? ORDER BY RowNo LIMIT ? OFFSET ?""",
            (page_id, TABLE_PAGE_SIZE, offset)
        ).fetchall()
        values = {
            r["ID"]: [r["Shot"], r["DateText"], r["Time"]] + [None] * len(columns)
            + [_finite(r["RawTime"]), r["PreplotName"], r["LineName"], r["VesselName"]]
            for r in selected
        }
        if values:
            placeholders = ",".join("?" for _ in values)
            for r in conn.execute(
                f"SELECT Row_FK, ColumnIndex, ValueText FROM MFA_Values WHERE Row_FK IN ({placeholders})",
                tuple(values)
            ):
                pos = column_positions.get(r["ColumnIndex"])
                if pos is not None:
                    values[r["Row_FK"]][pos] = r["ValueText"]
        return {"file": file, "page": dict(page), "columns": headers,
                "rows": list(values.values()), "offset": offset,
                "limit": TABLE_PAGE_SIZE, "total": total}
