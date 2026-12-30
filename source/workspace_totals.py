"""Read-only totals for the three Source QC production tabs."""
from contextlib import closing
import sqlite3


def read_workspace_totals(db_path, sps_totals):
    with closing(sqlite3.connect(db_path, timeout=30)) as conn:
        conn.row_factory = sqlite3.Row
        shot = dict(conn.execute("""
            SELECT COUNT(DISTINCT NULLIF(TRIM(nav_line_code), '')) AS SailLines,
                   COALESCE(SUM(ProdShots), 0) AS ProductionTotal,
                   COALESCE(SUM(NonProdShots), 0) AS NonProductionTotal,
                   COALESCE(SUM(KillShots), 0) AS KillTotal
            FROM SHOT_LineSummary
        """).fetchone())
        mfa = dict(conn.execute("""
            SELECT (SELECT COUNT(*) FROM MFA_Files) AS Files,
                   (SELECT COUNT(*) FROM MFA_Pages) AS Pages,
                   (SELECT COUNT(*) FROM MFA_Rows) AS Rows,
                   (SELECT COALESCE(SUM(TotalShots), 0) FROM MFA_Files) AS Shots
        """).fetchone())
    return {"sps": sps_totals, "shot": shot, "mfa": mfa}


def delete_mfa_files(db_path, file_ids):
    """Delete only selected database records and dependent imported MFA data.
    Original uploads and exported report files are never removed.
    """
    ids = list(dict.fromkeys(file_ids))
    if not ids or any(type(i) is not int or i < 1 or i > 9223372036854775807 for i in ids):
        raise ValueError("Select valid MFA file IDs.")
    with closing(sqlite3.connect(db_path, timeout=30)) as conn:
        conn.execute("PRAGMA foreign_keys = ON")
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            # Validate all IDs before deletion; use chunks for older SQLite versions.
            groups = [ids[i:i + 500] for i in range(0, len(ids), 500)]
            for group in groups:
                marks = ",".join("?" for _ in group)
                count = conn.execute(f"SELECT COUNT(*) FROM MFA_Files WHERE ID IN ({marks})", group).fetchone()[0]
                if count != len(group):
                    raise LookupError("Some selected files no longer exist. Refresh the page.")
            for group in groups:
                marks = ",".join("?" for _ in group)
                # Explicit child-first deletion also supports legacy MFA tables
                # that may not have ON DELETE CASCADE constraints.
                pages = f"SELECT ID FROM MFA_Pages WHERE File_FK IN ({marks})"
                rows = f"SELECT ID FROM MFA_Rows WHERE Page_FK IN ({pages})"
                conn.execute(f"DELETE FROM MFA_Values WHERE Row_FK IN ({rows})", group)
                conn.execute(f"DELETE FROM MFA_Rows WHERE Page_FK IN ({pages})", group)
                conn.execute(f"DELETE FROM MFA_Pages WHERE File_FK IN ({marks})", group)
                conn.execute(f"DELETE FROM MFA_Files WHERE ID IN ({marks})", group)
    return len(ids)
