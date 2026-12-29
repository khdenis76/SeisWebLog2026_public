"""Read-only project-wide DSR production counters for the summary cards."""
import logging
import sqlite3
from contextlib import closing

logger = logging.getLogger(__name__)

# One pass over DSR; no per-ROV summation (two ROVs can work on the same line).
# Node counts are DSR records, which may include multiple nodes at a station.
# Text-based timestamps support both historical D/M/Y and newer ISO date formats.
# Exclude explicit missing-value placeholders as well as blanks.
SQL = """
WITH flags AS (
    SELECT Line,
           CASE WHEN LOWER(TRIM(COALESCE(CAST(TimeStamp AS TEXT), '')))
                NOT IN ('', '-1', '0', '-', 'none', 'null', 'nan', 'nat', 'n/a', 'na')
                THEN 1 ELSE 0 END AS deployed,
           CASE WHEN LOWER(TRIM(COALESCE(CAST(TimeStamp1 AS TEXT), '')))
                NOT IN ('', '-1', '0', '-', 'none', 'null', 'nan', 'nat', 'n/a', 'na')
                THEN 1 ELSE 0 END AS recovered
    FROM DSR
    WHERE Line IS NOT NULL AND Station IS NOT NULL
      AND TRIM(CAST(Line AS TEXT)) <> '' AND TRIM(CAST(Station AS TEXT)) <> ''
)
SELECT COUNT(DISTINCT CASE WHEN deployed=1 THEN Line END) AS deployed_lines,
       COALESCE(SUM(deployed),0) AS deployed_nodes,
       COUNT(DISTINCT CASE WHEN recovered=1 THEN Line END) AS recovered_lines,
       COALESCE(SUM(recovered),0) AS recovered_nodes,
       COALESCE(SUM(CASE WHEN deployed=1 AND recovered=0 THEN 1 ELSE 0 END),0)
           AS awaiting_recovery
FROM flags
"""

def get_dsr_production_summary(dsrdb):
    """Return None on unavailable schema (display an explicit unavailable state)."""
    try:
        with closing(dsrdb._connect()) as conn:
            row = conn.execute(SQL).fetchone()
            if row is None:
                return None
            return dict(zip(
                ("deployed_lines", "deployed_nodes", "recovered_lines",
                 "recovered_nodes", "awaiting_recovery"), map(int, row)
            ))
    except (sqlite3.Error, OSError):
        # The new optional cards must not block the existing ROV page.
        logger.warning("Unable to calculate DSR production cards", exc_info=True)
        return None
