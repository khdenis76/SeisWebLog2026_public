"""Add optional vessel MRU attitude channels to the existing BlackBox table."""
from __future__ import annotations

# SWL_BBOX_ATTITUDE_MRU_v1
ATTITUDE_FIELDS = tuple(f"MRU{i}_{metric}" for i in (1, 2, 3)
                        for metric in ("PITCH", "ROLL", "HDG"))


def ensure_attitude_columns(conn):
    """Idempotent, additive migration; existing measurements are never changed.

    Called by the existing BlackBox schema initializer and config selector.
    All nine optional REAL columns are nullable, so old files stay intact.
    """
    def names():
        return {str(r[1]).casefold() for r in conn.execute("PRAGMA table_info(BlackBox)")}
    current = names()
    if not current or all(f.casefold() in current for f in ATTITUDE_FIELDS):
        return
    own_transaction = not conn.in_transaction
    if own_transaction:
        conn.execute("BEGIN IMMEDIATE")
    try:
        current = names()  # Recheck after locking to handle concurrent requests.
        for field in ATTITUDE_FIELDS:
            if field.casefold() not in current:
                conn.execute(f'ALTER TABLE BlackBox ADD COLUMN "{field}" REAL')
        if own_transaction:
            conn.commit()
    except Exception:
        if own_transaction:
            conn.rollback()
        raise
