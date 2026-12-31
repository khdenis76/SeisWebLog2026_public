"""Restore a verified managed-source transaction, never an entire project folder."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

from swl_admin.files import apply_restore, maintenance_lock, restore_plan

ROOT = Path(__file__).resolve().parent


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--backup", type=Path, help="Use a specific new-format source rollback archive.")
    p.add_argument("--check", action="store_true")
    p.add_argument("--yes", action="store_true")
    p.add_argument("--pause", action="store_true")
    args = p.parse_args()
    try:
        journal = args.backup
        if journal is None:
            files = sorted((ROOT / "backup_updates").glob("swl_*.zip"), key=lambda p: p.stat().st_mtime, reverse=True)
            if not files:
                print("No new-format source transaction backups found. Legacy backup_*.zip archives are intentionally not restored automatically.")
                return 1
            for i, path in enumerate(files, 1):
                print(f"{i:3d}. {path.name}")
            selection = int(input("Choose backup number (0 to cancel): "))
            if selection == 0:
                return 0
            if not 1 <= selection <= len(files):
                raise ValueError("Invalid backup number.")
            journal = files[selection - 1]
        journal = journal.resolve()
        plan = restore_plan(ROOT, journal)
        print(f"{len(plan)} managed source files would change. Databases and user settings will not be rolled back.")
        if not plan or args.check:
            return 0
        print("WARNING: older application source may not match a newer database schema or installed packages.")
        print("If reverting the initial overhaul, older unsafe maintenance tools may be restored.")
        if not args.yes and input("Close all SWL applications and restore source [y/N]: ").strip().lower() not in ("y", "yes"):
            return 0
        with maintenance_lock(ROOT):
            reverse = apply_restore(ROOT, journal)
        print(f"Restore completed. Undo archive: {reverse}")
        print("Run installer repair if package versions differ. Review database compatibility before starting the web application.")
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        print(f"RESTORE STOPPED: {exc}", file=sys.stderr)
        return 1
    finally:
        if args.pause:
            try:
                input("Press Enter to close...")
            except (EOFError, KeyboardInterrupt):
                pass


if __name__ == "__main__":
    sys.exit(main())
