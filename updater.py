"""SeisWebLog source updater: verified HTTPS, managed-file journal, rollback."""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

from swl_admin.files import (apply_restore, apply_transaction, baseline, maintenance_lock,
                             plan_release, release_from_zip)

ROOT = Path(__file__).resolve().parent
REMOTE_VERSION_URL = "https://raw.githubusercontent.com/khdenis76/SeisWebLog2026_public/main/version.txt"
REMOTE_ZIP_URL = "https://github.com/khdenis76/SeisWebLog2026_public/archive/refs/heads/main.zip"


def version(data):
    value = data.decode("utf-8-sig").strip()
    if not re.fullmatch(r"\d+\.\d+\.\d+\.\d+", value):
        raise ValueError(f"Invalid release version: {value!r}")
    return tuple(int(x) for x in value.split("."))


def request(url):
    # Default system TLS validation. Do NOT bypass certificate errors.
    return urllib.request.Request(url, headers={"User-Agent": "SeisWebLog-updater/2",
                                                "Cache-Control": "no-cache"})


def download(destination):
    print("Downloading GitHub release with TLS verification...", flush=True)
    with urllib.request.urlopen(request(REMOTE_ZIP_URL), timeout=90) as response, destination.open("wb") as out:
        total = 0
        while block := response.read(1024 * 1024):
            total += len(block)
            if total > 500_000_000:
                raise ValueError("Release download exceeds 500 MB")
            out.write(block)
            print(f"\rDownloaded {total / 1048576:.1f} MB", end="", flush=True)
    print()


def perform(args):
    local = version((ROOT / "version.txt").read_bytes())
    with tempfile.TemporaryDirectory(prefix="swl-release-") as temp:
        if args.zip:
            archive = Path(args.zip).expanduser().resolve()
            expected = None
        else:
            with urllib.request.urlopen(request(REMOTE_VERSION_URL), timeout=30) as response:
                expected = version(response.read(1024))
            print(f"Installed {local}; remote {expected}")
            if expected <= local:
                print("Already up to date (or local release is newer).")
                return
            archive = Path(temp) / "release.zip"
            download(archive)
        incoming = release_from_zip(archive)
        target = version(incoming["version.txt"])
        if expected is not None and expected != target:
            raise RuntimeError("The remote release changed while downloading. Retry later.")
        if target <= local:
            print("Archive is not newer; nothing changed.")
            return
        old = baseline(ROOT)
        changes = plan_release(ROOT, old, incoming)
        print(f"Version: {local} -> {target}; {len(changes) - 1} managed source changes.")
        print(f"  write: {sum(d is not None for d in changes.values()) - 1}; remove: {sum(d is None for d in changes.values())}")
        if args.check:
            print("Check only: no installation files changed.")
            return
        if (ROOT / ".git").exists() and not args.allow_git:
            raise RuntimeError("This is a Git working copy. Use Git to update it, or explicitly pass --allow-git after reviewing local changes.")
        if not args.yes and input("Close all SWL applications and confirm source update [y/N]: ").strip().lower() not in ("y", "yes"):
            print("Cancelled.")
            return
        with maintenance_lock(ROOT):
            # Recheck against the actual files immediately before writing.
            changes = plan_release(ROOT, baseline(ROOT), incoming)
            journal = apply_transaction(ROOT, changes, "update")
            try:
                if "requirements.txt" in changes:
                    print("Requirements changed. Synchronizing shared Python dependencies...")
                    subprocess.run([sys.executable, "-m", "swl_admin.maintenance", "setup",
                                    "--dependencies-only"], cwd=ROOT, check=True)
                subprocess.run([sys.executable, "manage.py", "check"], cwd=ROOT, check=True)
            except (Exception, KeyboardInterrupt) as exc:
                apply_restore(ROOT, journal)
                raise RuntimeError(f"Update validation failed; source rolled back. Python packages may have changed: run run_it_first.bat to repair them. Backup: {journal}") from exc
            print(f"Update complete. Source rollback backup: {journal}")
            print("Start runlocal.bat when ready. Any pending migrations are applied separately with a registry database backup.")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--zip", help="Use a trusted locally downloaded complete GitHub release archive.")
    p.add_argument("--check", action="store_true", help="Preview only, no files changed.")
    p.add_argument("--yes", action="store_true", help="Skip interactive confirmation.")
    p.add_argument("--allow-git", action="store_true", help="Explicitly allow changes in a Git checkout.")
    p.add_argument("--pause", action="store_true")
    args = p.parse_args()
    try:
        perform(args)
        return 0
    except (Exception, KeyboardInterrupt) as exc:
        print(f"UPDATE STOPPED: {exc}", file=sys.stderr)
        return 1
    finally:
        if args.pause:
            try:
                input("Press Enter to close...")
            except (EOFError, KeyboardInterrupt):
                pass


if __name__ == "__main__":
    sys.exit(main())
