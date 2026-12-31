"""Developer-only: regenerate the release baseline from the staged/known Git files."""
from __future__ import annotations
import argparse
import re
import subprocess
import sys
from pathlib import Path
from swl_admin.files import BASELINE, METADATA_PATHS, atomic_write, digest, is_managed, read_file, serialize_manifest

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True, help="Four numeric fields, e.g. 2026.1.09.17")
    parser.add_argument("--check", action="store_true", help="Check only; do not write version or baseline")
    args = parser.parse_args()
    try:
        if not re.fullmatch(r"\d+\.\d+\.\d+\.\d+", args.version):
            raise ValueError("Invalid version format")
        raw = subprocess.check_output(["git", "ls-files", "-z", "--cached"], cwd=ROOT)
        names = raw.decode("utf-8").split("\x00")
        contents = {}
        for name in names:
            if not name or name in METADATA_PATHS or not is_managed(name):
                continue
            data = read_file(ROOT, name)
            if data is not None:
                contents[name] = data
        if not {"manage.py", "mysite/settings.py", "updater.py", "swl_admin/files.py"}.issubset(contents):
            raise RuntimeError("Required SWL source not staged/tracked. Stage the reviewed application changes first.")
        version = (args.version + "\n").encode()
        contents["version.txt"] = version
        manifest = serialize_manifest({name: digest(name, data) for name, data in contents.items()})
        if args.check:
            matches = read_file(ROOT, BASELINE) == manifest and read_file(ROOT, "version.txt") == version
            print(f"{len(contents)} tracked/staged managed source files. Release metadata {'matches' if matches else 'needs regeneration'}.")
            return 0 if matches else 1
        old_version = (ROOT / "version.txt").read_text().strip()
        if tuple(map(int, args.version.split("."))) < tuple(map(int, old_version.split("."))):
            raise ValueError("Release version must not decrease")
        atomic_write(ROOT, BASELINE, manifest)
        atomic_write(ROOT, "version.txt", version)
        print(f"Prepared version {args.version}; {len(contents)} managed files.")
        print("Review and stage version.txt and swl_admin/swl_release_baseline.json, update CHANGELOG, commit and push.")
        return 0
    except Exception as exc:
        print(f"RELEASE PREPARATION STOPPED: {exc}", file=sys.stderr)
        return 1

if __name__ == "__main__":
    sys.exit(main())
