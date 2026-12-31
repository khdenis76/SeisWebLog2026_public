"""Safe, source-only release transactions. No database or user configuration writes."""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

STATE = "_swl_state/release_manifest.json"
BASELINE = "swl_admin/swl_release_baseline.json"
LEGACY_BASELINE = "swl_release_baseline.json"
METADATA_PATHS = {STATE, BASELINE, LEGACY_BASELINE}
BACKUPS = "backup_updates"
ROOT_FILES = {
    ".gitignore", ".gitattributes", "README.md", "README_DESKTOP.md",
    "CHANGELOG.md", "manage.py", "requirements.txt", "version.txt",
    "run_it_first.bat", "runlocal.bat", "runserver.bat", "runviewer.bat",
    "ocr_studio.bat", "ftpsync.bat", "run_survey_optimizer.bat",
    "update_project.bat", "restore_project.bat", "SeisWebLog.bat",
    "updater.py", "restore_project.py", "pytest.ini",
}
APP_DIRS = {
    "baseproject", "core", "dataviewer2", "fleet", "ftpsync", "helpers",
    "logos", "mysite", "noar", "obn_optimizer", "ocr", "production_monitor",
    "project_users", "reference_files", "reports", "rov", "source",
    "statistics_report", "survey_optimizer_desktop", "svp", "utils", "swl_admin",
}
BLOCKED_DIRS = {
    ".git", ".idea", ".vscode", "__pycache__", ".optimizer_env", "myenv",
    "venv", "env", "node_modules", "backup_updates", "update_tmp",
    "_swl_backups", "swl_backups", "_swl_state", "data", "logs", "media",
    "staticfiles", "uploads", "user_data", "projects", "configs",
}
CODE_EXTENSIONS = {
    ".py", ".html", ".js", ".css", ".svg", ".png", ".jpg", ".jpeg", ".webp",
    ".woff", ".woff2", ".ttf", ".ico", ".map", ".otf", ".eot", ".gif",
    ".scss", ".md", ".sql",
}
EXACT_ASSETS = {"ocr/requirements.txt", "survey_optimizer_desktop/requirements.txt",
                "ocr/roi_editor_update.txt", "fleet/vessels_list.csv",
                "ocr/config_template.json", "ocr/configs/default_config.json"}
PRIVATE_NAMES = {
    "local_settings.py", "ftp_sync_config.json", "ftp_sync_config_v4.json",
    "ftp_sync_known_hosts_v4", "ocr_config.json", "rov_overlay_config.json",
    "dataviewer2_state.json", "secret_key.txt", "credentials.json",
}
LEGACY_ROOT = {"install_tesseract.bat", "install_obn.py",
               "install_source_qc_statistics_v3.py", "install_source_rov_workspace.py"}
TEXT_EXTENSIONS = {".py", ".html", ".js", ".css", ".svg", ".md", ".txt", ".bat",
                   ".json", ".csv", ".sql", ".ini", ".scss", ".map"}


def checked_rel(name: str) -> str:
    """Reject traversal, drive names, ADS, Windows aliases, reserved devices."""
    if not isinstance(name, str) or not name or "\\" in name or ":" in name or "\x00" in name:
        raise ValueError(f"Unsafe path: {name!r}")
    parts = name.split("/")
    if any(not p or p in {".", ".."} or p[-1] in {" ", "."} or
           re.search(r'[<>|"?*]', p) or
           any(ord(c) < 32 for c in p) or
           re.match(r"(?i)^(CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])(?:\.|$)", p)
           for p in parts):
        raise ValueError(f"Unsafe path: {name!r}")
    if PurePosixPath(name).is_absolute():
        raise ValueError(f"Unsafe path: {name!r}")
    return name


def is_managed(name: str, *, legacy: bool = False) -> bool:
    checked_rel(name)
    p = PurePosixPath(name)
    lower = name.lower()
    if name in METADATA_PATHS:
        return True
    if len(p.parts) == 1:
        return name in ROOT_FILES or (legacy and name in LEGACY_ROOT)
    if len(p.parts) == 2 and p.parts[0] in {"tools", "tool"}:
        return p.name in {"runviewer.bat", "ocr_studio.bat", "ftpsync.bat", "run_survey_optimizer.bat"}
    if p.parts[0] not in APP_DIRS:
        return False
    if p.name.lower() in PRIVATE_NAMES or p.name.startswith("."):
        return False
    if lower in EXACT_ASSETS:
        # Only these explicitly identified distributable examples/assets.
        return True
    if any(x.lower() in BLOCKED_DIRS or x.startswith(".") for x in p.parts[:-1]):
        return False
    if any(x in p.name.lower() for x in (".before_", ".bak", ".backup", "_backup.")):
        return False
    if lower.startswith("ocr/") and p.suffix.lower() in {".png", ".jpg", ".jpeg"} and not (
        "static" in p.parts or "icons" in p.parts
    ):
        return False  # OCR photos, previews, working images are local data
    if p.suffix.lower() == ".json":
        return "static" in p.parts or p.name.lower().endswith(".example.json")
    return p.suffix.lower() in CODE_EXTENSIONS


def digest(name: str, data: bytes) -> str:
    # Git on Windows may use CRLF while the GitHub archive uses LF.
    if PurePosixPath(name).suffix.lower() in TEXT_EXTENSIONS or name in {".gitignore", ".gitattributes"}:
        data = data.replace(b"\r\n", b"\n")
    return hashlib.sha256(data).hexdigest()


def safe_path(root: Path, name: str) -> Path:
    checked_rel(name)
    target = root / name
    # Refuse links/junctions even when they happen to point inside the root.
    for item in [target, *target.parents]:
        if item == root:
            break
        if item.is_symlink() or (item.exists() and getattr(item.stat(), "st_file_attributes", 0)
                                 & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)):
            raise ValueError(f"Symbolic link or junction: {item}")
    if not target.resolve().is_relative_to(root.resolve()):
        raise ValueError(f"Path escapes project: {name}")
    return target


def read_file(root: Path, name: str) -> bytes | None:
    p = safe_path(root, name)
    if p.exists():
        if not p.is_file():
            raise ValueError(f"Expected regular file: {p}")
        return p.read_bytes()
    return None


def hash_or_none(name: str, data: bytes | None) -> str | None:
    return None if data is None else digest(name, data)


def atomic_write(root: Path, name: str, data: bytes | None) -> None:
    p = safe_path(root, name)
    if data is None:
        if p.exists():
            p.unlink()  # only a preflight-verified managed file, never a directory
        return
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix=".swl-write-", dir=p.parent)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, p)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def serialize_manifest(hashes: dict[str, str]) -> bytes:
    return (json.dumps({"schema": 1, "files": hashes}, sort_keys=True, indent=2) + "\n").encode()


def parse_manifest(data: bytes) -> dict[str, str]:
    obj = json.loads(data)
    if obj.get("schema") != 1 or not isinstance(obj.get("files"), dict):
        raise ValueError("Invalid release manifest")
    hashes = obj["files"]
    for name, val in hashes.items():
        if not is_managed(name, legacy=True) or name in METADATA_PATHS or not re.fullmatch("[a-f0-9]{64}", val):
            raise ValueError(f"Invalid manifest member: {name}")
    return hashes


def baseline(root: Path) -> dict[str, str]:
    raw = read_file(root, STATE)
    if raw is None:
        raw = read_file(root, BASELINE)
    if raw is None:
        raw = read_file(root, LEGACY_BASELINE)
    if raw is None:
        raise RuntimeError("Release manifest missing. Apply the installation overhaul package first.")
    hashes = parse_manifest(raw)
    current_version = read_file(root, "version.txt")
    if hashes.get("version.txt") != hash_or_none("version.txt", current_version):
        raise RuntimeError("Release metadata is stale or version.txt was changed locally. Do not regenerate it on a deployed copy; obtain a correctly prepared release from the maintainer.")
    return hashes


def release_from_zip(path: Path) -> dict[str, bytes]:
    """Read only permitted files; do not extract the archive into the installation."""
    result = {}
    seen = set()
    with zipfile.ZipFile(path) as z:
        infos = z.infolist()
        if len(infos) > 50000 or sum(i.file_size for i in infos) > 2_000_000_000:
            raise ValueError("Archive too large")
        roots = set()
        for info in infos:
            name = info.filename.rstrip("/")
            checked_rel(name)
            parts = name.split("/")
            roots.add(parts[0])
            if info.is_dir():
                continue
            if len(parts) < 2:
                raise ValueError("Expected GitHub archive with one repository directory")
            rel = "/".join(parts[1:])
            key = rel.casefold()
            if key in seen:
                raise ValueError(f"Duplicate archive path: {rel}")
            seen.add(key)
            if stat.S_ISLNK(info.external_attr >> 16):
                raise ValueError("Archive contains symbolic link")
            top = parts[1]
            if (len(parts) == 3 and top not in APP_DIRS and top.lower() not in BLOCKED_DIRS
                    and parts[2] in {"apps.py", "app.py", "urls.py", "models.py"}):
                raise ValueError(f"Release adds an unknown application directory: {top}. Install this release manually after review.")
            if rel not in METADATA_PATHS and is_managed(rel):
                if info.file_size > 100_000_000:
                    raise ValueError(f"File too large: {rel}")
                result[rel] = z.read(info)
        if len(roots) != 1:
            raise ValueError("Expected exactly one archive root")
    required = {"manage.py", "version.txt", "requirements.txt", "mysite/settings.py",
                "updater.py", "restore_project.py", "swl_admin/files.py"}
    if not required.issubset(result):
        raise ValueError("Not a complete compatible SeisWebLog release; aborting")
    return result


def plan_release(root: Path, old: dict[str, str], incoming: dict[str, bytes]):
    """No overwrite of modified/unmanaged files; obsolete managed files only."""
    changes = {}
    conflicts = []
    new = {name: digest(name, data) for name, data in incoming.items()}
    for name in sorted(set(old) | set(new)):
        if not is_managed(name, legacy=True) or name in METADATA_PATHS:
            raise ValueError(f"Unmanaged path in plan: {name}")
        current = read_file(root, name)
        current_hash = hash_or_none(name, current)
        if name in new and current_hash == new[name]:
            continue
        if name not in new and current is None:
            continue
        if current is not None and current_hash != old.get(name):
            conflicts.append(name)
            continue
        # A previously managed file missing locally can be restored by update.
        changes[name] = incoming.get(name)
    if conflicts:
        raise RuntimeError("Local modifications or unmanaged files conflict; no files changed:\n  " +
                           "\n  ".join(conflicts))
    changes[STATE] = serialize_manifest(new)
    return changes


def create_transaction(root: Path, changes: dict[str, bytes | None], label: str) -> Path:
    """Create and verify a complete before/after journal before touching source."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    backup_dir = safe_path(root, BACKUPS + "/placeholder").parent
    backup_dir.mkdir(parents=True, exist_ok=True)
    path = backup_dir / f"swl_{label}_{stamp}.zip"
    entries = []
    temporary = path.with_suffix(".partial")
    try:
        with zipfile.ZipFile(temporary, "x", compression=zipfile.ZIP_DEFLATED) as z:
            for index, (name, after) in enumerate(changes.items()):
                if not is_managed(name, legacy=True):
                    raise ValueError(f"Unmanaged path in transaction: {name}")
                before = read_file(root, name)
                member = f"before/{index:06d}" if before is not None else None
                if member:
                    z.writestr(member, before)
                entries.append({"path": name, "before": hash_or_none(name, before),
                                "after": hash_or_none(name, after), "member": member})
            z.writestr("transaction.json", json.dumps({"schema": 1, "entries": entries}, indent=2))
        read_transaction(temporary)
        os.replace(temporary, path)
        return path
    finally:
        temporary.unlink(missing_ok=True)



def read_transaction(path: Path):
    with zipfile.ZipFile(path) as z:
        if z.testzip() is not None:
            raise ValueError("Corrupt transaction backup")
        obj = json.loads(z.read("transaction.json"))
        if obj.get("schema") != 1 or not isinstance(obj.get("entries"), list):
            raise ValueError("Unsupported backup format")
        seen = set()
        result = []
        for e in obj["entries"]:
            name = e["path"]
            if not is_managed(name, legacy=True) or name.casefold() in seen:
                raise ValueError(f"Unmanaged or duplicate backup entry: {name}")
            seen.add(name.casefold())
            member = e["member"]
            if member is not None and not re.fullmatch(r"before/[0-9]{6}", member):
                raise ValueError("Invalid archive member")
            data = z.read(member) if member else None
            if hash_or_none(name, data) != e["before"]:
                raise ValueError(f"Backup hash mismatch: {name}")
            if e["after"] is not None and not re.fullmatch("[a-f0-9]{64}", e["after"]):
                raise ValueError("Invalid after hash")
            result.append((name, data, e["before"], e["after"]))
        return result


def apply_transaction(root: Path, changes: dict[str, bytes | None], label: str) -> Path:
    # Commit release version/state last, so a partially applied version never claims success.
    changes = dict(sorted(changes.items(), key=lambda kv: (kv[0] in {STATE, "version.txt"}, kv[0] == "version.txt", kv[0])))
    journal = create_transaction(root, changes, label)
    entries = read_transaction(journal)
    applied = []
    try:
        for name, before, before_hash, after_hash in entries:
            if hash_or_none(name, read_file(root, name)) != before_hash:
                raise RuntimeError(f"File changed during transaction: {name}")
            if hash_or_none(name, changes[name]) != after_hash:
                raise RuntimeError(f"Transaction payload changed: {name}")
            atomic_write(root, name, changes[name])
            applied.append((name, before, after_hash))
        return journal
    except (Exception, KeyboardInterrupt) as exc:
        errors = []
        for name, before, after_hash in reversed(applied):
            try:
                if hash_or_none(name, read_file(root, name)) != after_hash:
                    raise RuntimeError("file changed during rollback")
                atomic_write(root, name, before)
            except Exception as rollback_error:
                errors.append(f"{name}: {rollback_error}")
        if errors:
            raise RuntimeError(f"Transaction failed: {exc}; rollback incomplete; backup {journal}: {errors}") from exc
        raise RuntimeError(f"Transaction failed and source was rolled back; backup {journal}: {exc}") from exc


def restore_plan(root: Path, journal: Path) -> dict[str, bytes | None]:
    result = {}
    conflicts = []
    for name, before, before_hash, after_hash in read_transaction(journal):
        current_hash = hash_or_none(name, read_file(root, name))
        if current_hash == before_hash:
            continue
        if current_hash != after_hash:
            conflicts.append(name)
            continue
        result[name] = before
    if conflicts:
        raise RuntimeError("Restore conflicts with local modifications; nothing changed:\n  " +
                           "\n  ".join(conflicts))
    return result


def apply_restore(root: Path, journal: Path) -> Path | None:
    plan = restore_plan(root, journal)
    return apply_transaction(root, plan, "undo_restore") if plan else None


from contextlib import contextmanager


@contextmanager
def maintenance_lock(root: Path):
    path = safe_path(root, "_swl_state/maintenance.lock")
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        raise RuntimeError(f"Maintenance is already running or was interrupted: {path}. Verify no maintenance process is running before removing the stale lock.")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(str(os.getpid()))
        yield
    finally:
        path.unlink(missing_ok=True)
