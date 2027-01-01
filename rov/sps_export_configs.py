"""Project-local JSON presets for the receiver SPS export dialog."""
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
import tempfile
import uuid

VERSION = 1
MAX_CONFIGS = 100
MAX_BYTES = 256 * 1024
FILE_NAME = "sps_export_configs.json"
BOOL_FIELDS = {"export_header", "use_seq", "use_line_fn", "use_line_seq"}
CHOICES = {
    "rov_export": {"0", "1", "2"},
    "sps_ver": {"1", "2"},
    "how_exp": {"1", "2"},
    "xy_unit": {"m", "ft", "usft"},
    "z_unit": {"m", "ft", "usft"},
    "timestamp_source": {"deployment", "recovery", "first_shot"},
    # SWL_SPS_DAY_NUMBERING_V1
    "sps_day_mode": {"continuous", "calendar"},
    "tide_scope": {"none", "dsr_only", "recdb_only", "all"},
    "tide_time_source": {"deployment", "recovery", "first_shot"},
    "sps_point_depth_mode": {"standard", "integer_total"},
}
TEXT_FIELDS = {"seq", "pcode", "sps_start_year", "sps_point_depth"}
FIELDS = BOOL_FIELDS | set(CHOICES) | TEXT_FIELDS


class ConfigError(ValueError):
    pass


class ConfigConflict(ConfigError):
    pass


def validate_name(value):
    if not isinstance(value, str):
        raise ConfigError("Enter a configuration name.")
    value = value.strip()
    if not 1 <= len(value) <= 80 or not value.isprintable():
        raise ConfigError("Configuration names must contain 1–80 printable characters.")
    return value


def validate_settings(settings):
    if not isinstance(settings, dict) or not settings:
        raise ConfigError("A configuration must contain export settings.")
    if set(settings) - FIELDS:
        raise ConfigError("The configuration contains unsupported settings.")
    out = {}
    for key, value in settings.items():
        if key in BOOL_FIELDS:
            if type(value) is not bool:
                raise ConfigError(f"{key} must be true or false.")
        elif not isinstance(value, str):
            raise ConfigError(f"{key} must be a string.")
        elif key in CHOICES:
            if value not in CHOICES[key]:
                raise ConfigError(f"Invalid value for {key}.")
        elif key == "seq":
            if not re.fullmatch(r"[A-Za-z0-9_-]{0,16}", value):
                raise ConfigError("Sequence must contain up to 16 letters, digits, hyphens or underscores.")
        elif key == "pcode":
            if not re.fullmatch(r"[A-Za-z0-9]{1,2}", value):
                raise ConfigError("Point code must contain one or two letters or digits.")
        elif key == "sps_start_year":
            if value and (not re.fullmatch(r"[0-9]{4}", value) or not 1900 <= int(value) <= 2200):
                raise ConfigError("Survey start year must be between 1900 and 2200, or blank.")
        elif key == "sps_point_depth":
            if not re.fullmatch(r"[0-9]{1,2}(?:\.[0-9])?", value):
                raise ConfigError("Point depth must be 0–99.9 with up to one decimal.")
            try:
                if not Decimal("0") <= Decimal(value) <= Decimal("99.9"):
                    raise ConfigError("Point depth must be 0–99.9.")
            except InvalidOperation as exc:
                raise ConfigError("Invalid point depth.") from exc
        out[key] = value
    return out


def _empty():
    return {"version": VERSION, "revision": 0, "configs": []}


def _utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _entry(name, settings, ident=None):
    return {"id": ident or uuid.uuid4().hex, "name": validate_name(name),
            "settings": validate_settings(settings), "updated_at": _utc_now()}


def _validate_document(data, *, importing=False):
    if not isinstance(data, dict) or data.get("version") != VERSION or type(data.get("version")) is not int:
        raise ConfigError("Unsupported SPS configuration JSON version.")
    entries = data.get("configs")
    if not isinstance(entries, list) or len(entries) > MAX_CONFIGS:
        raise ConfigError(f"JSON must contain a configs array (maximum {MAX_CONFIGS}).")
    rev = data.get("revision", 0)
    if type(rev) is not int or rev < 0:
        raise ConfigError("Invalid configuration revision.")
    names, ids, clean = set(), set(), []
    for row in entries:
        if not isinstance(row, dict):
            raise ConfigError("Invalid configuration entry.")
        name, fields = validate_name(row.get("name")), validate_settings(row.get("settings"))
        if name.casefold() in names:
            raise ConfigError("Duplicate configuration names in JSON.")
        names.add(name.casefold())
        if importing:
            clean.append({"name": name, "settings": fields})
            continue
        ident = row.get("id")
        stamp = row.get("updated_at")
        if not isinstance(ident, str) or not re.fullmatch(r"[a-f0-9]{32}", ident) or ident in ids:
            raise ConfigError("Invalid or duplicate configuration ID.")
        if not isinstance(stamp, str) or len(stamp) > 32:
            raise ConfigError("Invalid configuration timestamp.")
        ids.add(ident)
        clean.append({"id": ident, "name": name, "settings": fields, "updated_at": stamp})
    return {"version": VERSION, "revision": rev, "configs": clean}


def config_path(db_path):
    db = Path(db_path).resolve()
    if not db.is_file():
        raise ConfigError("The active project database is unavailable.")
    return db.parent / FILE_NAME


def load_configs(path):
    path = Path(path)
    try:
        with path.open("rb") as stream:
            raw = stream.read(MAX_BYTES + 1)
    except FileNotFoundError:
        return _empty()
    if len(raw) > MAX_BYTES:
        raise ConfigError("SPS configuration JSON is too large.")
    try:
        return _validate_document(json.loads(raw.decode("utf-8-sig")))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ConfigError("SPS configuration JSON is invalid. Repair or restore the file; it was not changed.") from exc


@contextmanager
def _locked(path):
    """Serialize cross-worker read/modify/write on Windows and POSIX."""
    lock_path = Path(str(path) + ".lock")
    # Leave the lock file in place. Deleting it can break cross-process locking.
    with lock_path.open("a+b") as lock:
        lock.seek(0, os.SEEK_END)
        if lock.tell() == 0:
            lock.write(b"\0")
            lock.flush()
        lock.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            lock.seek(0)
            if os.name == "nt":
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def _write(path, document):
    raw = (json.dumps(document, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    if len(raw) > MAX_BYTES:
        raise ConfigError("Configuration file would exceed its size limit.")
    tmp_name = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".sps_configs_",
                                         suffix=".tmp", delete=False) as stream:
            tmp_name = stream.name
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_name, path)
    finally:
        if tmp_name and os.path.exists(tmp_name):
            os.unlink(tmp_name)


def change_configs(path, body):
    """Create/update/delete/merge with optimistic revision and atomic writes."""
    if not isinstance(body, dict):
        raise ConfigError("Invalid configuration request.")
    expected = body.get("revision")
    if type(expected) is not int or expected < 0:
        raise ConfigError("Missing configuration revision. Refresh and retry.")
    action = body.get("action")
    path = Path(path)
    with _locked(path):
        data = load_configs(path)
        if data["revision"] != expected:
            raise ConfigConflict("Configurations changed in another session. Refresh and retry.")
        configs = data["configs"]
        selected = None
        skipped = 0
        if action in ("create", "update"):
            name = validate_name(body.get("name"))
            settings = validate_settings(body.get("settings"))
            ident = body.get("id") if action == "update" else None
            if action == "update" and not any(x["id"] == ident for x in configs):
                raise ConfigError("Configuration no longer exists.")
            if any(x["name"].casefold() == name.casefold() and x["id"] != ident for x in configs):
                raise ConfigError("A configuration with this name already exists.")
            if action == "create" and len(configs) >= MAX_CONFIGS:
                raise ConfigError("Maximum number of configurations reached.")
            entry = _entry(name, settings, ident)
            if action == "create":
                configs.append(entry)
            else:
                configs[:] = [entry if x["id"] == ident else x for x in configs]
            selected = entry["id"]
            message = "Configuration saved."
        elif action == "delete":
            ident = body.get("id")
            filtered = [x for x in configs if x["id"] != ident]
            if len(filtered) == len(configs):
                raise ConfigError("Configuration no longer exists.")
            configs[:] = filtered
            message = "Configuration deleted."
        elif action == "import":
            incoming = _validate_document(body.get("document"), importing=True)
            names = {x["name"].casefold() for x in configs}
            for entry in incoming["configs"]:
                if entry["name"].casefold() in names:
                    skipped += 1
                    continue
                if len(configs) >= MAX_CONFIGS:
                    raise ConfigError("Import would exceed the maximum number of configurations.")
                configs.append(_entry(entry["name"], entry["settings"]))
                names.add(entry["name"].casefold())
            message = f"Imported {len(incoming['configs']) - skipped} configuration(s); skipped {skipped} matching name(s)."
            if len(incoming["configs"]) == skipped:
                return data, selected, message
        else:
            raise ConfigError("Unknown configuration action.")
        data["revision"] += 1
        _write(path, data)
        return data, selected, message
