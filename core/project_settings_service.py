"""Read and atomically update the existing project settings rows.

No schema creation, migration, view recreation, or production-table edits.
"""
from contextlib import closing
from pathlib import Path
import datetime
import hashlib
import json
import math
import sqlite3

# Exact database column, original form field, and original input type.
FIELDS = (('project_main',
  'main',
  (('name', 'main_name', 'str'),
   ('location', 'main_location', 'str'),
   ('area', 'main_area', 'str'),
   ('client', 'main_client', 'str'),
   ('contractor', 'main_contractor', 'str'),
   ('project_client_id', 'main_project_client_id', 'str'),
   ('project_contractor_id', 'main_project_contractor_id', 'str'),
   ('epsg', 'main_epsg', 'str'),
   ('line_code', 'main_line_code', 'str'),
   ('start_project', 'main_start_project', 'str'),
   ('project_duration', 'main_project_duration', 'int'),
   ('color_scheme', 'main_color_scheme', 'str'))),
 ('project_geometry',
  'geom',
  (('rpi', 'geom_rpi', 'float'),
   ('rli', 'geom_rli', 'float'),
   ('spi', 'geom_spi', 'float'),
   ('sli', 'geom_sli', 'float'),
   ('rl_heading', 'geom_rl_heading', 'float'),
   ('sl_heading', 'geom_sl_heading', 'float'),
   ('production_code', 'geom_production_code', 'str'),
   ('non_production_code', 'geom_non_production_code', 'str'),
   ('kill_code', 'geom_kill_code', 'str'),
   ('rl_mask', 'geom_rl_mask', 'str'),
   ('sl_mask', 'geom_sl_mask', 'str'),
   ('sail_line_mask', 'geom_sail_line_mask', 'str'))),
 ('project_node_qc',
  'node_qc',
  (('max_il_offset', 'node_max_il_offset', 'float'),
   ('max_xl_offset', 'node_max_xl_offset', 'float'),
   ('max_radial_offset', 'node_max_radial_offset', 'float'),
   ('percent_of_depth', 'node_percent_of_depth', 'float'),
   ('use_offset', 'node_use_offset', 'int'),
   ('battery_life', 'battery_life', 'int'),
   ('gnss_fixed_quality', 'gnss_fixed_quality', 'int'),
   ('gnss_diffage_warning', 'gnss_diffage_warning', 'int'),
   ('gnss_diffage_error', 'gnss_diffage_error', 'int'),
   ('max_sma', 'max_sma', 'float'),
   ('warning_sma', 'warning_sma', 'float'))),
 ('project_gun_qc',
  'gun_qc',
  (('num_of_arrays', 'gun_num_of_arrays', 'int'),
   ('num_of_strings', 'gun_num_of_strings', 'int'),
   ('num_of_guns', 'gun_num_of_guns', 'int'),
   ('depth', 'gun_depth', 'float'),
   ('depth_tolerance', 'gun_depth_tolerance', 'float'),
   ('time_warning', 'gun_time_warning', 'float'),
   ('time_error', 'gun_time_error', 'float'),
   ('pressure', 'gun_pressure', 'float'),
   ('pressure_drop', 'gun_pressure_drop', 'float'),
   ('volume', 'gun_volume', 'float'),
   ('max_il_offset', 'gun_max_il_offset', 'float'),
   ('max_xl_offset', 'gun_max_xl_offset', 'float'),
   ('max_radial_offset', 'gun_max_radial_offset', 'float'),
   ('kill_shots_cons', 'gun_kill_shots_cons', 'int'),
   ('percentage_of_kill', 'gun_percentage_of_kill', 'int'))),
 ('project_folders',
  'folders',
  (('shapes_folder', 'shapes_folder', 'str'),
   ('image_folder', 'image_folder', 'str'),
   ('bb_folder', 'bb_folder', 'str'),
   ('local_prj_folder', 'local_prj_folder', 'str'),
   ('segy_folder', 'segy_folder', 'str'))))

SECTIONS = ("geometry", "qc", "folders")
CODE_DEFAULTS = {
    "geom_production_code": "AP",
    "geom_non_production_code": "LRMXTK",
    "geom_kill_code": "KX",
}
MASKS = {"geom_rl_mask", "geom_sl_mask", "geom_sail_line_mask"}

class SettingsError(ValueError):
    pass

class SettingsConflict(SettingsError):
    pass

def connect(db_path, writable=False):
    path = Path(db_path).resolve()
    if not path.is_file():
        raise SettingsError("Project database not found. Relocate or reconnect the project first.")
    connection = sqlite3.connect(path.as_uri() + ("?mode=rw" if writable else "?mode=ro"), uri=True, timeout=15)
    connection.row_factory = sqlite3.Row
    return connection

def read_rows(conn):
    data = {}
    for table, context, fields in FIELDS:
        available = {r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')}
        if not {"id", *(c for c, _, _ in fields)}.issubset(available):
            raise SettingsError(f"Settings table {table} has an incompatible schema. No settings were changed.")
        columns = ", ".join('"' + c + '"' for c, _, _ in fields)
        row = conn.execute(f'SELECT {columns} FROM "{table}" WHERE id=1').fetchone()
        if row is None:
            raise SettingsError("Project settings are incomplete. Check the project database before editing.")
        data[context] = dict(row)
    return data

def revision(db_path, data):
    content = json.dumps([str(Path(db_path).resolve()), data], sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(content.encode("utf-8")).hexdigest()

def read_settings(db_path):
    with closing(connect(db_path)) as conn:
        conn.execute("BEGIN")
        data = read_rows(conn)
        conn.commit()
    return data, revision(db_path, data)

def field_label(name):
    if name == "geom_sail_line_mask":
        return "Sail Line Mask"
    return name.replace("_", " ")

def parse_value(raw, kind, name, old):
    # Do not silently reset an existing value when another field is edited.
    if not isinstance(raw, str):
        raise SettingsError(f"Invalid {field_label(name)}.")
    if (old is None and raw == "") or (old is not None and raw == str(old)):
        return old
    v = raw.strip()
    label = field_label(name)
    if kind == "str":
        if name in MASKS and not v:
            raise SettingsError(f"{label} cannot be empty.")
        if name in CODE_DEFAULTS and not v:
            return CODE_DEFAULTS[name]
        if name == "main_start_project" and v:
            try:
                datetime.date.fromisoformat(v)
            except ValueError:
                raise SettingsError("Start date must be a valid date.") from None
        return v
    try:
        if kind == "int":
            value = int(v)
            if not -(2**63) <= value < 2**63:
                raise ValueError
            if name == "node_use_offset" and value not in (0, 1, 2):
                raise ValueError
            return value
        value = float(v.replace(",", "."))
        if not math.isfinite(value):
            raise ValueError
        return value
    except ValueError:
        raise SettingsError(f"Enter a valid {'integer' if kind == 'int' else 'number'} for {label}.") from None

def save_settings(db_path, posted, expected_revision):
    if not expected_revision:
        raise SettingsConflict("The settings form expired. Reload the page before saving.")
    with closing(connect(db_path, writable=True)) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("BEGIN IMMEDIATE")
        try:
            current = read_rows(conn)
            if revision(db_path, current) != expected_revision:
                raise SettingsConflict("Settings or project location changed since this form was opened. Reload the page before saving.")
            changes = []
            for table, context, fields in FIELDS:
                updates = {}
                for column, name, kind in fields:
                    if name == "main_color_scheme":
                        continue  # No longer editable here; preserve existing value.
                    if name not in posted:
                        raise SettingsError("The settings form is incomplete. Reload it before saving.")
                    if hasattr(posted, "getlist") and len(posted.getlist(name)) != 1:
                        raise SettingsError(f"Duplicate {field_label(name)} field. Reload the form.")
                    old = current[context][column]
                    value = parse_value(posted[name], kind, name, old)
                    if value != old:
                        updates[column] = value
                if updates:
                    changes.append((table, updates))
            # All fields validated before the first write. Commit all tables or none.
            for table, updates in changes:
                assignments = ", ".join('"' + c + '"=?' for c in updates)
                cur = conn.execute(f'UPDATE "{table}" SET {assignments} WHERE id=1', tuple(updates.values()))
                if cur.rowcount != 1:
                    raise SettingsConflict("The settings row changed. Reload the page before saving.")
            conn.commit()
            return sum(len(updates) for _, updates in changes)
        except Exception:
            conn.rollback()
            raise
