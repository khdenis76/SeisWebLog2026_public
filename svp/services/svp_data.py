from __future__ import annotations

import csv
import io
import json
import re
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from .svp_parser import SVPParser
from .svp_qc import finite, filename_identity, dive_from_name, parse_utm_epsg, utm_to_wgs84, summarize_points, profile_for_display

@dataclass
class SVPProfileRow:
    id: int
    name: str | None
    profile_source: str | None
    file_type: str | None
    location: str | None
    instrument_make: str | None
    instrument_model: str | None
    serial: str | None
    rov: str | None
    timestamp: str | None
    latitude: float | None
    longitude: float | None
    coord_e: float | None
    coord_n: float | None
    casts: str | None
    surface_velocity: float | None
    mean_velocity: float | None
    seabed_velocity: float | None
    bottom_depth: float | None
    mean_density: float | None
    temperature_surface: float | None
    salinity_surface: float | None
    source_file_name: str | None
    notes: str | None
    points_count: int
    created_at: str | None
    updated_at: str | None


class SVPData:
    """
    No-ORM SVP service for SeisWebLog project database.

    Supports:
      - DB schema creation
      - CRUD for profiles + points
      - import from .svp / .000 / .csv / .txt
    """

    def __init__(self, db_path: str | Path):
        self.db_path = str(db_path)
        self.ensure_tables()

    # ------------------------------------------------------------------
    # DB helpers
    # ------------------------------------------------------------------
    @contextmanager
    def _connect(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @staticmethod
    def _utcnow_str() -> str:
        return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

    @staticmethod
    def _to_float(value: Any) -> float | None:
        if value is None:
            return None
        s = str(value).strip()
        if not s:
            return None
        try:
            return finite(s)
        except Exception:
            return None

    @staticmethod
    def _to_int(value: Any) -> int | None:
        if value is None:
            return None
        s = str(value).strip()
        if not s:
            return None
        try:
            return int(float(s))
        except Exception:
            return None

    @staticmethod
    def _clean_text(value: Any) -> str | None:
        if value is None:
            return None
        s = str(value).strip()
        return s if s else None

    @staticmethod
    def _parse_datetime_flexible(value: str | None) -> str | None:
        if not value:
            return None

        s = value.strip()
        if not s:
            return None

        formats = [
            "%d/%m/%Y %H:%M:%S",
            "%d-%m-%Y %H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
            "%d/%m/%Y %H:%M",
            "%Y-%m-%dT%H:%M:%S",
        ]
        for fmt in formats:
            try:
                dt = datetime.strptime(s, fmt)
                return dt.strftime("%Y-%m-%d %H:%M:%S")
            except Exception:
                continue
        return s


    @staticmethod
    def _is_blank(value: Any) -> bool:
        return value is None or str(value).strip() == ""

    @staticmethod
    def _read_uploaded_text(file_obj) -> str:
        raw = file_obj.read()
        return raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw)

    def _ensure_column(self, conn: sqlite3.Connection, table_name: str, column_name: str, column_sql: str) -> None:
        cols = [r["name"] for r in conn.execute(f"PRAGMA table_info({table_name})").fetchall()]
        if column_name not in cols:
            conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_sql}")

    # ------------------------------------------------------------------
    # Schema
    # ------------------------------------------------------------------
    def ensure_tables(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS svp_profiles (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT,
                    profile_source TEXT,
                    file_type TEXT,
                    location TEXT,
                    instrument_make TEXT,
                    instrument_model TEXT,
                    serial TEXT,
                    rov TEXT,
                    timestamp TEXT,
                    latitude REAL,
                    longitude REAL,
                    coord_e REAL,
                    coord_n REAL,
                    casts TEXT,
                    surface_velocity REAL,
                    mean_velocity REAL,
                    seabed_velocity REAL,
                    bottom_depth REAL,
                    mean_density REAL,
                    temperature_surface REAL,
                    salinity_surface REAL,
                    source_file_name TEXT,
                    source_file_path TEXT,
                    raw_header TEXT,
                    source_000_file TEXT,
                    source_svp_file TEXT,
                    source_000_raw_header TEXT,
                    source_svp_raw_header TEXT,
                    import_mode TEXT,
                    notes TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS svp_points (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    svp_id INTEGER NOT NULL,
                    point_index INTEGER NOT NULL,
                    depth_m REAL NOT NULL,
                    velocity_mps REAL NOT NULL,
                    temperature_c REAL,
                    salinity_psu REAL,
                    density_kgm3 REAL,
                    conductivity_mscm REAL,
                    source_row_text TEXT,
                    FOREIGN KEY (svp_id) REFERENCES svp_profiles(id) ON DELETE CASCADE
                )
                """
            )

            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_svp_points_svp_id
                ON svp_points (svp_id)
                """
            )
            conn.execute(
                """
                          CREATE TABLE IF NOT EXISTS svp_format_setups (
                                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                                 name TEXT,
                                 file_ext TEXT,
                                 delimiter TEXT,
                             
                                 header_line_count INTEGER,
                                 data_header_line_index INTEGER,
                                 data_start_line_index INTEGER,
                             
                                 meta_coordinates_key TEXT,
                                 meta_lat_key TEXT,
                                 meta_lon_key TEXT,
                                 meta_rov_key TEXT,
                                 meta_timestamp_key TEXT,
                                 meta_name_key TEXT,
                                 meta_location_key TEXT,
                                 meta_serial_key TEXT,
                                 meta_make_key TEXT,
                                 meta_model_key TEXT,
                             
                                 col_timestamp TEXT,
                                 col_depth TEXT,
                                 col_velocity TEXT,
                                 col_temperature TEXT,
                                 col_salinity TEXT,
                                 col_density TEXT,
                             
                                 sort_by_depth INTEGER,
                                 clamp_negative_depth_to_zero INTEGER,
                                 pressure_is_depth INTEGER,
                             
                                 notes TEXT,
                             
                                 created_at TEXT,
                                 updated_at TEXT
                             )
            """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_svp_profiles_timestamp
                ON svp_profiles (timestamp)
                """
            )


            self._ensure_column(conn, "svp_profiles", "source_000_file", "TEXT")
            self._ensure_column(conn, "svp_profiles", "source_svp_file", "TEXT")
            self._ensure_column(conn, "svp_profiles", "source_000_raw_header", "TEXT")
            self._ensure_column(conn, "svp_profiles", "source_svp_raw_header", "TEXT")
            self._ensure_column(conn, "svp_profiles", "import_mode", "TEXT")
            self._ensure_column(conn, "svp_points", "conductivity_mscm", "REAL")
            self._ensure_column(conn, "svp_profiles", "dive", "INTEGER")
            self._ensure_column(conn, "svp_profiles", "unit_type", "TEXT")
            self._ensure_column(conn, "svp_profiles", "coord_epsg", "INTEGER")
            self._ensure_column(conn, "svp_profiles", "qc_method", "TEXT")

    # ------------------------------------------------------------------
    # Read
    # ------------------------------------------------------------------
    def list_profiles(self, limit: int | None = None) -> list[dict[str, Any]]:
        sql = """
            SELECT
                p.*,
                COALESCE(pc.points_count, 0) AS points_count
            FROM svp_profiles p
            LEFT JOIN (
                SELECT svp_id, COUNT(*) AS points_count
                FROM svp_points
                GROUP BY svp_id
            ) pc ON pc.svp_id = p.id
            ORDER BY
                CASE WHEN p.timestamp IS NULL OR p.timestamp = '' THEN 1 ELSE 0 END,
                p.timestamp DESC,
                p.id DESC
        """
        params: list[Any] = []
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)

        with self._connect() as conn:
            rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
        return [self._display_profile(row) for row in rows]

    def get_profile(self, svp_id: int) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT
                    p.*,
                    COALESCE(pc.points_count, 0) AS points_count
                FROM svp_profiles p
                LEFT JOIN (
                    SELECT svp_id, COUNT(*) AS points_count
                    FROM svp_points
                    GROUP BY svp_id
                ) pc ON pc.svp_id = p.id
                WHERE p.id = ?
                """,
                (svp_id,),
            ).fetchone()
            profile = dict(row) if row else None
        return self._display_profile(profile) if profile else None

    def _display_profile(self, profile):
        # Read-only correction for historical processed casts which used an arithmetic mean.
        # Historical raw/merged-pair data remains flagged as raw and must be reimported
        # with its .svp before it is eligible for aggregate QC.
        if str(profile.get("profile_source") or "").lower() == "processed" and not profile.get("qc_method"):
            try:
                profile.update(summarize_points(self.get_points(profile["id"])))
                profile["qc_method"] = "harmonic-per-depth"
            except ValueError:
                pass
        return profile_for_display(profile)

    def get_points(self, svp_id: int) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT
                    id,
                    svp_id,
                    point_index,
                    depth_m,
                    velocity_mps,
                    temperature_c,
                    salinity_psu,
                    density_kgm3,
                    conductivity_mscm
                FROM svp_points
                WHERE svp_id = ?
                ORDER BY point_index ASC, depth_m ASC
                """,
                (svp_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def get_full_profile(self, svp_id: int) -> dict[str, Any] | None:
        profile = self.get_profile(svp_id)
        if not profile:
            return None
        profile["points"] = self.get_points(svp_id)
        return profile

    def get_map_data(self) -> dict[str, Any]:
        """Return all SVP positions and RPPreplot coordinates only."""
        with self._connect() as conn:
            svp_rows = [dict(r) for r in conn.execute(
                "SELECT id, name, rov, timestamp, dive, coord_e, coord_n, coord_epsg, latitude, longitude, bottom_depth, profile_source FROM svp_profiles "
                "WHERE coord_e IS NOT NULL AND coord_n IS NOT NULL ORDER BY timestamp, id"
            ).fetchall()]

            tables = [r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()]

            # RP PREPLOT is the only background layer requested for the SVP map.
            # Prefer the canonical project table, but keep common Django/legacy names.
            rp_table = next((name for name in (
                "RPPreplot",
                "baseproject_rppreplot",
                "RP_PREPLOT",
                "rp_preplot",
            ) if name in tables), None)

            preplot: list[dict[str, Any]] = []
            if rp_table:
                safe = rp_table.replace('"', '""')
                columns = [r["name"] for r in conn.execute(
                    f'PRAGMA table_info("{safe}")'
                ).fetchall()]
                cmap = {c.lower(): c for c in columns}

                # The primary expected coordinate names are X and Y.
                xcol = next((cmap[k] for k in ("x", "easting", "preploteasting") if k in cmap), None)
                ycol = next((cmap[k] for k in ("y", "northing", "preplotnorthing") if k in cmap), None)
                linecol = next((cmap[k] for k in ("line", "rline", "linename") if k in cmap), None)
                pointcol = next((cmap[k] for k in ("point", "station", "points") if k in cmap), None)

                if xcol and ycol:
                    select = [f'"{xcol}" AS x', f'"{ycol}" AS y']
                    select.append(f'"{linecol}" AS line' if linecol else 'NULL AS line')
                    select.append(f'"{pointcol}" AS point' if pointcol else 'NULL AS point')
                    rows = conn.execute(
                        f'SELECT {", ".join(select)} FROM "{safe}" '
                        f'WHERE "{xcol}" IS NOT NULL AND "{ycol}" IS NOT NULL'
                    ).fetchall()
                    preplot = [{**dict(r), "table": rp_table} for r in rows]

            return {
                "svp": svp_rows,
                "preplot": preplot,
                "preplot_table": rp_table,
            }

    # ------------------------------------------------------------------
    # Create / Update / Delete
    # ------------------------------------------------------------------
    def create_profile(
        self,
        profile: dict[str, Any],
        points: list[dict[str, Any]],
    ) -> int:
        if not points:
            raise ValueError("SVP profile must contain at least one point.")

        profile = dict(profile)
        profile.update(summarize_points(points))
        profile["qc_method"] = "harmonic-per-depth"
        now = self._utcnow_str()

        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO svp_profiles (
                    name,
                    profile_source,
                    file_type,
                    location,
                    instrument_make,
                    instrument_model,
                    serial,
                    rov,
                    timestamp,
                    latitude,
                    longitude,
                    coord_e,
                    coord_n,
                    casts,
                    surface_velocity,
                    mean_velocity,
                    seabed_velocity,
                    bottom_depth,
                    mean_density,
                    temperature_surface,
                    salinity_surface,
                    source_file_name,
                    source_file_path,
                    raw_header,
                    source_000_file,
                    source_svp_file,
                    source_000_raw_header,
                    source_svp_raw_header,
                    import_mode,
                    notes,
                    created_at,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    self._clean_text(profile.get("name")),
                    self._clean_text(profile.get("profile_source")),
                    self._clean_text(profile.get("file_type")),
                    self._clean_text(profile.get("location")),
                    self._clean_text(profile.get("instrument_make")),
                    self._clean_text(profile.get("instrument_model")),
                    self._clean_text(profile.get("serial")),
                    self._clean_text(profile.get("rov")),
                    self._parse_datetime_flexible(profile.get("timestamp")),
                    self._to_float(profile.get("latitude")),
                    self._to_float(profile.get("longitude")),
                    self._to_float(profile.get("coord_e")),
                    self._to_float(profile.get("coord_n")),
                    self._clean_text(profile.get("casts")),
                    self._to_float(profile.get("surface_velocity")),
                    self._to_float(profile.get("mean_velocity")),
                    self._to_float(profile.get("seabed_velocity")),
                    self._to_float(profile.get("bottom_depth")),
                    self._to_float(profile.get("mean_density")),
                    self._to_float(profile.get("temperature_surface")),
                    self._to_float(profile.get("salinity_surface")),
                    self._clean_text(profile.get("source_file_name")),
                    self._clean_text(profile.get("source_file_path")),
                    profile.get("raw_header"),
                    self._clean_text(profile.get("source_000_file")),
                    self._clean_text(profile.get("source_svp_file")),
                    profile.get("source_000_raw_header"),
                    profile.get("source_svp_raw_header"),
                    self._clean_text(profile.get("import_mode")),
                    self._clean_text(profile.get("notes")),
                    now,
                    now,
                ),
            )
            svp_id = int(cur.lastrowid)
            conn.execute("UPDATE svp_profiles SET dive=?, unit_type=?, coord_epsg=?, qc_method=? WHERE id=?",
                         (profile.get("dive"), profile.get("unit_type"), profile.get("coord_epsg"), profile.get("qc_method"), svp_id))
            self._insert_points(conn, svp_id, points)
            return svp_id

    def update_profile(
        self,
        svp_id: int,
        profile: dict[str, Any],
        points: list[dict[str, Any]] | None = None,
        replace_points: bool = False,
    ) -> None:
        profile = dict(profile)
        if replace_points:
            if not points:
                raise ValueError("Cannot replace SVP with empty points.")
            profile.update(summarize_points(points))
            profile["qc_method"] = "harmonic-per-depth"
        now = self._utcnow_str()

        with self._connect() as conn:
            conn.execute(
                """
                UPDATE svp_profiles
                SET
                    name = ?,
                    profile_source = ?,
                    file_type = ?,
                    location = ?,
                    instrument_make = ?,
                    instrument_model = ?,
                    serial = ?,
                    rov = ?,
                    timestamp = ?,
                    latitude = ?,
                    longitude = ?,
                    coord_e = ?,
                    coord_n = ?,
                    casts = ?,
                    surface_velocity = ?,
                    mean_velocity = ?,
                    seabed_velocity = ?,
                    bottom_depth = ?,
                    mean_density = ?,
                    temperature_surface = ?,
                    salinity_surface = ?,
                    source_file_name = ?,
                    source_file_path = ?,
                    raw_header = ?,
                    source_000_file = ?,
                    source_svp_file = ?,
                    source_000_raw_header = ?,
                    source_svp_raw_header = ?,
                    import_mode = ?,
                    notes = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    self._clean_text(profile.get("name")),
                    self._clean_text(profile.get("profile_source")),
                    self._clean_text(profile.get("file_type")),
                    self._clean_text(profile.get("location")),
                    self._clean_text(profile.get("instrument_make")),
                    self._clean_text(profile.get("instrument_model")),
                    self._clean_text(profile.get("serial")),
                    self._clean_text(profile.get("rov")),
                    self._parse_datetime_flexible(profile.get("timestamp")),
                    self._to_float(profile.get("latitude")),
                    self._to_float(profile.get("longitude")),
                    self._to_float(profile.get("coord_e")),
                    self._to_float(profile.get("coord_n")),
                    self._clean_text(profile.get("casts")),
                    self._to_float(profile.get("surface_velocity")),
                    self._to_float(profile.get("mean_velocity")),
                    self._to_float(profile.get("seabed_velocity")),
                    self._to_float(profile.get("bottom_depth")),
                    self._to_float(profile.get("mean_density")),
                    self._to_float(profile.get("temperature_surface")),
                    self._to_float(profile.get("salinity_surface")),
                    self._clean_text(profile.get("source_file_name")),
                    self._clean_text(profile.get("source_file_path")),
                    profile.get("raw_header"),
                    self._clean_text(profile.get("source_000_file")),
                    self._clean_text(profile.get("source_svp_file")),
                    profile.get("source_000_raw_header"),
                    profile.get("source_svp_raw_header"),
                    self._clean_text(profile.get("import_mode")),
                    self._clean_text(profile.get("notes")),
                    now,
                    svp_id,
                ),
            )

            conn.execute("UPDATE svp_profiles SET dive=COALESCE(?,dive), unit_type=COALESCE(?,unit_type), coord_epsg=COALESCE(?,coord_epsg), qc_method=COALESCE(?,qc_method) WHERE id=?",
                         (profile.get("dive"), profile.get("unit_type"), profile.get("coord_epsg"), profile.get("qc_method"), svp_id))
            if replace_points:
                conn.execute("DELETE FROM svp_points WHERE svp_id = ?", (svp_id,))
                if points:
                    self._insert_points(conn, svp_id, points)

    def delete_profile(self, svp_id: int) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM svp_points WHERE svp_id = ?", (svp_id,))
            conn.execute("DELETE FROM svp_profiles WHERE id = ?", (svp_id,))

    def clone_profile(self, svp_id: int, new_name: str | None = None) -> int:
        full = self.get_full_profile(svp_id)
        if not full:
            raise ValueError(f"SVP profile id={svp_id} not found.")

        points = full.pop("points", [])
        full.pop("id", None)
        full.pop("points_count", None)
        full.pop("created_at", None)
        full.pop("updated_at", None)

        if new_name:
            full["name"] = new_name
        else:
            full["name"] = f"{full.get('name') or 'SVP'} (copy)"

        return self.create_profile(profile=full, points=points)

    def _insert_points(self, conn: sqlite3.Connection, svp_id: int, points: list[dict[str, Any]]) -> None:
        rows = []
        for idx, p in enumerate(points):
            depth = self._to_float(p.get("depth_m"))
            velocity = self._to_float(p.get("velocity_mps"))
            if depth is None or velocity is None:
                continue

            rows.append(
                (
                    svp_id,
                    idx,
                    depth,
                    velocity,
                    self._to_float(p.get("temperature_c")),
                    self._to_float(p.get("salinity_psu")),
                    self._to_float(p.get("density_kgm3")),
                    self._to_float(p.get("conductivity_mscm")),
                    p.get("source_row_text"),
                )
            )

        if not rows:
            raise ValueError("No valid SVP points to insert.")

        conn.executemany(
            """
            INSERT INTO svp_points (
                svp_id,
                point_index,
                depth_m,
                velocity_mps,
                temperature_c,
                salinity_psu,
                density_kgm3,
                conductivity_mscm,
                source_row_text
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )

    # ------------------------------------------------------------------
    # Import helpers
    # ------------------------------------------------------------------

    def _parse_text_with_saved_config(self, text: str, *, config_id: int, detected_name: str) -> dict[str, Any]:
        cfg = self.get_format_config(int(config_id))
        if not cfg:
            raise ValueError(f"Config id={config_id} not found.")

        from .svp_format_setup import SVPFormatSetup
        from .svp_parser import SVPParser

        setup = SVPFormatSetup(
            format_name=cfg.get("name") or cfg.get("config_name") or "saved_config",
            file_ext=cfg.get("file_ext"),
            delimiter=cfg.get("delimiter"),
            header_line_count=cfg.get("header_line_count"),
            data_header_line_index=cfg.get("data_header_line_index"),
            data_start_line_index=cfg.get("data_start_line_index"),
            meta_coordinates_key=cfg.get("meta_coordinates_key"),
            meta_lat_key=cfg.get("meta_lat_key"),
            meta_lon_key=cfg.get("meta_lon_key"),
            meta_rov_key=cfg.get("meta_rov_key"),
            meta_timestamp_key=cfg.get("meta_timestamp_key"),
            meta_name_key=cfg.get("meta_name_key"),
            meta_location_key=cfg.get("meta_location_key"),
            meta_serial_key=cfg.get("meta_serial_key"),
            meta_make_key=cfg.get("meta_make_key"),
            meta_model_key=cfg.get("meta_model_key"),
            col_timestamp=cfg.get("col_timestamp"),
            col_depth=cfg.get("col_depth"),
            col_velocity=cfg.get("col_velocity"),
            col_temperature=cfg.get("col_temperature"),
            col_salinity=cfg.get("col_salinity"),
            col_density=cfg.get("col_density"),
            col_conductivity=cfg.get("col_conductivity"),
            sort_by_depth=bool(cfg.get("sort_by_depth")),
            clamp_negative_depth_to_zero=bool(cfg.get("clamp_negative_depth_to_zero")),
            pressure_is_depth=bool(cfg.get("pressure_is_depth")),
        )

        return SVPParser.parse(text, setup)


    def _find_existing_cast(self, *filenames):
        """Match both companion extensions, even when uploaded in different batches.

        Prefer exact case-insensitive stems. Timestamp+instrument serial is the
        fallback for older naming conventions; ambiguous historical duplicates
        are never auto-deleted or silently merged.
        """
        names = [Path(str(n)).name for n in filenames if n]
        stems = {Path(n).stem.casefold() for n in names}
        identities = {(i["timestamp"], i["serial"]) for n in names
                      if (i := filename_identity(n))["timestamp"] and i["serial"]}
        exact, fallback = [], []
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM svp_profiles").fetchall()
        for row in rows:
            stored = [row[k] for k in ("source_000_file", "source_svp_file", "source_file_name") if row[k]]
            # Older merged pairs occasionally used "raw.000 + processed.svp".
            stored = [part.strip() for value in stored for part in str(value).split(" + ")]
            if any(Path(n).stem.casefold() in stems for n in stored):
                exact.append(row)
                continue
            if any((i["timestamp"], i["serial"]) in identities for n in stored
                   if (i := filename_identity(n))["timestamp"] and i["serial"]):
                fallback.append(row)
        candidates = exact + fallback
        if len(candidates) > 1:
            raise ValueError("Multiple existing casts match this .000/.svp pair. Resolve the historical duplicate rows first.")
        return dict(candidates[0]) if candidates else None

    def _import_cast(self, file_000=None, file_svp=None, *, name=None, notes=None,
                     rov=None, coord_e=None, coord_n=None, instrument_model=None,
                     config_id=None, dive=None, coord_epsg=None):
        if file_000 is None and file_svp is None:
            raise ValueError("No SVP file supplied.")
        raw_name = getattr(file_000, "name", None)
        svp_name = getattr(file_svp, "name", None)
        source = svp_name or raw_name
        identity = filename_identity(source)
        raw_text = self._read_uploaded_text(file_000) if file_000 is not None else None
        raw_meta = {}
        raw_header = None
        if raw_text is not None:
            head = []
            for line in raw_text.splitlines():
                head.append(line)
                if line.startswith("Date / Time"):
                    break
                if "\t" in line:
                    key, value = line.split("\t", 1)
                    raw_meta[key.strip(" :")] = value.strip()
            raw_header = "\n".join(head)

        prior = self._find_existing_cast(raw_name, svp_name)
        raw_dive = getattr(file_000, "dive", None)
        svp_dive = getattr(file_svp, "dive", None)
        if raw_dive is not None and svp_dive is not None and raw_dive != svp_dive:
            raise ValueError("Dive number mismatch between .000 and .svp folder metadata.")
        detected_dive = svp_dive or raw_dive or dive_from_name(source) or dive
        if prior and prior.get("dive") is not None and detected_dive is not None and int(prior["dive"]) != int(detected_dive):
            raise ValueError("The incoming dive number conflicts with the existing profile.")
        if file_svp is None and prior and str(prior.get("profile_source") or "").lower() == "processed":
            # Companion raw file arriving later is metadata only. Do not parse
            # or replace the processed sound-speed/density samples.
            if not raw_header or not raw_meta.get("Serial No."):
                raise ValueError("Invalid raw .000 file: missing instrument serial.")
            raw_serial = raw_meta.get("Serial No.")
            if prior.get("serial") and str(prior["serial"]) != str(raw_serial):
                raise ValueError("SN mismatch between the stored processed SVP and raw file.")
            prior["serial"] = prior.get("serial") or raw_serial
            prior["timestamp"] = self._parse_datetime_flexible(raw_meta.get("Time Stamp")) or prior.get("timestamp") or identity["timestamp"]
            prior["instrument_model"] = prior.get("instrument_model") or raw_meta.get("Model Name")
            prior["dive"] = prior.get("dive") if prior.get("dive") is not None else detected_dive
            prior["source_000_file"] = raw_name
            prior["source_000_raw_header"] = raw_header
            prior["file_type"] = "000+svp"
            prior["import_mode"] = "processed_pair"
            if not prior.get("coord_epsg") and coord_epsg and prior.get("coord_e") is not None and prior.get("coord_n") is not None:
                prior["coord_epsg"] = parse_utm_epsg(coord_epsg)
                prior["latitude"], prior["longitude"] = utm_to_wgs84(prior["coord_e"], prior["coord_n"], prior["coord_epsg"])
            self.update_profile(int(prior["id"]), prior, replace_points=False)
            return int(prior["id"])

        if file_svp is not None:
            text = self._read_uploaded_text(file_svp)
            # A saved .000 format must not override the standard processed SVP
            # data. A saved .svp format still works when explicitly selected.
            cfg = self.get_format_config(int(config_id)) if config_id else None
            if cfg and str(cfg.get("file_ext") or "").lower() == ".svp":
                parsed = self._parse_text_with_saved_config(text, config_id=int(config_id), detected_name=svp_name)
            else:
                parsed = self.parse_svp_text(text)
            profile = dict(parsed["profile"])
            points = parsed["points"]
            profile["profile_source"] = "Processed"
            profile["file_type"] = "000+svp" if file_000 is not None else "svp"
            profile["import_mode"] = "processed_pair" if file_000 is not None else "standalone_svp"
            profile["source_svp_raw_header"] = profile.get("raw_header")
            if profile.get("serial") and raw_meta.get("Serial No.") and str(profile["serial"]) != str(raw_meta["Serial No."]):
                raise ValueError("SN mismatch between the processed SVP and raw file.")
        else:
            parsed = (self._parse_text_with_saved_config(raw_text, config_id=int(config_id), detected_name=raw_name)
                      if config_id else self.parse_000_text(raw_text))
            profile, points = dict(parsed["profile"]), parsed["points"]
            profile["profile_source"] = "Raw"
            profile["file_type"] = "000"
            profile["import_mode"] = "raw_only"

        profile["name"] = name or Path(source).stem
        profile["source_file_name"] = source
        profile["source_000_file"] = raw_name
        profile["source_svp_file"] = svp_name
        profile["source_000_raw_header"] = raw_header
        profile["timestamp"] = self._parse_datetime_flexible(raw_meta.get("Time Stamp")) or identity["timestamp"] or profile.get("timestamp")
        profile["serial"] = profile.get("serial") or raw_meta.get("Serial No.") or identity["serial"]
        profile["unit_type"] = identity["unit_type"] or (re.search(r"(?i)SVX2", str(profile.get("instrument_model") or "")) and "SVX2") or profile.get("instrument_model")
        for field, value in {"rov": rov, "coord_e": coord_e, "coord_n": coord_n,
                             "instrument_model": instrument_model}.items():
            if self._is_blank(profile.get(field)) and not self._is_blank(value):
                profile[field] = self._to_float(value) if field in ("coord_e", "coord_n") else str(value).strip()
        profile["instrument_model"] = profile.get("instrument_model") or raw_meta.get("Model Name")
        profile["dive"] = detected_dive
        profile["coord_epsg"] = parse_utm_epsg(coord_epsg)
        if profile["coord_epsg"] and profile.get("coord_e") is not None and profile.get("coord_n") is not None:
            profile["latitude"], profile["longitude"] = utm_to_wgs84(profile["coord_e"], profile["coord_n"], profile["coord_epsg"])
        # Header Latitude is sometimes a processing setting, not the actual location.
        else:
            profile["latitude"] = profile["longitude"] = None
        if notes:
            profile["notes"] = notes

        # Promote a previously raw-only cast, or refresh the same complete cast.
        if prior:
            if profile.get("serial") and prior.get("serial") and str(profile["serial"]) != str(prior["serial"]):
                raise ValueError("Instrument serial differs from the existing cast.")
            if file_000 is None and prior.get("source_000_file") and prior.get("timestamp"):
                profile["timestamp"] = prior["timestamp"]
            for field in ("dive", "rov", "coord_e", "coord_n", "coord_epsg", "notes", "source_000_file", "source_000_raw_header", "source_svp_file", "source_svp_raw_header"):
                if self._is_blank(profile.get(field)):
                    profile[field] = prior.get(field)
            if profile.get("source_000_file") and profile.get("source_svp_file"):
                profile["file_type"] = "000+svp"
                profile["import_mode"] = "processed_pair" if profile.get("profile_source") == "Processed" else "raw_pair_legacy"
            if profile.get("coord_epsg") and profile.get("coord_e") is not None and profile.get("coord_n") is not None:
                profile["latitude"], profile["longitude"] = utm_to_wgs84(profile["coord_e"], profile["coord_n"], profile["coord_epsg"])
            self.update_profile(int(prior["id"]), profile, points, replace_points=True)
            return int(prior["id"])
        return self.create_profile(profile, points)

    def import_uploaded_profile(self, file_000_obj, file_svp_obj=None, **kwargs):
        return self._import_cast(file_000_obj, file_svp_obj, **kwargs)

    def import_standalone_svp(self, file_svp_obj, **kwargs):
        return self._import_cast(None, file_svp_obj, **kwargs)

    def import_uploaded_batch(self, files, *, name=None, notes=None, rov=None, coord_e=None,
                              coord_n=None, instrument_model=None, config_id=None, dive=None,
                              coord_epsg=None):
        from .svp_archive import expand_uploads
        upload_files, ignored = expand_uploads(list(files or []))
        if dive not in (None, ""):
            dive = int(dive)
            if dive < 0:
                raise ValueError("Dive number must be nonnegative.")
        else:
            dive = None
        coord_epsg = parse_utm_epsg(coord_epsg)
        raw_files = [f for f in upload_files if Path(f.name).suffix.lower() == ".000"]
        proc_files = [f for f in upload_files if Path(f.name).suffix.lower() == ".svp"]
        unused = {id(f) for f in proc_files}
        pairs = []
        for raw in raw_files:
            exact = [f for f in proc_files if id(f) in unused and Path(f.name).stem.lower() == Path(raw.name).stem.lower()]
            if not exact:
                key = filename_identity(raw.name)
                exact = [f for f in proc_files if id(f) in unused and key["timestamp"] and key["serial"]
                         and (lambda other: other["timestamp"] == key["timestamp"] and other["serial"] == key["serial"])(filename_identity(f.name))]
            if len(exact) > 1:
                raise ValueError(f"Ambiguous .svp match for {raw.name}")
            match = exact[0] if exact else None
            if match is not None:
                unused.remove(id(match))
            pairs.append((raw, match))
        pairs.extend((None, f) for f in proc_files if id(f) in unused)
        imported, failed, missing_svp, missing_000 = [], [], [], []
        for raw, proc in pairs:
            try:
                profile_id = self._import_cast(raw, proc, name=name if len(pairs)==1 else None,
                    notes=notes, rov=rov, coord_e=coord_e, coord_n=coord_n,
                    instrument_model=instrument_model, config_id=config_id,
                    dive=dive, coord_epsg=coord_epsg)
                stored = self.get_profile(profile_id)
                imported.append({"profile_id": profile_id, "file_000": stored.get("source_000_file"), "file_svp": stored.get("source_svp_file")})
                if not stored.get("source_svp_file"):
                    missing_svp.append(stored.get("name"))
                if not stored.get("source_000_file"):
                    missing_000.append(stored.get("name"))
            except Exception as exc:
                failed.append({"file": (proc or raw).name, "error": str(exc)})
        return {"success": bool(imported), "imported_count":len(imported), "failed_count":len(failed),
                "missing_svp_count":len(missing_svp), "imported":imported, "failed":failed,
                "missing_svp":missing_svp, "missing_000_count":len(missing_000), "missing_000":missing_000, "ignored":ignored}

    def import_file(
        self,
        file_path: str | Path,
        *,
        name: str | None = None,
        notes: str | None = None,
    ) -> int:
        path = Path(file_path)
        ext = path.suffix.lower()

        if ext == ".svp":
            parsed = self.parse_svp_text(path.read_text(encoding="utf-8", errors="ignore"))
        elif ext == ".000":
            parsed = self.parse_000_text(path.read_text(encoding="utf-8", errors="ignore"))
        elif ext in {".csv", ".txt"}:
            parsed = self.parse_csv_text(path.read_text(encoding="utf-8", errors="ignore"))
        else:
            raise ValueError(f"Unsupported SVP file type: {ext}")

        profile = parsed["profile"]
        points = parsed["points"]

        if name:
            profile["name"] = name
        if notes:
            profile["notes"] = notes

        profile["source_file_name"] = path.name
        profile["source_file_path"] = str(path)

        return self.create_profile(profile=profile, points=points)


    # ------------------------------------------------------------------
    # Parsers
    # ------------------------------------------------------------------
    def parse_svp_text(self, text: str) -> dict[str, Any]:
        """
        Parse common SVP file format like your MIDAS SVX2 .svp sample.
        """
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        header_map: dict[str, str] = {}
        points: list[dict[str, Any]] = []

        header_line_idx: int | None = None

        for i, line in enumerate(lines):
            if line.startswith("[") and line.endswith("]") and "=" in line:
                inner = line[1:-1]
                key, value = inner.split("=", 1)
                header_map[key.strip()] = value.strip()
                continue

            if "depth" in line.lower() and "sound velocity" in line.lower() and "," in line:
                header_line_idx = i
                break

        if header_line_idx is None:
            raise ValueError("SVP file header row not found.")

        csv_header = [h.strip() for h in lines[header_line_idx].split(",")]
        velocity_col = next((h for h in csv_header if "calculated sound velocity" in h.lower()), None)
        velocity_col = velocity_col or next((h for h in csv_header if "sound velocity" in h.lower()), None)
        depth_col = next((h for h in csv_header if "depth" in h.lower()), None)
        if not velocity_col or not depth_col:
            raise ValueError("Missing depth or sound velocity column.")

        for raw_line in lines[header_line_idx + 1 :]:
            parts = [p.strip() for p in raw_line.split(",")]
            if len(parts) < 2:
                continue

            row = dict(zip(csv_header, parts))
            depth = self._to_float(row.get(depth_col))
            vel = self._to_float(row.get(velocity_col))

            if depth is None or vel is None:
                continue

            points.append(
                {
                    "depth_m": depth,
                    "velocity_mps": vel,
                    "temperature_c": self._to_float(row.get("Temperature:C")),
                    "salinity_psu": self._to_float(row.get("Salinity:PSU")),
                    "density_kgm3": self._to_float(row.get("Density:kg/m^3")),
                    "conductivity_mscm": self._to_float(next((v for k,v in row.items() if "conductivity" in k.lower()), None)),
                    "source_row_text": raw_line,
                }
            )

        if not points:
            raise ValueError("No valid SVP points found in .svp file.")

        first = points[0]
        last = points[-1]

        velocities = [p["velocity_mps"] for p in points if p.get("velocity_mps") is not None]
        densities = [p["density_kgm3"] for p in points if p.get("density_kgm3") is not None]

        coord_e, coord_n = self._parse_coordinates_en(header_map.get("Coordinates"))

        profile = {
            "name": header_map.get("Name"),
            "profile_source": header_map.get("Profile Source"),
            "file_type": "svp",
            "location": header_map.get("Location"),
            "instrument_make": header_map.get("Instrument:Make"),
            "instrument_model": header_map.get("Instrument:Model"),
            "serial": header_map.get("Serial"),
            "rov": header_map.get("ROV"),
            "timestamp": None,
            "latitude": self._to_float(header_map.get("Latitude")),
            "longitude": self._to_float(header_map.get("Longitude")),
            "coord_e": coord_e,
            "coord_n": coord_n,
            "casts": header_map.get("Casts"),
            "surface_velocity": first.get("velocity_mps"),
            "mean_velocity": (sum(velocities) / len(velocities)) if velocities else None,
            "seabed_velocity": last.get("velocity_mps"),
            "bottom_depth": last.get("depth_m"),
            "mean_density": (sum(densities) / len(densities)) if densities else None,
            "temperature_surface": first.get("temperature_c"),
            "salinity_surface": first.get("salinity_psu"),
            "raw_header": "\n".join(lines[: header_line_idx + 1]),
            "notes": None,
        }

        profile.update(summarize_points(points))
        return {"profile": profile, "points": points}

    def parse_000_text(self, text: str) -> dict[str, Any]:
        """
        Parse MIDAS .000 raw log.
        Uses Calc. SOUND VELOCITY and PRESSURE/DEPTH.
        """
        lines = [ln.rstrip("\n") for ln in text.splitlines() if ln.strip()]
        meta: dict[str, str] = {}

        table_header_idx: int | None = None
        table_header: list[str] = []

        for i, line in enumerate(lines):
            if "\t" in line and not line.startswith("Date / Time"):
                key, value = line.split("\t", 1)
                meta[key.strip(" :")] = value.strip()
                continue

            if line.startswith("Date / Time"):
                table_header_idx = i
                table_header = [c.strip() for c in line.split("\t")]
                break

        if table_header_idx is None:
            raise ValueError("No data table found in .000 file.")

        points: list[dict[str, Any]] = []
        timestamp_first: str | None = None

        for raw_line in lines[table_header_idx + 1 :]:
            parts = [c.strip() for c in raw_line.split("\t")]
            if len(parts) != len(table_header):
                continue

            row = dict(zip(table_header, parts))

            if timestamp_first is None:
                timestamp_first = row.get("Date / Time")

            depth = self._to_float(row.get("PRESSURE;M"))
            velocity = self._to_float(row.get("Calc. SOUND VELOCITY;M/SEC"))

            if depth is None or velocity is None:
                continue

            if depth < 0:
                depth = 0.0

            points.append(
                {
                    "depth_m": depth,
                    "velocity_mps": velocity,
                    "temperature_c": self._to_float(row.get("TEMPERATURE;C")),
                    "salinity_psu": self._to_float(row.get("Calc. SALINITY;PSU")),
                    "density_kgm3": self._to_float(row.get("Calc. DENSITY;KG/M3")),
                    "conductivity_mscm": self._to_float(row.get("CONDUCTIVITY;MS/CM")),
                    "source_row_text": raw_line,
                }
            )

        if not points:
            raise ValueError("No valid points found in .000 file.")

        points.sort(key=lambda x: (x["depth_m"], x["velocity_mps"]))

        first = points[0]
        last = points[-1]
        velocities = [p["velocity_mps"] for p in points if p.get("velocity_mps") is not None]
        densities = [p["density_kgm3"] for p in points if p.get("density_kgm3") is not None]

        profile = {
            "name": meta.get("Site Information") or meta.get("File Name"),
            "profile_source": "Raw",
            "file_type": "000",
            "location": meta.get("Site Information"),
            "instrument_make": None,
            "instrument_model": meta.get("Model Name"),
            "serial": meta.get("Serial No."),
            "rov": None,
            "timestamp": self._parse_datetime_flexible(meta.get("Time Stamp") or timestamp_first),
            "latitude": None,
            "longitude": None,
            "coord_e": None,
            "coord_n": None,
            "casts": None,
            "surface_velocity": first.get("velocity_mps"),
            "mean_velocity": (sum(velocities) / len(velocities)) if velocities else None,
            "seabed_velocity": last.get("velocity_mps"),
            "bottom_depth": last.get("depth_m"),
            "mean_density": (sum(densities) / len(densities)) if densities else None,
            "temperature_surface": first.get("temperature_c"),
            "salinity_surface": first.get("salinity_psu"),
            "raw_header": "\n".join(lines[: table_header_idx + 1]),
            "notes": None,
        }

        return {"profile": profile, "points": points}

    def parse_csv_text(self, text: str) -> dict[str, Any]:
        """
        Generic CSV/TXT parser.
        Accepts headers like:
          depth, velocity
          depth_m, sound_velocity
          z, sv
        """
        stream = io.StringIO(text)
        sample = stream.read(4096)
        stream.seek(0)

        try:
            dialect = csv.Sniffer().sniff(sample, delimiters=",;\t")
        except Exception:
            dialect = csv.excel

        reader = csv.DictReader(stream, dialect=dialect)
        if not reader.fieldnames:
            raise ValueError("CSV header not found.")

        field_map = {name.strip().lower(): name for name in reader.fieldnames}

        depth_key = self._find_any(
            field_map,
            ["depth", "depth_m", "z", "dep", "pressure", "pressure_m"],
        )
        vel_key = self._find_any(
            field_map,
            ["velocity", "velocity_mps", "soundvelocity", "sound_velocity", "sv", "vel"],
        )
        temp_key = self._find_any(field_map, ["temperature", "temperature_c", "temp", "t"])
        sal_key = self._find_any(field_map, ["salinity", "salinity_psu", "psu"])
        dens_key = self._find_any(field_map, ["density", "density_kgm3"])

        if not depth_key or not vel_key:
            raise ValueError("CSV must contain depth and velocity columns.")

        points: list[dict[str, Any]] = []

        for row in reader:
            depth = self._to_float(row.get(depth_key))
            velocity = self._to_float(row.get(vel_key))
            if depth is None or velocity is None:
                continue

            points.append(
                {
                    "depth_m": depth,
                    "velocity_mps": velocity,
                    "temperature_c": self._to_float(row.get(temp_key)) if temp_key else None,
                    "salinity_psu": self._to_float(row.get(sal_key)) if sal_key else None,
                    "density_kgm3": self._to_float(row.get(dens_key)) if dens_key else None,
                    "source_row_text": str(row),
                }
            )

        if not points:
            raise ValueError("No valid points found in CSV/TXT.")

        points.sort(key=lambda x: x["depth_m"])
        first = points[0]
        last = points[-1]
        velocities = [p["velocity_mps"] for p in points]
        densities = [p["density_kgm3"] for p in points if p.get("density_kgm3") is not None]

        profile = {
            "name": "Imported CSV SVP",
            "profile_source": "Imported",
            "file_type": "csv",
            "location": None,
            "instrument_make": None,
            "instrument_model": None,
            "serial": None,
            "rov": None,
            "timestamp": None,
            "latitude": None,
            "longitude": None,
            "coord_e": None,
            "coord_n": None,
            "casts": None,
            "surface_velocity": first.get("velocity_mps"),
            "mean_velocity": (sum(velocities) / len(velocities)) if velocities else None,
            "seabed_velocity": last.get("velocity_mps"),
            "bottom_depth": last.get("depth_m"),
            "mean_density": (sum(densities) / len(densities)) if densities else None,
            "temperature_surface": first.get("temperature_c"),
            "salinity_surface": first.get("salinity_psu"),
            "raw_header": ",".join(reader.fieldnames),
            "notes": None,
        }

        return {"profile": profile, "points": points}

    @staticmethod
    def _find_any(field_map: dict[str, str], candidates: list[str]) -> str | None:
        for c in candidates:
            if c in field_map:
                return field_map[c]
        return None

    @staticmethod
    def _parse_coordinates_en(value: str | None) -> tuple[float | None, float | None]:
        """
        Parses strings like:
            'E 368720.33, N 3038790.54'
        """
        if not value:
            return None, None

        try:
            cleaned = value.replace(",", " ").replace("E", "").replace("N", "").split()
            nums = [float(x) for x in cleaned if x.replace(".", "", 1).replace("-", "", 1).isdigit()]
            if len(nums) >= 2:
                return nums[0], nums[1]
        except Exception:
            pass
        return None, None

    # ------------------------------------------------------------------
    # Optional helpers
    # ------------------------------------------------------------------
    def find_profile_for_timestamp(self, ts: str) -> dict[str, Any] | None:
        """
        Returns latest SVP profile at or before given timestamp.
        """
        ts_norm = self._parse_datetime_flexible(ts)
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT
                    p.*,
                    COALESCE(pc.points_count, 0) AS points_count
                FROM svp_profiles p
                LEFT JOIN (
                    SELECT svp_id, COUNT(*) AS points_count
                    FROM svp_points
                    GROUP BY svp_id
                ) pc ON pc.svp_id = p.id
                WHERE p.timestamp IS NOT NULL
                  AND p.timestamp <= ?
                ORDER BY p.timestamp DESC
                LIMIT 1
                """,
                (ts_norm,),
            ).fetchone()
            return dict(row) if row else None

    def delete_all_profiles(self) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM svp_points")
            conn.execute("DELETE FROM svp_profiles")

    def import_uploaded_file(self, file_obj, *, file_name=None, name=None, notes=None, config_id=None) -> int:
        raw = file_obj.read()
        text = raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw)

        detected_name = file_name or getattr(file_obj, "name", None) or "uploaded_file"

        if config_id:
            cfg = self.get_format_config(int(config_id))
            if not cfg:
                raise ValueError(f"Config id={config_id} not found.")

            from .svp_format_setup import SVPFormatSetup
            from .svp_parser import SVPParser

            setup = SVPFormatSetup(
                format_name=cfg.get("name") or "saved_config",
                file_ext=cfg.get("file_ext"),
                delimiter=cfg.get("delimiter"),
                header_line_count=cfg.get("header_line_count"),
                data_header_line_index=cfg.get("data_header_line_index"),
                data_start_line_index=cfg.get("data_start_line_index"),
                meta_coordinates_key=cfg.get("meta_coordinates_key"),
                meta_lat_key=cfg.get("meta_lat_key"),
                meta_lon_key=cfg.get("meta_lon_key"),
                meta_rov_key=cfg.get("meta_rov_key"),
                meta_timestamp_key=cfg.get("meta_timestamp_key"),
                meta_name_key=cfg.get("meta_name_key"),
                meta_location_key=cfg.get("meta_location_key"),
                meta_serial_key=cfg.get("meta_serial_key"),
                meta_make_key=cfg.get("meta_make_key"),
                meta_model_key=cfg.get("meta_model_key"),
                col_timestamp=cfg.get("col_timestamp"),
                col_depth=cfg.get("col_depth"),
                col_velocity=cfg.get("col_velocity"),
                col_temperature=cfg.get("col_temperature"),
                col_salinity=cfg.get("col_salinity"),
                col_density=cfg.get("col_density"),
            col_conductivity=cfg.get("col_conductivity"),
                sort_by_depth=bool(cfg.get("sort_by_depth")),
                clamp_negative_depth_to_zero=bool(cfg.get("clamp_negative_depth_to_zero")),
                pressure_is_depth=bool(cfg.get("pressure_is_depth")),
            )

            parsed = SVPParser.parse(text, setup)
        else:
            from .svp_parser import SVPParser
            setup = SVPParser.detect_setup(text, detected_name)
            parsed = SVPParser.parse(text, setup)

        profile = parsed["profile"]
        points = parsed["points"]

        if name:
            profile["name"] = name
        if notes:
            profile["notes"] = notes

        profile["source_file_name"] = detected_name

        return self.create_profile(profile=profile, points=points)



    def list_format_configs(self) -> list[dict]:
        """Return saved configs without duplicate display names (newest wins)."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT *
                FROM svp_format_setups
                ORDER BY id DESC
                """
            ).fetchall()

        unique = {}
        for row in rows:
            item = dict(row)
            name = str(item.get("name") or item.get("config_name") or "").strip()
            key = name.casefold()
            if key not in unique:
                unique[key] = item
        return list(unique.values())

    def export_format_config_to_json(self, config_id: int) -> str:
        row = self.get_format_config(config_id)
        if not row:
            raise ValueError(f"SVP config id={config_id} not found.")

        row.pop("id", None)
        row.pop("created_at", None)
        row.pop("updated_at", None)

        payload = {
            "config_name": row.get("name"),
            "file_ext": row.get("file_ext"),
            "delimiter": row.get("delimiter"),
            "header_line_count": row.get("header_line_count"),
            "data_header_line_index": row.get("data_header_line_index"),
            "data_start_line_index": row.get("data_start_line_index"),
            "meta_coordinates_key": row.get("meta_coordinates_key"),
            "meta_lat_key": row.get("meta_lat_key"),
            "meta_lon_key": row.get("meta_lon_key"),
            "meta_rov_key": row.get("meta_rov_key"),
            "meta_timestamp_key": row.get("meta_timestamp_key"),
            "meta_name_key": row.get("meta_name_key"),
            "meta_location_key": row.get("meta_location_key"),
            "meta_serial_key": row.get("meta_serial_key"),
            "meta_make_key": row.get("meta_make_key"),
            "meta_model_key": row.get("meta_model_key"),
            "col_timestamp": row.get("col_timestamp"),
            "col_depth": row.get("col_depth"),
            "col_velocity": row.get("col_velocity"),
            "col_temperature": row.get("col_temperature"),
            "col_salinity": row.get("col_salinity"),
            "col_density": row.get("col_density"),
            "sort_by_depth": bool(row.get("sort_by_depth")),
            "clamp_negative_depth_to_zero": bool(row.get("clamp_negative_depth_to_zero")),
            "pressure_is_depth": bool(row.get("pressure_is_depth")),
            "notes": row.get("notes"),
        }

        return json.dumps(payload, indent=2, ensure_ascii=False)

    def import_format_config_from_json(self, json_text: str) -> int:
        try:
            payload = json.loads(json_text)
        except Exception as exc:
            raise ValueError(f"Invalid JSON: {exc}")

        if not isinstance(payload, dict):
            raise ValueError("JSON root must be an object.")

        return self.save_format_config(payload)

    def import_format_config_uploaded_file(self, file_obj) -> int:
        raw = file_obj.read()
        text = raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw)
        return self.import_format_config_from_json(text)

    def save_format_config(self, cfg: dict) -> int:
        now = self._utcnow_str()

        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO svp_format_setups (
                    name,
                    file_ext,
                    delimiter,
                    header_line_count,
                    data_header_line_index,
                    data_start_line_index,
                    meta_coordinates_key,
                    meta_lat_key,
                    meta_lon_key,
                    meta_rov_key,
                    meta_timestamp_key,
                    meta_name_key,
                    meta_location_key,
                    meta_serial_key,
                    meta_make_key,
                    meta_model_key,
                    col_timestamp,
                    col_depth,
                    col_velocity,
                    col_temperature,
                    col_salinity,
                    col_density,
                    sort_by_depth,
                    clamp_negative_depth_to_zero,
                    pressure_is_depth,
                    notes,
                    created_at,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    cfg.get("config_name") or cfg.get("name"),
                    cfg.get("file_ext"),
                    cfg.get("delimiter"),
                    self._to_int(cfg.get("header_line_count")),
                    self._to_int(cfg.get("data_header_line_index")),
                    self._to_int(cfg.get("data_start_line_index")),
                    cfg.get("meta_coordinates_key"),
                    cfg.get("meta_lat_key"),
                    cfg.get("meta_lon_key"),
                    cfg.get("meta_rov_key"),
                    cfg.get("meta_timestamp_key"),
                    cfg.get("meta_name_key"),
                    cfg.get("meta_location_key"),
                    cfg.get("meta_serial_key"),
                    cfg.get("meta_make_key"),
                    cfg.get("meta_model_key"),
                    cfg.get("col_timestamp"),
                    cfg.get("col_depth"),
                    cfg.get("col_velocity"),
                    cfg.get("col_temperature"),
                    cfg.get("col_salinity"),
                    cfg.get("col_density"),
                    int(bool(cfg.get("sort_by_depth"))),
                    int(bool(cfg.get("clamp_negative_depth_to_zero"))),
                    int(bool(cfg.get("pressure_is_depth"))),
                    cfg.get("notes"),
                    now,
                    now,
                ),
            )
            return int(cur.lastrowid)

    def get_format_config(self, config_id: int) -> dict | None:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT *
                FROM svp_format_setups
                WHERE id = ?
                """,
                (config_id,),
            ).fetchone()
            return dict(row) if row else None

    def delete_format_config(self, config_id: int) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                DELETE FROM svp_format_setups
                WHERE id = ?
                """,
                (config_id,),
            )

    def export_format_config_to_json(self, config_id: int) -> str:
        row = self.get_format_config(config_id)
        if not row:
            raise ValueError(f"Config id={config_id} not found.")

        # remove DB-only fields
        row.pop("id", None)
        row.pop("created_at", None)
        row.pop("updated_at", None)

        # convert DB structure → clean JSON structure
        payload = {
            "config_name": row.get("name"),
            "file_ext": row.get("file_ext"),
            "delimiter": row.get("delimiter"),
            "header_line_count": row.get("header_line_count"),
            "data_header_line_index": row.get("data_header_line_index"),
            "data_start_line_index": row.get("data_start_line_index"),

            "meta_coordinates_key": row.get("meta_coordinates_key"),
            "meta_lat_key": row.get("meta_lat_key"),
            "meta_lon_key": row.get("meta_lon_key"),
            "meta_rov_key": row.get("meta_rov_key"),
            "meta_timestamp_key": row.get("meta_timestamp_key"),
            "meta_name_key": row.get("meta_name_key"),
            "meta_location_key": row.get("meta_location_key"),
            "meta_serial_key": row.get("meta_serial_key"),
            "meta_make_key": row.get("meta_make_key"),
            "meta_model_key": row.get("meta_model_key"),

            "col_timestamp": row.get("col_timestamp"),
            "col_depth": row.get("col_depth"),
            "col_velocity": row.get("col_velocity"),
            "col_temperature": row.get("col_temperature"),
            "col_salinity": row.get("col_salinity"),
            "col_density": row.get("col_density"),

            "sort_by_depth": bool(row.get("sort_by_depth")),
            "clamp_negative_depth_to_zero": bool(row.get("clamp_negative_depth_to_zero")),
            "pressure_is_depth": bool(row.get("pressure_is_depth")),

            "notes": row.get("notes"),
        }

        return json.dumps(payload, indent=2, ensure_ascii=False)