"""Path validation for reconnecting an existing SeisWebLog project.

A project's canonical layout is <project folder>/data/project.sqlite3.
Nothing in this module creates directories or initializes databases.
"""
from contextlib import closing
from pathlib import Path
import os
import sqlite3


class LocationError(ValueError):
    """A user-correctable location error."""


def saved_database_path(project):
    """Display the registered location even if an offline share cannot resolve."""
    return str(Path(project.root_path).expanduser() / project.folder_name / "data" / "project.sqlite3")


def database_present(project):
    """Cheap availability check for the Projects list and request middleware."""
    try:
        return project.db_path.is_file() and project.db_path.stat().st_size > 0
    except (OSError, RuntimeError, ValueError):
        return False


def can_relocate(project, user):
    # Relocation affects everyone using the registered project, not only the
    # current user. Ordinary project editors must not redirect other users.
    return (
        user.is_authenticated
        and not getattr(project, "is_deleted", False)
        and (
            user.is_superuser
            or (project.owner_id == user.pk and not getattr(project, "owner_readonly", False))
        )
    )


def _absolute_path(value):
    value = str(value or "").strip()
    # Windows Explorer's Copy as path includes surrounding double quotes.
    if len(value) >= 2 and value[0] == value[-1] == '"':
        value = value[1:-1]
    if not value or "\x00" in value:
        raise LocationError("Enter the full path to the project folder or project.sqlite3.")
    path = Path(value).expanduser()
    if not path.is_absolute():
        raise LocationError("Use an absolute path on the computer running SeisWebLog.")
    return path


def _readonly_uri(path):
    uri = path.as_uri()
    # SQLite does not accept non-local URI authorities on many builds.
    # Preserve UNC semantics with an empty authority and a double-slash path.
    if os.name == "nt" and uri.startswith("file://") and not uri.startswith("file:///"):
        uri = "file:////" + uri[len("file://"):]
    return uri + "?mode=ro"


def inspect_location(value):
    """Resolve a project folder, its data folder, or the canonical SQLite file.

    Read a small schema/metadata sample in read-only mode. A full integrity
    scan is deliberately avoided because offshore project DBs can be huge.
    """
    try:
        path = _absolute_path(value)
        if path.is_file() or path.name.casefold().endswith((".sqlite3", ".sqlite", ".db")):
            if path.name.casefold() != "project.sqlite3" or path.parent.name.casefold() != "data":
                raise LocationError(
                    "The database must be named project.sqlite3 inside the project's data folder. "
                    "Move it into that structure or enter the correct project folder."
                )
            folder = path.parent.parent.resolve(strict=True)
        elif path.is_dir() and (path / "data" / "project.sqlite3").is_file():
            folder = path.resolve(strict=True)
        elif path.is_dir() and path.name.casefold() == "data":
            folder = path.parent.resolve(strict=True)
        else:
            folder = path.resolve(strict=True)
        db = folder / "data" / "project.sqlite3"
        if not db.is_file():
            raise LocationError("No existing project.sqlite3 found at: " + str(db))
        if not folder.name or len(str(folder.parent)) > 500 or len(folder.name) > 200:
            raise LocationError("The project folder or parent path is too long for the project registry.")
        stat = db.stat()
        if stat.st_size < 100:
            raise LocationError("The database file is empty or incomplete.")
        with closing(sqlite3.connect(_readonly_uri(db), uri=True, timeout=3)) as conn:
            conn.execute("PRAGMA query_only=ON")
            tables = {str(row[0]).casefold() for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )}
            required = {"project_main", "project_geometry", "rlpreplot", "rppreplot"}
            missing = required - tables
            if missing:
                raise LocationError("This is not a supported SeisWebLog project database. "
                                    "Missing tables: " + ", ".join(sorted(missing)))
            cursor = conn.execute("SELECT * FROM project_main WHERE id=1")
            row = cursor.fetchone()
            if row is None:
                raise LocationError("The database has no project metadata (project_main, ID 1).")
            meta = dict(zip((col[0].casefold() for col in cursor.description), row))
            if "name" not in meta or "epsg" not in meta:
                raise LocationError("Project metadata is missing its name or EPSG field.")
            geom = conn.execute("SELECT id FROM project_geometry WHERE id=1").fetchone()
            if geom is None:
                raise LocationError("The project database has no geometry settings.")
        # Include file identity to detect the common case where a different
        # file was substituted after the user checked the metadata.
        after = db.stat()
        if (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns
        ):
            raise LocationError("The database changed during validation. Stop other imports and try again.")
        return {
            "db_path": str(db),
            "root_path": str(folder.parent),
            "folder_name": folder.name,
            "name": str(meta.get("name") or ""),
            "epsg": str(meta.get("epsg") or ""),
            "client": str(meta.get("client") or ""),
            "project_client_id": str(meta.get("project_client_id") or ""),
            "project_contractor_id": str(meta.get("project_contractor_id") or ""),
            "size": stat.st_size,
            "identity": [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns],
        }
    except LocationError:
        raise
    except FileNotFoundError as exc:
        raise LocationError("The selected folder or file does not exist on the SeisWebLog server.") from exc
    except (OSError, RuntimeError, ValueError, sqlite3.Error) as exc:
        raise LocationError("Cannot read the selected database. Check the path, permissions, "
                            "and whether the SQLite file is valid or locked.") from exc


def same_database(first, second):
    """Handle case, symlinks and (where supported) hard links."""
    first, second = Path(first), Path(second)
    try:
        if os.path.samefile(first, second):
            return True
    except (OSError, ValueError):
        pass
    try:
        return os.path.normcase(str(first.resolve())) == os.path.normcase(str(second.resolve()))
    except (OSError, RuntimeError, ValueError):
        return False
