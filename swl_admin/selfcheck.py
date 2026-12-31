"""Offline regression tests; all changes take place inside temporary directories."""
from __future__ import annotations
import json
import sqlite3
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from swl_admin import files, maintenance


class Transactions(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name) / "SWL root with spaces"
        self.root.mkdir()
        self.local = {
            "db.sqlite3": b"database",
            "project_data/sub/project.sqlite3": b"project db",
            "ftpsync/ftp_sync_config_v4.json": b"private config",
            "ftpsync/ftp_sync_known_hosts_v4": b"trusted hosts",
            "ftpsync/ftp_sync_state_v4.sqlite3": b"sync state",
            "dataviewer2_state.json": b"viewer preferences",
            ".env": b"private env",
            "mysite/local_settings.py": b"settings",
            "myenv/Scripts/python.exe": b"local env",
            "ocr/ocr_config.json": b"local OCR configuration",
            "unknown.bat": b"unknown local script",
            "_swl_backups/old.py": b"local backup",
        }
        for name, data in self.local.items():
            self.write(name, data)
        self.old = {"version.txt": b"2026.1.09.16\n", "source/views.py": b"old source\n",
                    "source/old.py": b"obsolete\n", "update_project.bat": b"old launcher\r\n"}
        for name, data in self.old.items():
            self.write(name, data)

    def tearDown(self):
        self.temp.cleanup()

    def write(self, path, data):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    def protected(self):
        for name, data in self.local.items():
            self.assertEqual((self.root / name).read_bytes(), data, name)

    def hashes(self):
        return {name: files.digest(name, data) for name, data in self.old.items()}

    def new(self):
        return {"version.txt": b"2026.1.09.17\n", "source/views.py": b"new source\n",
                "source/new.py": b"new file", "update_project.bat": b"new launcher\r\n"}

    def test_update_and_restore_preserve_every_local_file(self):
        plan = files.plan_release(self.root, self.hashes(), self.new())
        journal = files.apply_transaction(self.root, plan, "update")
        self.assertTrue(journal.is_file())
        self.assertFalse((self.root / "source/old.py").exists())
        self.assertEqual((self.root / "source/new.py").read_bytes(), b"new file")
        self.assertEqual((self.root / "update_project.bat").read_bytes(), b"new launcher\r\n")
        self.protected()
        undo = files.apply_restore(self.root, journal)
        self.assertTrue(undo.is_file())
        self.assertFalse((self.root / "source/new.py").exists())
        for name, data in self.old.items():
            self.assertEqual((self.root / name).read_bytes(), data)
        self.protected()
        files.apply_restore(self.root, undo)
        self.assertEqual((self.root / "version.txt").read_bytes(), b"2026.1.09.17\n")
        self.protected()

    def test_conflict_on_modification(self):
        self.write("source/views.py", b"my edit")
        with self.assertRaisesRegex(RuntimeError, "source/views.py"):
            files.plan_release(self.root, self.hashes(), self.new())
        self.assertEqual((self.root / "source/views.py").read_bytes(), b"my edit")

    def test_conflict_on_unknown_existing_file(self):
        self.write("source/new.py", b"mine")
        with self.assertRaisesRegex(RuntimeError, "source/new.py"):
            files.plan_release(self.root, self.hashes(), self.new())

    def test_restore_conflict_no_changes(self):
        journal = files.apply_transaction(self.root, files.plan_release(self.root, self.hashes(), self.new()), "update")
        self.write("source/views.py", b"edited after update")
        with self.assertRaisesRegex(RuntimeError, "source/views.py"):
            files.apply_restore(self.root, journal)
        self.assertEqual((self.root / "version.txt").read_bytes(), b"2026.1.09.17\n")
        self.protected()

    def test_failure_rolls_back_applied_files(self):
        real = files.atomic_write
        def fail(root, name, data):
            if name == "source/views.py" and data == b"new source\n":
                raise OSError("simulated file lock")
            return real(root, name, data)
        with patch.object(files, "atomic_write", side_effect=fail):
            with self.assertRaisesRegex(RuntimeError, "rolled back"):
                files.apply_transaction(self.root, files.plan_release(self.root, self.hashes(), self.new()), "update")
        self.assertEqual((self.root / "source/views.py").read_bytes(), b"old source\n")
        self.assertEqual((self.root / "source/old.py").read_bytes(), b"obsolete\n")
        self.assertFalse((self.root / "source/new.py").exists())
        self.assertEqual((self.root / "version.txt").read_bytes(), b"2026.1.09.16\n")
        self.protected()

    def test_case_paths_and_crlf(self):
        self.assertEqual(files.digest("runlocal.bat", b"a\r\n"), files.digest("runlocal.bat", b"a\n"))
        for path in ["../db.sqlite3", "C:/db.sqlite3", "source/../db.sqlite3", "source/a:stream", "source/CON.py", "source/a.py.", "source//x.py", "source\\x.py"]:
            with self.subTest(path=path):
                with self.assertRaises(ValueError):
                    files.checked_rel(path)

    def test_block_private_and_unknown_paths(self):
        for name in self.local:
            self.assertFalse(files.is_managed(name), name)
        self.assertTrue(files.is_managed("core/static/core/a.json"))
        self.assertFalse(files.is_managed("core/data/secret.py"))

    def test_direct_transaction_rejects_database(self):
        with self.assertRaisesRegex(ValueError, "Unmanaged"):
            files.create_transaction(self.root, {"db.sqlite3": b"bad"}, "bad")
        self.protected()

    def test_zip_path_traversal(self):
        archive = self.root / "malicious.zip"
        with zipfile.ZipFile(archive, "w") as z:
            z.writestr("SWL/../db.sqlite3", "bad")
        with self.assertRaises(ValueError):
            files.release_from_zip(archive)

    def test_zip_filters_private_data(self):
        release = self.root / "release.zip"
        required = {"manage.py", "version.txt", "requirements.txt", "mysite/settings.py",
                    "updater.py", "restore_project.py", "swl_admin/files.py"}
        with zipfile.ZipFile(release, "w") as z:
            for name in required:
                z.writestr("SWL/" + name, "code")
            for name, data in self.local.items():
                z.writestr("SWL/" + name, data)
        actual = files.release_from_zip(release)
        self.assertEqual(set(actual), required)

    def test_duplicate_archive_paths(self):
        archive = self.root / "duplicate.zip"
        with zipfile.ZipFile(archive, "w") as z:
            z.writestr("SWL/source/Thing.py", "one")
            z.writestr("SWL/source/thing.py", "two")
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            files.release_from_zip(archive)

    def test_symlink_path_rejected(self):
        target = self.root / "source" / "link.py"
        try:
            target.symlink_to(self.root / "db.sqlite3")
        except OSError:
            self.skipTest("Symbolic links unavailable")
        with self.assertRaises(ValueError):
            files.atomic_write(self.root, "source/link.py", b"bad")
        self.protected()

    def test_backup_tampering_rejected(self):
        archive = self.root / "tampered.zip"
        record = {"schema": 1, "entries": [{"path": "db.sqlite3", "before": None, "after": None, "member": None}]}
        with zipfile.ZipFile(archive, "w") as z:
            z.writestr("transaction.json", json.dumps(record))
        with self.assertRaisesRegex(ValueError, "Unmanaged"):
            files.read_transaction(archive)

    def test_maintenance_lock(self):
        with files.maintenance_lock(self.root):
            with self.assertRaises(RuntimeError):
                with files.maintenance_lock(self.root):
                    pass
        self.assertFalse((self.root / "_swl_state/maintenance.lock").exists())

    def test_sqlite_online_backup(self):
        db = self.root / "db.sqlite3"
        db.unlink()
        with sqlite3.connect(db) as conn:
            conn.execute("create table t (x integer)")
            conn.execute("insert into t values (42)")
        with patch.object(maintenance, "ROOT", self.root):
            output = maintenance.backup_registry()
        with sqlite3.connect(output) as conn:
            self.assertEqual(conn.execute("select x from t").fetchone()[0], 42)


if __name__ == "__main__":
    unittest.main(verbosity=2)
