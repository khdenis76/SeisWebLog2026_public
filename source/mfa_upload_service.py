"""MFA and ZIP uploads using the existing project MFA importer."""
import logging
from pathlib import Path, PurePosixPath
import tempfile
import zipfile

logger = logging.getLogger(__name__)
# Guard against accidentally expanding very large/malicious archives.
MAX_MFA_BYTES = 256 * 1024**2
MAX_ZIP_EXPANDED_BYTES = 1024**3
MAX_ZIP_MEMBERS = 200


def _basename(name):
    return PurePosixPath(str(name).replace("\\", "/")).name


def _copy_bounded(chunks, target, limit):
    size = 0
    with target.open("wb") as out:
        for chunk in chunks:
            size += len(chunk)
            if size > limit:
                raise ValueError("Uncompressed MFA file exceeds the 256 MiB limit.")
            out.write(chunk)


def _chunks(stream):
    while True:
        chunk = stream.read(1024 * 1024)
        if not chunk:
            break
        yield chunk


def import_mfa_uploads(db, uploads, zipped=False):
    """Import selected .mfa files or .mfa members of ZIPs, reporting each result.

    ZIP paths are never extracted to disk. Each member is streamed into a
    generated temporary filename and passed to MFADB with its original basename.
    """
    imported, failed = [], []
    seen = set()

    def fail(name, exc):
        failed.append({"file_name": name, "error": str(exc)})

    def import_one(name, chunks, temp_path):
        if name.casefold() in seen:
            raise ValueError("Duplicate MFA filename in this upload batch.")
        seen.add(name.casefold())
        _copy_bounded(chunks, temp_path, MAX_MFA_BYTES)
        result = db.import_file(temp_path, replace_existing=True, original_file_name=name)
        imported.append({"file_name": name, "result": result})

    with tempfile.TemporaryDirectory(prefix="swl-mfa-") as tmp:
        temp_path = Path(tmp) / "upload.mfa"
        for upload in uploads:
            name = _basename(upload.name)
            try:
                if not zipped:
                    if not name.lower().endswith(".mfa"):
                        raise ValueError("Choose MFA files with the .mfa extension.")
                    if getattr(upload, "size", 0) > MAX_MFA_BYTES:
                        raise ValueError("MFA file exceeds the 256 MiB limit.")
                    import_one(name, upload.chunks(), temp_path)
                    continue

                if not name.lower().endswith(".zip"):
                    raise ValueError("Choose ZIP archives with the .zip extension.")
                upload.seek(0)
                with zipfile.ZipFile(upload, "r") as archive:
                    members = [m for m in archive.infolist()
                               if not m.is_dir() and _basename(m.filename).lower().endswith(".mfa")
                               and "__MACOSX" not in m.filename.replace("\\", "/").split("/")
                               and not _basename(m.filename).startswith("._")]
                    if not members:
                        raise ValueError("ZIP archive contains no MFA files.")
                    if len(members) > MAX_ZIP_MEMBERS:
                        raise ValueError("ZIP archive contains more than 200 MFA files.")
                    if sum(m.file_size for m in members) > MAX_ZIP_EXPANDED_BYTES:
                        raise ValueError("Total uncompressed MFA size exceeds 1 GiB per ZIP.")
                    names = [_basename(m.filename).casefold() for m in members]
                    if len(set(names)) != len(names):
                        raise ValueError("ZIP contains duplicate MFA basenames; rename the files first.")
                    if any(m.file_size > MAX_MFA_BYTES for m in members):
                        raise ValueError("A ZIP member exceeds the 256 MiB MFA limit.")
                    for member in members:
                        member_name = _basename(member.filename)
                        try:
                            with archive.open(member, "r") as stream:
                                import_one(member_name, _chunks(stream), temp_path)
                        except Exception as exc:
                            logger.warning("MFA member import failed: %s", member_name, exc_info=True)
                            fail(f"{name} / {member_name}", exc)
            except Exception as exc:
                logger.warning("MFA upload failed: %s", name, exc_info=True)
                fail(name, exc)
    return {"imported": imported, "failed": failed,
            "imported_count": len(imported), "failed_count": len(failed)}
