"""Expand only needed SVP members from uploaded ZIPs, with no disk extraction."""
from io import BytesIO
from pathlib import PurePosixPath
import zipfile
from .svp_qc import dive_from_name

MAX_MEMBER = 32 * 1024**2
MAX_BATCH = 256 * 1024**2
MAX_MEMBERS = 500

class ProfileUpload(BytesIO):
    def __init__(self, name, raw, dive=None):
        super().__init__(raw)
        self.name, self.dive = name, dive


def expand_uploads(files):
    result, ignored = [], []
    seen = set()
    used = 0
    def add(name, raw, dive):
        nonlocal used
        basename = PurePosixPath(str(name).replace("\\", "/")).name
        key = basename.casefold()
        if key in seen:
            raise ValueError(f"Duplicate filename in this batch: {basename}")
        if len(raw) > MAX_MEMBER or used + len(raw) > MAX_BATCH or len(seen) >= MAX_MEMBERS:
            raise ValueError("SVP upload exceeds file-count or uncompressed size limit (32 MiB/file, 256 MiB/batch).")
        seen.add(key)
        used += len(raw)
        result.append(ProfileUpload(basename, raw, dive))
    for file in files:
        ext = PurePosixPath(str(file.name)).suffix.lower()
        if ext in {".000", ".svp"}:
            file.seek(0)
            add(file.name, file.read(MAX_MEMBER+1), dive_from_name(file.name))
        elif ext == ".zip":
            file.seek(0)
            with zipfile.ZipFile(file) as archive:
                for member in archive.infolist():
                    if member.is_dir():
                        continue
                    name = member.filename.replace("\\", "/")
                    basename = PurePosixPath(name).name
                    if basename.startswith("._") or "__MACOSX" in name.split("/") or PurePosixPath(basename).suffix.lower() not in {".000", ".svp"}:
                        ignored.append(basename)
                        continue
                    if member.file_size > MAX_MEMBER or used + member.file_size > MAX_BATCH:
                        raise ValueError("SVP archive exceeds uncompressed size limit.")
                    with archive.open(member) as stream:
                        raw = stream.read(MAX_MEMBER+1)
                    add(name, raw, dive_from_name(name) or dive_from_name(file.name))
        else:
            raise ValueError(f"Unsupported file: {file.name}. Select .svp, .000 or .zip.")
    if not result:
        raise ValueError("No .svp or .000 files were found.")
    return result, ignored
