"""Project-level Source SPS header storage, independent of receiver headers."""
from pathlib import Path
import os
import tempfile

FILES = {"1": "source_header1.txt", "2": "source_header2.txt"}
LABELS = {"1": "Source SPS 1.0", "2": "Source SPS 2.1"}
UPLOAD_TYPES = {"HDR_SRC_1": "1", "HDR_SRC_21": "2"}
MAX_HEADER = 120000
MAX_SCAN = 512 * 1024


def _file(directory, version):
    if version not in FILES:
        raise ValueError("Unknown Source SPS header revision.")
    return Path(directory) / FILES[version]


def extract_header(raw, truncated=False):
    """Accept an H-only file or the initial H records of a full SPS file."""
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        # A complete SPS may contain other encodings in its data records;
        # validate the header itself below without replacing any characters.
        text = raw.decode("latin-1")
    records = []
    ended = False
    for line in text.splitlines():
        if not line.strip():
            continue
        if line.startswith("H"):
            line = line.rstrip()
            if not line.isascii() or any(ord(c) < 32 or ord(c) > 126 for c in line) or len(line) > 80:
                raise ValueError("Source SPS header records must be printable ASCII, at most 80 columns.")
            records.append(line)
        elif records and line[0] in "SRX" and len(line) > 1 and (line[1].isdigit() or line[1] == " "):
            ended = True
            break
        else:
            raise ValueError("Select a Source SPS file or a text file consisting of H records.")
    if truncated and not ended:
        raise ValueError("Header exceeds the supported scan size.")
    result = "\n".join(records)
    if not result or len(result) > MAX_HEADER:
        raise ValueError("No H records found or the Source SPS header is too large.")
    return result


def load_header(directory, version):
    path = _file(directory, version)
    try:
        with path.open("rb") as f:
            raw = f.read(MAX_SCAN + 1)
    except FileNotFoundError:
        return ""
    return extract_header(raw[:MAX_SCAN], len(raw) > MAX_SCAN)


def load_headers(directory):
    return {version: load_header(directory, version) for version in FILES}


def save_header(directory, version, raw, truncated=False):
    text = extract_header(raw, truncated)
    target = _file(directory, version)
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = None
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent, prefix=".source_header_", suffix=".tmp", delete=False) as f:
            temp = f.name
            f.write((text + "\n").encode("ascii"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, target)
    finally:
        if temp and os.path.exists(temp):
            os.unlink(temp)
    return text


def export_header(directory, version, include):
    if not include:
        return ""
    text = load_header(directory, version)
    if not text:
        raise ValueError("No " + LABELS[version] + " header is configured. Upload it in Base Project Settings > SPS Headers, or turn off header export.")
    return text
