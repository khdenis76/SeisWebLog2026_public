"""FTPSync 4.1.2: protocol adapters, secure configuration and synchronization.
No Qt dependency; suitable for offline unit tests.
"""
from __future__ import annotations

import calendar
import base64
import ctypes
from contextlib import contextmanager
import fnmatch
import ftplib
import hashlib
import json
import os
import posixpath
import re
import socket
import sqlite3
import ssl
import stat
import tempfile
import time
import uuid
from dataclasses import dataclass, field, fields, asdict
from datetime import datetime
from pathlib import Path

BLOCK = 128 * 1024
PART_SUFFIX = ".ftpsync-part"
META_SUFFIX = ".ftpsync-meta"
ROOT = Path(__file__).resolve().parent
LEGACY_CONFIG = ROOT / "ftp_sync_config.json"
CONFIG = ROOT / "ftp_sync_config_v4.json"
DB = ROOT / "ftp_sync_state_v4.sqlite3"
MANAGED_HOST_KEYS = ROOT / "ftp_sync_known_hosts_v4"


class SyncError(Exception):
    pass


class Cancelled(SyncError):
    pass


class Conflict(SyncError):
    pass


class SecurityError(SyncError):
    pass


def host_fingerprint(key):
    """OpenSSH-style SHA256 fingerprint of the server's public key."""
    return "SHA256:" + base64.b64encode(hashlib.sha256(key.asbytes()).digest()).decode("ascii").rstrip("=")


def sftp_host_token(profile):
    """Paramiko/OpenSSH use bracketed host:port for non-default SSH ports."""
    host = str(profile.host)
    port = int(profile.port)
    return host if port == 22 else f"[{host}]:{port}"


class UnknownHostKey(SecurityError):
    def __init__(self, profile, hostname, key):
        self.profile_name = profile.name
        self.hostname = hostname
        self.key = key
        self.algorithm = key.get_name()
        self.fingerprint = host_fingerprint(key)
        super().__init__(
            f"SFTP host {hostname} is not trusted yet ({self.algorithm}, {self.fingerprint}). "
            "Select its server profile and click Test to review and trust the host key."
        )


def save_verified_host_key(challenge, verified_fingerprint, path=None):
    """Trust only a key whose fingerprint has been independently confirmed.
    Never accept or replace a different key for a previously trusted endpoint.
    """
    if not isinstance(challenge, UnknownHostKey):
        raise SecurityError("No pending SFTP host-key challenge.")
    if str(verified_fingerprint).strip() != challenge.fingerprint:
        raise SecurityError("Fingerprint does not match. The server key was not saved.")
    return _save_host_key(challenge, path)


def trust_first_use_host_key(challenge, path=None):
    """Pin a previously unknown endpoint key after explicit user approval.

    This does not independently verify the initial server identity. Never call
    from unattended transfers or automatically in a missing-host-key policy.
    """
    return _save_host_key(challenge, path)


def _save_host_key(challenge, path=None):
    import paramiko
    if not isinstance(challenge, UnknownHostKey):
        raise SecurityError("No pending SFTP host-key challenge.")
    path = Path(path if path is not None else MANAGED_HOST_KEYS)
    hostname = challenge.hostname
    key = challenge.key
    if (not hostname or any(c.isspace() for c in hostname) or
            any(c in hostname for c in (",", "*", "?", "!", "|"))):
        raise SecurityError("Invalid SSH host identifier.")
    # A connection that started before another user-approved key was saved cannot replace it.
    keys = paramiko.HostKeys()
    if path.exists():
        keys.load(str(path))
    old = keys.lookup(hostname)
    if old:
        if len(old) == 1 and old.get(key.get_name()) == key:
            return path
        if old.get(key.get_name()) == key and all(v == key for v in old.values()):
            return path
        raise SecurityError(
            f"A different host key is already saved for {hostname}. "
            "Do not replace it without checking with your server administrator."
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    original = path.read_bytes() if path.exists() else b""
    if original and not original.endswith(b"\n"):
        original += b"\n"
    record = f"{hostname} {key.get_name()} {key.get_base64()}\n".encode("ascii")
    fd, temp = tempfile.mkstemp(prefix=".ftpsync-hostkeys-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(original + record)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, path)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)
    return path


@dataclass
class ServerProfile:
    name: str
    protocol: str = "ftp"
    host: str = ""
    port: int = 21
    user: str = "anonymous"
    password: str = field(default="", repr=False)
    passive: bool = True
    timeout: int = 30
    tz_offset_min: int = 0
    credential_id: str = ""
    retries: int = 3
    retry_delay: int = 5
    known_hosts: str = ""
    tls_ca: str = ""


@dataclass
class JobGroup:
    name: str
    color: str = "#2E86FF"
    enabled: bool = True
    schedule_mode: str = "manual"
    run_at: str = ""
    interval_min: int = 0


@dataclass
class SyncJob:
    id: str = ""
    group: str = "Default"
    enabled: bool = True
    server_name: str = ""
    remote_dir: str = "/"
    mask: str = "*.*"
    local_dir: str = ""
    direction: str = "download"
    recursive: bool = True
    new_only: bool = False
    inherit_group_schedule: bool = True
    schedule_mode: str = "manual"
    run_at: str = ""
    interval_min: int = 0
    monitor: bool = False
    interval_sec: int = 60
    conflict_policy: str = "skip"
    settle_sec: int = 5


@dataclass(frozen=True)
class Entry:
    size: int | None
    mtime: int | None
    is_dir: bool = False

    @property
    def signature(self):
        return [self.size, self.mtime] if self.size is not None and self.mtime is not None else None


def checked(cls, obj):
    if not isinstance(obj, dict):
        raise ValueError(f"Invalid {cls.__name__}")
    return cls(**{f.name: obj[f.name] for f in fields(cls) if f.name in obj})


def atomic_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, path)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


class Vault:
    """Windows generic credentials, scoped to the current Windows account.
    On other OSes use an installed OS-backed keyring; no plaintext fallback.
    """
    service = "SeisWebLog.FTPSync.v4"

    @staticmethod
    def _win():
        from ctypes import wintypes as w
        class CREDENTIAL(ctypes.Structure):
            _fields_ = [
                ("Flags", w.DWORD), ("Type", w.DWORD), ("TargetName", w.LPWSTR),
                ("Comment", w.LPWSTR), ("LastWritten", w.FILETIME),
                ("CredentialBlobSize", w.DWORD), ("CredentialBlob", ctypes.POINTER(ctypes.c_ubyte)),
                ("Persist", w.DWORD), ("AttributeCount", w.DWORD),
                ("Attributes", ctypes.c_void_p), ("TargetAlias", w.LPWSTR), ("UserName", w.LPWSTR),
            ]
        dll = ctypes.WinDLL("advapi32", use_last_error=True)
        dll.CredWriteW.argtypes = (ctypes.POINTER(CREDENTIAL), w.DWORD)
        dll.CredWriteW.restype = w.BOOL
        dll.CredReadW.argtypes = (w.LPCWSTR, w.DWORD, w.DWORD, ctypes.POINTER(ctypes.POINTER(CREDENTIAL)))
        dll.CredReadW.restype = w.BOOL
        dll.CredFree.argtypes = (ctypes.c_void_p,)
        return dll, CREDENTIAL

    def get(self, ref):
        if not ref:
            return None
        if os.name == "nt":
            dll, C = self._win()
            p = ctypes.POINTER(C)()
            if not dll.CredReadW(self.service + "/" + ref, 1, 0, ctypes.byref(p)):
                if ctypes.get_last_error() == 1168:
                    return None
                raise OSError(ctypes.get_last_error(), "Credential Manager read failed")
            try:
                return ctypes.string_at(p.contents.CredentialBlob, p.contents.CredentialBlobSize).decode("utf-8")
            finally:
                dll.CredFree(p)
        try:
            import keyring
            return keyring.get_password(self.service, ref)
        except ImportError:
            return None

    def put(self, ref, password):
        if os.name == "nt":
            dll, C = self._win()
            blob = password.encode("utf8")
            buf = (ctypes.c_ubyte * max(1, len(blob)))()
            if blob:
                ctypes.memmove(buf, blob, len(blob))
            c = C()
            c.Type = 1
            c.TargetName = self.service + "/" + ref
            c.UserName = "FTPSync"
            c.CredentialBlobSize = len(blob)
            c.CredentialBlob = ctypes.cast(buf, ctypes.POINTER(ctypes.c_ubyte))
            c.Persist = 2
            if not dll.CredWriteW(ctypes.byref(c), 0):
                raise OSError(ctypes.get_last_error(), "Credential Manager write failed")
            return
        try:
            import keyring
            keyring.set_password(self.service, ref, password)
        except Exception as exc:
            raise SecurityError("No working OS credential vault; password was not saved.") from exc


def load_config(path=CONFIG, legacy=LEGACY_CONFIG, vault=None):
    path, legacy = Path(path), Path(legacy)
    source = path if path.exists() else legacy
    vault = vault or Vault()
    if not source.exists():
        return [], [], [JobGroup("Default")], 2, False, []
    data = json.loads(source.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError("Invalid configuration root")
    servers = [checked(ServerProfile, s) for s in data.get("servers", [])]
    jobs = [checked(SyncJob, j) for j in data.get("jobs", [])]
    groups = [checked(JobGroup, g) for g in data.get("groups", [])]
    if not any(g.name == "Default" for g in groups):
        groups.insert(0, JobGroup("Default"))
    if len({s.name for s in servers}) != len(servers) or len({g.name for g in groups}) != len(groups):
        raise ValueError("Duplicate server/group names in configuration")
    issues = []
    for s in servers:
        if s.credential_id:
            try:
                pw = vault.get(s.credential_id)
                if pw is not None:
                    s.password = pw
                else:
                    issues.append(f"{s.name}: password not in current user's vault; edit the server profile.")
            except Exception:
                issues.append(f"{s.name}: failed to read the credential vault; edit the server profile.")
    used = set()
    for j in jobs:
        if not j.id or j.id in used:
            j.id = str(uuid.uuid4())
        used.add(j.id)
        if not j.group:
            j.group = "Default"
    return servers, jobs, groups, max(1, min(32, int(data.get("concurrency", 2)))), source == legacy, issues


def save_config(servers, jobs, groups, concurrency, path=CONFIG, vault=None):
    vault = vault or Vault()
    records = []
    for s in servers:
        d = asdict(s)
        d.pop("password")
        if s.password:
            # Only write the current configuration after secure storage succeeds.
            if not s.credential_id:
                s.credential_id = str(uuid.uuid4())
            vault.put(s.credential_id, s.password)
        d["credential_id"] = s.credential_id
        records.append(d)
    atomic_json(path, dict(schema=4, servers=records, jobs=[asdict(j) for j in jobs],
                           groups=[asdict(g) for g in groups], concurrency=int(concurrency)))


class StateDB:
    def __init__(self, path=DB):
        self.path = str(path)
        with self.connect() as c:
            c.executescript("""
                CREATE TABLE IF NOT EXISTS baseline (
                    job TEXT NOT NULL, path TEXT NOT NULL, local_sig TEXT NOT NULL,
                    remote_sig TEXT NOT NULL, PRIMARY KEY(job,path));
                CREATE TABLE IF NOT EXISTS schedule (
                    job TEXT PRIMARY KEY, token TEXT NOT NULL, started REAL NOT NULL);
                CREATE TABLE IF NOT EXISTS executions (
                    job TEXT PRIMARY KEY, started REAL NOT NULL);
            """)
    @contextmanager
    def connect(self):
        con = sqlite3.connect(self.path, timeout=15)
        try:
            with con:
                yield con
        finally:
            con.close()
    def last_execution(self, job):
        with self.connect() as c:
            row = c.execute("SELECT started FROM executions WHERE job=?", (job,)).fetchone()
        return row[0] if row else None
    def started(self, job, now):
        with self.connect() as c:
            c.execute("INSERT OR REPLACE INTO executions VALUES(?,?)", (job,now))
    def baseline(self, key, rel):
        with self.connect() as c:
            row = c.execute("SELECT local_sig, remote_sig FROM baseline WHERE job=? AND path=?", (key, rel)).fetchone()
        return tuple(json.loads(x) for x in row) if row else None
    def remember(self, key, rel, local, remote):
        if local.signature is None or remote.signature is None:
            return
        with self.connect() as c:
            c.execute("INSERT OR REPLACE INTO baseline VALUES(?,?,?,?)",
                      (key,rel,json.dumps(local.signature),json.dumps(remote.signature)))
    def last(self, job):
        with self.connect() as c:
            return c.execute("SELECT token, started FROM schedule WHERE job=?", (job,)).fetchone()
    def record(self, job, token, now):
        with self.connect() as c:
            c.execute("INSERT OR REPLACE INTO schedule VALUES(?,?,?)", (job,token,now))


def schedule_token(mode, run_at, interval_min, now, previous):
    """A persisted occurrence key. Daily/once use the legacy PC-local time."""
    mode = mode.lower()
    if mode == "manual":
        return None
    if mode == "interval":
        if interval_min <= 0:
            return None
        prefix = f"interval:{interval_min}:"
        if previous and previous[0].startswith(prefix) and now.timestamp() - previous[1] < interval_min * 60:
            return None
        return prefix + str(int(now.timestamp()))
    try:
        dt = datetime.strptime(run_at, "%Y-%m-%d %H:%M")
    except ValueError:
        return None
    if mode == "once":
        token = "once:" + run_at
        due = now >= dt
    elif mode == "daily":
        token = f"daily:{dt:%H:%M}:{now:%Y-%m-%d}"
        due = now >= now.replace(hour=dt.hour, minute=dt.minute, second=0,microsecond=0)
    else:
        return None
    return token if due and (not previous or previous[0] != token) else None


def remote_root(path):
    if not path.startswith("/") or any(c in path for c in ("\x00","\r","\n","\\")):
        raise SyncError("Remote path must be an absolute POSIX path")
    if ".." in path.split("/"):
        raise SyncError("Remote parent traversal is not allowed")
    return posixpath.normpath("/" + path.lstrip("/"))


def valid_name(name):
    # Reject ambiguous Windows names, separators, reserved devices and traversal.
    if not name or name in (".","..") or any(c in name for c in '/\\\x00\r\n<>:"|?*'):
        return False
    if name[-1] in " ." or any(ord(c) < 32 for c in name):
        return False
    stem = name.split(".")[0].upper()
    return not re.fullmatch(r"CON|PRN|AUX|NUL|COM[1-9¹²³]|LPT[1-9¹²³]", stem)


def internal(name):
    return name.lower().endswith((PART_SUFFIX, META_SUFFIX))


def is_link(path):
    try:
        st = Path(path).lstat()
        return stat.S_ISLNK(st.st_mode) or bool(getattr(st,"st_file_attributes",0) & 0x400)
    except FileNotFoundError:
        return False


def safe_local(root, rel):
    parts = rel.split("/")
    if not all(valid_name(n) for n in parts):
        raise Conflict(f"Unsafe filename: {rel!r}")
    root = Path(root).resolve()
    p = root.joinpath(*parts)
    # Never follow local symlinks/junctions under the selected root.
    cur = root
    for part in parts:
        cur = cur / part
        if is_link(cur):
            raise Conflict(f"Symlink/junction skipped: {rel}")
    if not p.resolve().is_relative_to(root):
        raise Conflict(f"Path outside local root: {rel}")
    return p


def local_entry(path):
    try:
        s = Path(path).lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(s.st_mode):
        raise Conflict(f"Not a regular local file: {path}")
    return Entry(s.st_size, int(s.st_mtime))


def matching(name, mask):
    return not internal(name) and any(fnmatch.fnmatchcase(name.casefold(), m.casefold())
        for m in (x.strip() for x in (mask or "*.*").split(";")) if m)


def local_files(root, recursive, mask):
    if not root.exists():
        return {}
    result = {}
    for d, dirs, files in os.walk(root, followlinks=False, onerror=lambda error: (_ for _ in ()).throw(error)):
        dirs[:] = [n for n in dirs if valid_name(n) and not is_link(Path(d)/n)]
        for n in files:
            if matching(n,mask):
                rel = (Path(d)/n).relative_to(root).as_posix()
                p = safe_local(root,rel)
                result[rel] = local_entry(p)
        if not recursive:
            break
    return result


def remote_files(client, root, recursive, mask, check):
    out, pending, seen = {}, [(root,"")], set()
    while pending:
        check()
        path,prefix = pending.pop()
        if path in seen:
            continue
        seen.add(path)
        if len(seen) > 100000 or prefix.count("/") > 100:
            raise SyncError("Remote tree limit reached (possible symlink loop)")
        for name,e in client.list(path).items():
            check()
            if name in (".","..") or internal(name):
                continue
            if not valid_name(name):
                raise Conflict(f"Unsafe remote filename: {name!r}")
            rel = prefix + name
            if e.is_dir and recursive:
                pending.append((posixpath.join(path,name),rel+"/"))
            elif not e.is_dir and matching(name,mask):
                out[rel] = e
    return out


def mtime_parse(value, offset):
    try:
        return calendar.timegm(time.strptime(value.split(".")[0], "%Y%m%d%H%M%S")) + offset*60
    except (ValueError, AttributeError):
        return None


def absent_ftp(exc):
    # Generic 550 is ambiguous (permissions vs missing). Never treat it as absent.
    s = str(exc).lower()
    return s.startswith("550") and any(t in s for t in ("no such file", "not found", "does not exist", "cannot find", "no such directory"))


def no_ftp_feature(exc):
    return str(exc)[:3] in {"500","501","502","504"}


class FTPClient:
    def __init__(self,p):
        self.p, self.conn = p, None
    def connect(self):
        p = self.p
        if p.protocol == "ftps":
            ctx = ssl.create_default_context(cafile=p.tls_ca or None)
            f = ftplib.FTP_TLS(context=ctx)
        else:
            f = ftplib.FTP()
        self.conn = f
        f.connect(p.host,int(p.port),timeout=int(p.timeout))
        f.login(p.user,p.password)
        if p.protocol == "ftps":
            f.prot_p()
        f.set_pasv(p.passive)
    def close(self):
        if self.conn:
            try:
                self.conn.close()
            finally:
                self.conn = None
    def list(self,path):
        f = self.conn
        f.cwd(path)
        try:
            entries = {}
            for n, facts in f.mlsd():
                kind = facts.get("type","").lower()
                if n in (".","..") or kind in ("cdir","pdir"):
                    continue
                if kind not in ("file","dir"):
                    # Unknown/symlink entry: preserve collision information, never transfer it.
                    entries[n] = Entry(None,None)
                    continue
                size = facts.get("size")
                entries[n] = Entry(int(size) if size and size.isdigit() else None,
                                   mtime_parse(facts.get("modify"), self.p.tz_offset_min),kind=="dir")
            return entries
        except ftplib.error_perm as exc:
            if not no_ftp_feature(exc):
                raise
        # Strict, conservative fallback for old FTP servers.
        try:
            names = f.nlst()
        except ftplib.error_perm as exc:
            if str(exc).lower().startswith("550") and ("no files found" in str(exc).lower() or "no files" in str(exc).lower()):
                return {}
            raise
        out = {}
        for raw in names:
            n = posixpath.basename(raw.rstrip("/"))
            if n in (".","..",""):
                continue
            if not valid_name(n):
                raise Conflict(f"Unsafe remote filename: {n!r}")
            try:
                f.cwd(posixpath.join(path,n))
            except ftplib.error_perm:
                f.cwd(path)
                f.voidcmd("TYPE I")
                size, mt = None,None
                try:
                    size = f.size(n)
                except ftplib.error_perm:
                    pass
                try:
                    mt = mtime_parse(f.sendcmd("MDTM "+n).split()[-1], self.p.tz_offset_min)
                except ftplib.error_perm:
                    pass
                if size is None and mt is None:
                    raise SyncError(f"Cannot determine file metadata: {n}")
                out[n] = Entry(size,mt)
            else:
                f.cwd(path)
                out[n] = Entry(None,None,True)
        return out
    def stat(self,path):
        # MLST avoids re-listing a potentially huge production directory for each file.
        try:
            msg=self.conn.sendcmd("MLST "+path)
            for line in msg.splitlines():
                facts=line.strip().partition(" ")[0]
                if ";" not in facts or "=" not in facts:
                    continue
                d=dict(x.split("=",1) for x in facts.split(";") if "=" in x)
                d={k.lower():v for k,v in d.items()}
                if "type" not in d:
                    continue
                kind=d["type"].lower()
                if kind not in ("file","dir","cdir","pdir"):
                    return Entry(None,None)
                sz=d.get("size")
                return Entry(int(sz) if sz and sz.isdigit() else None,
                             mtime_parse(d.get("modify"),self.p.tz_offset_min),kind!="file")
        except ftplib.error_perm as exc:
            if absent_ftp(exc):
                return None
            # A generic 550 may mean a permission failure: confirm through listing.
            if not (no_ftp_feature(exc) or str(exc).startswith("550")):
                raise
        parent,name = posixpath.split(path)
        return self.list(parent or "/").get(name)
    def ensure(self,path):
        f = self.conn
        cur = "/"
        for name in path.split("/"):
            if not name:
                continue
            cur = posixpath.join(cur,name)
            try:
                f.cwd(cur)
            except ftplib.error_perm:
                f.mkd(cur)
                f.cwd(cur)
    def download(self,path,local,offset,progress):
        self.conn.cwd(posixpath.dirname(path))
        name = posixpath.basename(path)
        def consume(block):
            handle.write(block)
            progress(len(block))
        with open(local,"ab" if offset else "wb") as handle:
            self.conn.retrbinary("RETR "+name,consume,blocksize=BLOCK,rest=offset or None)
            handle.flush()
            os.fsync(handle.fileno())
    def upload(self,local,path,progress):
        self.conn.cwd(posixpath.dirname(path))
        with open(local,"rb") as handle:
            self.conn.storbinary("STOR "+posixpath.basename(path),handle,blocksize=BLOCK,callback=lambda b:progress(len(b)))
    def rename(self,src,dst,existing):
        # RNTO replacement behavior is server-dependent; never delete the old destination.
        self.conn.rename(src,dst)
    def remove_temp(self,path):
        try:
            self.conn.delete(path)
        except ftplib.error_perm as exc:
            if not absent_ftp(exc):
                raise
    def set_mtime(self,path,mtime):
        # MFMT is optional. Baseline retains the actual server timestamp.
        try:
            self.conn.sendcmd("MFMT "+time.strftime("%Y%m%d%H%M%S",time.gmtime(mtime-self.p.tz_offset_min*60))+" "+path)
        except ftplib.error_perm:
            pass


class SFTPClient:
    def __init__(self,p):
        self.p,self.ssh,self.conn=p,None,None
    def connect(self):
        try:
            import paramiko
        except ImportError as exc:
            raise SecurityError("Install paramiko in myenv to use SFTP.") from exc
        p = self.p
        ssh = paramiko.SSHClient()
        self.ssh = ssh
        # System and explicitly configured known_hosts retain precedence.
        ssh.load_system_host_keys()
        if p.known_hosts:
            ssh.load_host_keys(os.path.expanduser(p.known_hosts))
        token = sftp_host_token(p)
        if MANAGED_HOST_KEYS.exists() and not ssh.get_host_keys().lookup(token):
            managed = paramiko.HostKeys(str(MANAGED_HOST_KEYS))
            matched = managed.lookup(token)
            if matched:
                for algorithm, key in matched.items():
                    ssh.get_host_keys().add(token, algorithm, key)

        # Report the received public key BEFORE password authentication.
        # The policy always raises; only a separate, explicit GUI approval can persist trust.
        class ChallengePolicy(paramiko.MissingHostKeyPolicy):
            def missing_host_key(self, client, hostname, key):
                raise UnknownHostKey(p, hostname, key)

        ssh.set_missing_host_key_policy(ChallengePolicy())
        try:
            ssh.connect(p.host,port=int(p.port),username=p.user,password=p.password or None,
                        timeout=p.timeout,banner_timeout=p.timeout,auth_timeout=p.timeout,
                        allow_agent=False,look_for_keys=False)
        except paramiko.BadHostKeyException as exc:
            raise SecurityError(
                f"SFTP host key changed for {token}. Expected {host_fingerprint(exc.expected_key)}, "
                f"received {host_fingerprint(exc.key)}. Connection blocked; contact your administrator."
            ) from exc
        self.conn=ssh.open_sftp()
        self.conn.get_channel().settimeout(p.timeout)
    def close(self):
        try:
            if self.conn:
                self.conn.close()
        finally:
            if self.ssh:
                self.ssh.close()
    def list(self,path):
        out={}
        for a in self.conn.listdir_attr(path):
            mode=a.st_mode or 0
            if stat.S_ISREG(mode) or stat.S_ISDIR(mode):
                out[a.filename]=Entry(a.st_size,a.st_mtime,stat.S_ISDIR(mode))
            else:
                out[a.filename]=Entry(None,None)
        return out
    def stat(self,path):
        try:
            a=self.conn.lstat(path)
        except FileNotFoundError:
            return None
        if stat.S_ISLNK(a.st_mode or 0):
            raise Conflict(f"Remote symlink: {path}")
        if not (stat.S_ISREG(a.st_mode or 0) or stat.S_ISDIR(a.st_mode or 0)):
            raise Conflict(f"Not a regular remote file: {path}")
        return Entry(a.st_size,a.st_mtime,stat.S_ISDIR(a.st_mode))
    def ensure(self,path):
        cur="/"
        for n in path.split("/"):
            if n:
                cur=posixpath.join(cur,n)
                e=self.stat(cur)
                if e is None:
                    self.conn.mkdir(cur)
                elif not e.is_dir:
                    raise Conflict(f"Remote directory expected: {cur}")
    def download(self,path,local,offset,progress):
        with self.conn.open(path,"rb") as src,open(local,"ab" if offset else "wb") as dst:
            src.seek(offset)
            while True:
                data=src.read(BLOCK)
                if not data:
                    break
                dst.write(data)
                progress(len(data))
            dst.flush()
            os.fsync(dst.fileno())
    def upload(self,local,path,progress):
        with open(local,"rb") as src,self.conn.open(path,"wb") as dst:
            while True:
                data=src.read(BLOCK)
                if not data:
                    break
                dst.write(data)
                progress(len(data))
            dst.flush()
    def rename(self,src,dst,existing):
        if existing:
            # Standard SFTP rename may not replace. Require atomic POSIX extension.
            self.conn.posix_rename(src,dst)
        else:
            self.conn.rename(src,dst)
    def remove_temp(self,path):
        try:
            self.conn.remove(path)
        except FileNotFoundError:
            pass
    def set_mtime(self,path,mtime):
        try:
            self.conn.utime(path,(mtime,mtime))
        except OSError:
            pass


def make_client(p):
    if p.protocol not in ("ftp","ftps","sftp"):
        raise SecurityError("Invalid protocol")
    if not p.host or not p.user:
        raise SecurityError("Server host and username are required")
    if not p.password and p.credential_id and p.user != "anonymous":
        raise SecurityError("Password missing from credential vault; edit server profile")
    return SFTPClient(p) if p.protocol=="sftp" else FTPClient(p)


def choose_action(l,r,baseline,direction,new_only=False,policy="skip"):
    """Return upload/download/skip/conflict. No delete propagation."""
    if not l and not r:
        return "skip"
    if l and not r:
        return "upload" if direction in ("upload","both") else "skip"
    if r and not l:
        return ("download" if direction in ("download","both") else "skip") if r.size is not None else "conflict"
    if l.is_dir or r.is_dir:
        return "conflict"
    if new_only and direction=="download":
        return "skip"
    if l.signature is None or r.signature is None:
        return "conflict"
    if baseline:
        lc,rc = l.signature != baseline[0],r.signature != baseline[1]
        if not lc and not rc:
            return "skip"
        if lc and not rc and direction in ("upload","both"):
            return "upload"
        if rc and not lc and direction in ("download","both") and not new_only:
            return "download"
        if not (lc and rc):
            return "conflict"
    elif l.signature == r.signature:
        return "skip"  # metadata match, not cryptographic identity
    if policy=="newer" or (direction!="both" and not baseline):
        if r.mtime > l.mtime + 1 and direction in ("download","both") and not new_only:
            return "download"
        if l.mtime > r.mtime + 1 and direction in ("upload","both"):
            return "upload"
    if policy=="local" and direction in ("upload","both"):
        return "upload"
    if policy=="remote" and direction in ("download","both") and not new_only:
        return "download"
    return "conflict"


def key_for(job,profile):
    # Reset baseline if the user changes endpoint or roots.
    raw=json.dumps([job.id,profile.protocol,profile.host,profile.port,profile.user,
                    str(Path(job.local_dir).resolve()),remote_root(job.remote_dir)])
    return hashlib.sha256(raw.encode()).hexdigest()


def same(a,b):
    return a==b  # failure if metadata changed


def byte_label(n):
    n=float(n)
    for unit in ("B","KiB","MiB","GiB","TiB"):
        if n<1024 or unit=="TiB":
            return f"{n:.1f} {unit}" if unit!="B" else f"{n:.0f} B"
        n/=1024


class Cycle:
    def __init__(self,job,profile,db,stop,log=lambda s:None,status=lambda s:None,progress=lambda p:None,factory=make_client):
        self.job,self.profile,self.db,self.stop=job,profile,db,stop
        self.log,self.status,self.progress,self.factory=log,status,progress,factory
        self.key=key_for(job,profile)
        self.stats=dict(downloaded=0,uploaded=0,skipped=0,conflicts=0,bytes=0)
    def check(self):
        if self.stop.is_set():
            raise Cancelled("Cancelled")
    def run(self):
        # Bounded retry; completed files are not re-transferred due to the baseline.
        for attempt in range(max(0,int(self.profile.retries))+1):
            self.check()
            c=None
            try:
                self.stats["skipped"] = self.stats["conflicts"] = 0
                self.status("Connecting")
                c=self.factory(self.profile)
                c.connect()
                self.check()
                self.run_connected(c)
                return self.stats
            except (Cancelled,SecurityError,Conflict):
                raise
            except Exception as exc:
                if self.stop.is_set():
                    raise Cancelled("Cancelled") from exc
                # Never retry certificate/host/auth rejection.
                if isinstance(exc,(ssl.SSLCertVerificationError,ftplib.error_perm)) or any(
                    n in type(exc).__name__.lower() for n in ("authentication","badhostkey","passwordrequired")) or "not found in known_hosts" in str(exc):
                    raise
                if attempt>=int(self.profile.retries):
                    raise
                wait=max(1,int(self.profile.retry_delay))*min(2**attempt,8)
                self.log(f"Connection/transfer failed: {type(exc).__name__}: {exc}. Retry in {wait}s.")
                self.status(f"Retrying in {wait}s")
                if c:
                    try:
                        c.close()
                    except Exception:
                        pass
                    c=None
                if self.stop.wait(wait):
                    raise Cancelled("Cancelled")
            finally:
                if c:
                    try:
                        c.close()
                    except Exception:
                        pass

    def run_connected(self,c):
        j=self.job
        if not j.local_dir or not Path(j.local_dir).is_absolute():
            raise SyncError("Select an absolute local directory")
        root=Path(j.local_dir).resolve()
        rr=remote_root(j.remote_dir)
        if j.direction not in ("download","upload","both"):
            raise SyncError("Invalid sync direction")
        if j.direction=="upload" and not root.is_dir():
            raise SyncError("Local upload directory does not exist")
        if j.direction!="upload":
            root.mkdir(parents=True,exist_ok=True)
        self.status("Scanning folders")
        # Do not unintentionally create a missing download root; upload may create it.
        if j.direction=="upload":
            c.ensure(rr)
        local=local_files(root,j.recursive,j.mask)
        remote=remote_files(c,rr,j.recursive,j.mask,self.check)
        rels=sorted(set(local)|set(remote),key=str.casefold)
        folded={}
        for rel in rels:
            folded.setdefault(rel.casefold(),set()).add(rel)
        plan=[]
        for rel in rels:
            self.check()
            l,r=local.get(rel),remote.get(rel)
            # On Windows, two different spellings can refer to the same output.
            if len(folded[rel.casefold()])>1:
                self.stats["conflicts"]+=1
                self.log(f"CONFLICT case collision: {rel}")
                continue
            action=choose_action(l,r,self.db.baseline(self.key,rel),j.direction,j.new_only,j.conflict_policy)
            if action=="conflict":
                self.stats["conflicts"]+=1
                self.log(f"CONFLICT skipped: {rel}")
            elif action=="skip":
                self.stats["skipped"]+=1
                if l and r and l.signature is not None and l.signature == r.signature:
                    self.db.remember(self.key,rel,l,r)
            else:
                source=r if action=="download" else l
                if source.mtime is not None and 0 <= time.time()-source.mtime < max(0,j.settle_sec):
                    self.stats["skipped"]+=1
                    self.log(f"DEFER recent source: {rel}")
                    continue
                plan.append((rel,action,l,r,source.size))
        total=len(plan)
        self.log(f"Plan: {total} transfers; {self.stats['skipped']} skipped, {self.stats['conflicts']} conflicts")
        for i,(rel,action,l,r,size) in enumerate(plan,1):
            self.check()
            try:
                lp=safe_local(root,rel)
                rp=posixpath.join(rr,rel)
                if action=="upload":
                    c.ensure(posixpath.dirname(rp))
                if not same(local_entry(lp),l) or not same(c.stat(rp),r):
                    raise Conflict("Source/destination changed since scan")
                if size is None:
                    raise Conflict("Source size unavailable; cannot verify transfer")
                self.status(f"{action.title()} {i}/{total}")
                self.log(f"{action.upper()} {rel}")
                t0=time.monotonic()
                done,last=0,0.0
                def report(delta=0,offset=None,finish=False):
                    nonlocal done,last
                    if offset is not None:
                        done=offset
                    else:
                        done+=delta
                        self.stats["bytes"]+=delta
                    self.check()
                    now=time.monotonic()
                    if now-last>=.20 or finish or offset is not None:
                        # Wire speed excludes resumed bytes.
                        speed=max(0,(done-(start_offset[0] or 0))/max(.001,now-t0))
                        self.progress(dict(file=rel,action=action,done=done,total=size,index=i,count=total,
                                           speed=speed,eta=(size-done)/speed if speed>0 else None))
                        last=now
                start_offset=[0]
                def initial(offset):
                    start_offset[0]=offset
                    report(offset=offset)
                if action=="download":
                    self.download(c,lp,rp,l,r,initial,report)
                    self.stats["downloaded"]+=1
                else:
                    initial(0)
                    self.upload(c,lp,rp,l,r,report)
                    self.stats["uploaded"]+=1
                self.db.remember(self.key,rel,local_entry(lp),c.stat(rp))
                report(finish=True)
            except Conflict as exc:
                self.stats["conflicts"]+=1
                self.log(f"CONFLICT {rel}: {exc}")
        self.status("Cycle complete")

    def download(self,c,lp,rp,l,r,initial,report):
        lp.parent.mkdir(parents=True,exist_ok=True)
        token=self.key[:12]
        part=lp.with_name(lp.name+"."+token+PART_SUFFIX)
        meta=lp.with_name(lp.name+"."+token+META_SUFFIX)
        for temp in (part,meta):
            if is_link(temp):
                raise Conflict("Temporary path is a symlink or reparse point")
            if temp.exists():
                st=temp.lstat()
                if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1:
                    raise Conflict("Temporary path is not an exclusive regular file")
        signature=dict(remote=r.signature,local=l.signature if l else None,size=r.size)
        offset=0
        if part.exists() and meta.exists() and r.signature is not None:
            try:
                if json.loads(meta.read_text(encoding="utf8"))==signature:
                    offset=part.stat().st_size
                    if offset>r.size:
                        offset=0
            except (OSError,ValueError):
                offset=0
        atomic_json(meta,signature)
        initial(offset)
        try:
            if offset==0 or offset!=r.size or not part.exists():
                c.download(rp,part,offset,report)
        except ftplib.error_perm as exc:
            # REST not supported: fallback to a new partial, never the final name.
            if offset and no_ftp_feature(exc):
                initial(0)
                c.download(rp,part,0,report)
            else:
                raise
        self.check()
        if part.stat().st_size!=r.size:
            raise SyncError("Downloaded byte count does not match source")
        if not same(c.stat(rp),r) or not same(local_entry(lp),l):
            raise Conflict("Source or destination changed during download")
        if r.mtime is not None:
            os.utime(part,(r.mtime,r.mtime))
        os.replace(part,lp)
        meta.unlink(missing_ok=True)

    def upload(self,c,lp,rp,l,r,report):
        parent=posixpath.dirname(rp)
        c.ensure(parent)
        temp=rp+"."+self.key[:12]+"."+uuid.uuid4().hex[:12]+PART_SUFFIX
        try:
            c.upload(lp,temp,report)
            self.check()
            e=c.stat(temp)
            if not e or e.size!=l.size or e.is_dir:
                raise SyncError("Uploaded byte count could not be verified")
            if not same(local_entry(lp),l) or not same(c.stat(rp),r):
                raise Conflict("Source or destination changed during upload")
            c.set_mtime(temp,l.mtime)
            # Revalidate destination immediately before commit.
            if not same(c.stat(rp),r):
                raise Conflict("Remote destination changed before rename")
            c.rename(temp,rp,r is not None)
            final=c.stat(rp)
            if not final or final.size!=l.size:
                raise SyncError("Final remote file could not be verified")
        except BaseException:
            # Only our unique staging file may be removed; leave final untouched.
            try:
                c.remove_temp(temp)
            except Exception:
                pass
            raise
