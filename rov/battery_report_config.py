"""Versioned project-local battery definitions, stored beside project.sqlite3."""
from datetime import datetime,timezone
from pathlib import Path
import json
import os
import tempfile
from .reports.battery_report import config, ReportError
from .sps_export_configs import _locked

FILENAME="node_battery_models.json"
MAX_BYTES=64*1024

class ConfigConflict(ReportError): pass

def path_for(db_path):
    db=Path(db_path).resolve()
    if not db.is_file(): raise ReportError("Active project database is unavailable.")
    return db.parent/FILENAME

def load(db_path):
    p=path_for(db_path)
    try:
        with p.open("rb") as stream: raw=stream.read(MAX_BYTES+1)
    except FileNotFoundError:
        return {"version":1,"revision":0,"config":config()}
    try:
        if len(raw)>MAX_BYTES: raise ReportError("Battery configuration JSON is too large.")
        d=json.loads(raw.decode("utf-8-sig"))
        if not isinstance(d,dict) or d.get("version")!=1 or type(d.get("revision")) is not int or d["revision"]<0 or not isinstance(d.get("config"),dict):
            raise ReportError("Invalid battery configuration version or revision.")
        return {"version":1,"revision":d["revision"],"config":config(d.get("config")),"updated_utc":d.get("updated_utc","")}
    except (UnicodeError,json.JSONDecodeError) as exc:
        raise ReportError("Battery model configuration JSON is invalid; repair or restore it.") from exc

def save(db_path,cfg,revision):
    p=path_for(db_path)
    if not isinstance(cfg,dict): raise ReportError("Configuration must be an object.")
    validated=config(cfg)
    if type(revision) is not int or revision<0: raise ReportError("Invalid configuration revision.")
    with _locked(p):
        old=load(db_path)
        if old["revision"]!=revision: raise ConfigConflict("Battery definitions were changed by another user. Reload saved settings first.")
        document={"version":1,"revision":revision+1,"config":validated,
                  "updated_utc":datetime.now(timezone.utc).isoformat(timespec="seconds")}
        raw=(json.dumps(document,indent=2,ensure_ascii=False)+"\n").encode("utf-8")
        if len(raw)>MAX_BYTES: raise ReportError("Battery configuration JSON is too large.")
        tmp=None
        try:
            with tempfile.NamedTemporaryFile(dir=p.parent,prefix=".battery_models_",suffix=".tmp",delete=False) as f:
                tmp=f.name;f.write(raw);f.flush();os.fsync(f.fileno())
            os.replace(tmp,p)
        finally:
            if tmp and os.path.exists(tmp): os.unlink(tmp)
        return document
