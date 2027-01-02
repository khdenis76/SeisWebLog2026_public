"""Project-local, named Source SPS export configurations.

Source and ROV presets intentionally use different JSON documents.  Legacy
Source settings (one saved form) are migrated without losing header templates.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
import json
import os
import re
import tempfile
import uuid

from .source_sps_export import ExportError

CONFIG_NAME = "source_sps_export.json"
KIND = "source-sps-export"
VERSION = 2
MAX_BYTES = 3 * 1024 * 1024
MAX_CONFIGS = 100
MAX_HEADER = 120000
DEFAULTS = {
    "version":"1", "output":"single", "line_mode":"sail", "scope":"selected",
    "prefix":"", "suffix":".HR.S01", "combined_name":"ALL", "header":False,
    "micros":True, "legacy":False, "tide_mode":"none", "increment":"",
    "side":"auto", "day_mode":"calendar", "start_year":"",
}

class ConfigConflict(ExportError):
    pass

def normalize(body):
    """Validate an export form; transient selection and confirmation are allowed."""
    if not isinstance(body,dict): raise ExportError("Invalid request.")
    cfg={k:body.get(k,v) for k,v in DEFAULTS.items()}
    for k in ("header","micros","legacy"):
        if type(cfg[k]) is not bool: raise ExportError(f"Invalid {k}.")
    for k in ("version","output","line_mode","scope","prefix","suffix","combined_name","tide_mode","side","increment","day_mode","start_year"):
        if not isinstance(cfg[k],str) or len(cfg[k])>100: raise ExportError(f"Invalid {k}.")
    for k,choices in {"version":("1","2"),"output":("single","combined"),"line_mode":("sail","source"),
                      "scope":("selected","all"),"day_mode":("calendar","continuous"),"tide_mode":("none","raw","level"),"side":("auto","right","left")}.items():
        if cfg[k] not in choices: raise ExportError(f"Invalid {k}.")
    if cfg["increment"] and (not re.fullmatch(r"[0-9]+",cfg["increment"]) or int(cfg["increment"])<=0 or int(cfg["increment"])%3):
        raise ExportError("Manual sail line increment must be positive and divisible by 3.")
    vals=body.get("codes",[])
    if not isinstance(vals,list) or not all(isinstance(x,str) and re.fullmatch("[A-Z]",x) for x in vals):
        raise ExportError("Invalid fire codes.")
    cfg["codes"]=list(dict.fromkeys(vals))
    vals=body.get("selected",[])
    if not isinstance(vals,list) or not all(isinstance(x,str) and len(x)<=100 for x in vals):
        raise ExportError("Invalid selected sail lines.")
    cfg["selected"]=list(dict.fromkeys(vals))
    cfg["header_text"]=body.get("header_text","")
    if not isinstance(cfg["header_text"],str) or len(cfg["header_text"])>MAX_HEADER: raise ExportError("Invalid source header.")
    cfg["confirm"]=body.get("confirm") is True
    return cfg

def config_path(db_path):
    db=Path(db_path).resolve()
    if not db.is_file(): raise ExportError("The active project database is unavailable.")
    return db.parent/CONFIG_NAME

def _empty():
    return {"version":VERSION,"kind":KIND,"revision":0,"configs":[]}

def _name(value):
    if not isinstance(value,str) or not 1<=len(value.strip())<=80 or not value.strip().isprintable():
        raise ExportError("Configuration name must contain 1–80 printable characters.")
    return value.strip()

def _settings(values):
    if not isinstance(values,dict): raise ExportError("Invalid configuration settings.")
    # Never store table row selections, export-all scope or tide confirmation.
    cfg=normalize({**values,"selected":[],"scope":"selected","confirm":False,"header_text":""})
    result={k:cfg[k] for k in DEFAULTS if k!="scope"}
    if "codes" in values:
        result["codes"]=cfg["codes"]
    return result

def _headers(value):
    if not isinstance(value,dict) or set(value)-{"1","2"}:
        raise ExportError("Invalid Source header templates.")
    result={}
    for k in ("1","2"):
        v=value.get(k,"")
        if not isinstance(v,str) or len(v)>MAX_HEADER:
            raise ExportError("Source header template is invalid or too large.")
        result[k]=v
    return result

def _entry(name, settings, headers, ident=None):
    return {"id":ident or uuid.uuid4().hex,"name":_name(name),"settings":_settings(settings),
            "headers":_headers(headers),"updated_at":datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00","Z")}

def _validate_document(data, *, incoming=False):
    if not isinstance(data,dict) or data.get("kind")!=KIND or data.get("version")!=VERSION:
        raise ExportError("Unsupported Source SPS configuration JSON. ROV configurations are separate.")
    rows=data.get("configs")
    rev=data.get("revision",0)
    if not isinstance(rows,list) or len(rows)>MAX_CONFIGS or type(rev) is not int or rev<0:
        raise ExportError("Invalid configuration list or revision.")
    clean=[]; names=set(); ids=set()
    for row in rows:
        if not isinstance(row,dict): raise ExportError("Invalid configuration entry.")
        name=_name(row.get("name")); folded=name.casefold()
        if folded in names: raise ExportError("Duplicate configuration names.")
        names.add(folded)
        settings=_settings(row.get("settings")); headers=_headers(row.get("headers",{}))
        if incoming:
            clean.append({"name":name,"settings":settings,"headers":headers})
            continue
        ident=row.get("id")
        stamp=row.get("updated_at","")
        if not isinstance(ident,str) or not re.fullmatch(r"[a-f0-9]{32}",ident) or ident in ids:
            raise ExportError("Invalid or duplicate configuration ID.")
        if not isinstance(stamp,str) or len(stamp)>40: raise ExportError("Invalid configuration date.")
        ids.add(ident)
        clean.append({"id":ident,"name":name,"settings":settings,"headers":headers,"updated_at":stamp})
    return {"version":VERSION,"kind":KIND,"revision":rev,"configs":clean}

def _migrate_legacy(data):
    # The previous exporter stored one settings object plus separate revision headers.
    if not isinstance(data,dict) or not isinstance(data.get("settings"),dict) or not isinstance(data.get("headers"),dict):
        raise ExportError("Invalid Source SPS configuration file.")
    rev=data.get("revision",0)
    if type(rev) is not int or rev<0: raise ExportError("Invalid configuration revision.")
    return {"version":VERSION,"kind":KIND,"revision":rev,"configs":[
        {"id":"00000000000000000000000000000001","name":"Previous settings",
         "settings":_settings(data["settings"]),"headers":_headers(data["headers"]),"updated_at":""}
    ]}

def load_configs(path):
    try:
        with Path(path).open("rb") as f: raw=f.read(MAX_BYTES+1)
    except FileNotFoundError:
        return _empty()
    if len(raw)>MAX_BYTES: raise ExportError("Source SPS configuration JSON is too large.")
    try: data=json.loads(raw.decode("utf-8-sig"))
    except (ValueError,UnicodeError) as exc:
        raise ExportError("Source SPS configuration JSON is invalid; it was not changed.") from exc
    if isinstance(data,dict) and "configs" not in data and "settings" in data:
        return _migrate_legacy(data)
    return _validate_document(data)

@contextmanager
def _locked(path):
    """Cross-worker read/modify/write serialization on Windows and POSIX."""
    lock_path=Path(str(path)+".lock")
    with lock_path.open("a+b") as lock:
        lock.seek(0,os.SEEK_END)
        if lock.tell()==0:
            lock.write(b"\0");lock.flush()
        lock.seek(0)
        if os.name=="nt":
            import msvcrt
            msvcrt.locking(lock.fileno(),msvcrt.LK_LOCK,1)
        else:
            import fcntl
            fcntl.flock(lock.fileno(),fcntl.LOCK_EX)
        try: yield
        finally:
            lock.seek(0)
            if os.name=="nt": msvcrt.locking(lock.fileno(),msvcrt.LK_UNLCK,1)
            else: fcntl.flock(lock.fileno(),fcntl.LOCK_UN)

def _write(path,doc):
    raw=(json.dumps(doc,indent=2,ensure_ascii=False)+"\n").encode("utf-8")
    if len(raw)>MAX_BYTES: raise ExportError("Source configurations exceed the 3 MB size limit.")
    name=None
    try:
        with tempfile.NamedTemporaryFile(dir=Path(path).parent,prefix=".source_sps_",suffix=".tmp",delete=False) as f:
            name=f.name;f.write(raw);f.flush();os.fsync(f.fileno())
        os.replace(name,path)
    finally:
        if name and os.path.exists(name): os.unlink(name)

def change_configs(path,body):
    rev=body.get("revision")
    if type(rev) is not int or rev<0: raise ExportError("Refresh the configurations and try again.")
    action=body.get("action")
    with _locked(Path(path)):
        data=load_configs(path)
        if data["revision"]!=rev: raise ConfigConflict("Configurations changed in another session. Refresh and retry.")
        configs=data["configs"]; selected=None
        if action in ("config_create","config_update"):
            ident=body.get("id") if action=="config_update" else None
            name=_name(body.get("name"))
            if ident is not None and not any(c["id"]==ident for c in configs):
                raise ExportError("Configuration no longer exists.")
            if action=="config_update" and ident is None: raise ExportError("Select a saved configuration to update.")
            if any(c["name"].casefold()==name.casefold() and c["id"]!=ident for c in configs):
                raise ExportError("A configuration with this name already exists.")
            if ident is None and len(configs)>=MAX_CONFIGS: raise ExportError("Maximum configuration count reached.")
            # Keep existing legacy templates for recovery; new presets use project headers.
            previous=next((c for c in configs if c["id"]==ident),None)
            entry=_entry(name,body.get("settings"),previous["headers"] if previous is not None and "headers" not in body else body.get("headers",{}),ident)
            if not entry["settings"].get("codes"): raise ExportError("Select at least one fire code before saving the preset.")
            if ident is None: configs.append(entry)
            else: configs[:]=[entry if c["id"]==ident else c for c in configs]
            selected=entry["id"];msg="Configuration saved."
        elif action=="config_delete":
            ident=body.get("id")
            filtered=[c for c in configs if c["id"]!=ident]
            if len(filtered)==len(configs): raise ExportError("Configuration no longer exists.")
            configs[:]=filtered;msg="Configuration deleted."
        elif action=="config_import":
            incoming=_validate_document(body.get("document"),incoming=True)
            names={c["name"].casefold() for c in configs}; skipped=0
            for entry in incoming["configs"]:
                if entry["name"].casefold() in names:
                    skipped+=1;continue
                if len(configs)>=MAX_CONFIGS: raise ExportError("Import would exceed maximum configuration count.")
                record=_entry(entry["name"],entry["settings"],entry["headers"])
                configs.append(record);names.add(record["name"].casefold())
            count=len(incoming["configs"])-skipped
            msg=f"Imported {count} configuration(s); skipped {skipped} matching name(s)."
            if not count: return data,None,msg
        else:
            raise ExportError("Unknown configuration action.")
        data["revision"]+=1
        _write(path,data)
        return data,selected,msg
