"""Authenticated source export endpoints; no project database writes."""
from datetime import datetime, timezone
import io, json, logging, tempfile, zipfile
from django.contrib.auth.decorators import login_required
from django.http import JsonResponse, FileResponse
from django.views.decorators.csrf import csrf_protect
from django.views.decorators.http import require_http_methods
from django.views.decorators.cache import never_cache
from core.models import UserSettings
from core.source_sps_headers import load_headers, export_header
from .source_sps_export import export, options, ExportError

logger=logging.getLogger(__name__)
from .source_sps_config import (config_path, load_configs, change_configs,
                                normalize, ConfigConflict, MAX_BYTES, DEFAULTS)

@never_cache
@login_required
@csrf_protect
@require_http_methods(["GET","POST"])
def source_sps_export_api(request):
    settings=UserSettings.objects.filter(user=request.user).first()
    project=settings.active_project if settings else None
    if not project: return JsonResponse({"ok":False,"error":"No active project."},status=400)
    if not project.can_view(request.user): return JsonResponse({"ok":False,"error":"Permission denied."},status=403)
    try:
        if request.method=="GET":
            opt=options(project.db_path)
            data=load_configs(config_path(project.db_path))
            # No need to send every table record; just report counts and available codes.
            project_headers=load_headers(project.hdr_dir)
            return JsonResponse({"ok":True,"project_id":str(project.pk),"count":len(opt["lines"]),
                                 "codes":opt["codes"],"production":opt["production"],"nonproduction":opt["nonproduction"],"kill":opt["kill"],
                                 "config":data,"defaults":DEFAULTS,"can_edit":bool(project.can_edit(request.user)),"project_headers":project_headers})
        if len(request.body)>MAX_BYTES+32768: raise ExportError("Export request is too large.")
        body=json.loads(request.body)
        if not isinstance(body,dict) or body.get("project_id")!=str(project.pk):
            raise ExportError("Active project has changed. Reopen the export dialog.")
        action=body.get("action","export")
        if action in ("config_create","config_update","config_delete","config_import"):
            if not project.can_edit(request.user):
                return JsonResponse({"ok":False,"error":"Only project editors can manage configurations."},status=403)
            d,selected,msg=change_configs(config_path(project.db_path),body)
            return JsonResponse({"ok":True,"config":d,"selected_id":selected,"message":msg})
        if action not in ("export","preview"): raise ExportError("Unknown export action.")
        cfg=normalize({**body,"header_text":""})
        # Project header files are authoritative; ignore old preset/client templates.
        cfg["header_text"]=export_header(project.hdr_dir,cfg["version"],cfg["header"])
        result,stats=export(project.db_path,cfg,project.name)
        if action=="preview":
            return JsonResponse({"ok":True,"files":list(result),"records":sum(x["rows"] for x in stats),
                                 "line_count":len(stats),"stats":stats[:100],"truncated":len(stats)>100})
        if len(result)==1:
            name,raw=next(iter(result.items()))
            response=FileResponse(io.BytesIO(raw),as_attachment=True,filename=name,content_type="application/octet-stream")
            return response
        raw=tempfile.SpooledTemporaryFile(max_size=10*1024*1024,mode="w+b")
        with zipfile.ZipFile(raw,"w",zipfile.ZIP_DEFLATED) as z:
            for name,content in result.items(): z.writestr(name,content)
        raw.seek(0)
        response=FileResponse(raw,as_attachment=True,filename="Source_SPS_"+datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")+".zip",content_type="application/zip")
        return response
    except ConfigConflict as exc:
        return JsonResponse({"ok":False,"error":str(exc)},status=409)
    except (ValueError, OSError, KeyError) as exc:
        logger.info("Source SPS export rejected: %s",exc)
        return JsonResponse({"ok":False,"error":str(exc)},status=400)
    except Exception as exc:
        logger.exception("Source SPS export failed")
        return JsonResponse({"ok":False,"error":"Source SPS export failed. Check the server log and database schema. "+str(exc)},status=500)
