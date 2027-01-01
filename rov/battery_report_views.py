"""Authenticated SM battery report exports scoped to the user's active project."""
import json
import logging
from datetime import datetime, timezone
from django.contrib.auth.decorators import login_required
from django.http import FileResponse, JsonResponse
from django.utils.text import slugify
from django.views.decorators.csrf import csrf_protect
from django.views.decorators.http import require_POST, require_http_methods
from django.views.decorators.cache import never_cache
from core.models import UserSettings
from .reports.battery_report import read_project, ReportError, config

logger=logging.getLogger(__name__)

@login_required
@require_POST
@csrf_protect
def sm_battery_report(request):
    settings=UserSettings.objects.filter(user=request.user).select_related("active_project").first()
    project=settings.active_project if settings else None
    if not project or project.is_deleted:
        return JsonResponse({"error":"No active project."},status=400)
    if not project.can_view(request.user):
        return JsonResponse({"error":"You do not have access to this project."},status=403)
    try:
        if len(request.body)>16_384: raise ReportError("Report request too large.")
        payload=json.loads(request.body)
        if not isinstance(payload,dict): raise ReportError("Invalid report request.")
        if str(payload.get("project_id"))!=str(project.pk):
            return JsonResponse({"error":"Active project changed. Refresh the ROV page before generating a report."},status=409)
        kind=payload.get("format")
        if kind not in ("pdf","html"): raise ReportError("Select PDF or HTML.")
        cfg=config(payload.get("config"))
        now=datetime.now(timezone.utc)
        report=read_project(project.db_path,project.name,cfg,as_of=now,
            prepared_by=request.user.get_full_name().strip() or request.user.get_username())
        # Lazy imports avoid heavy report dependencies during unrelated page loads.
        if kind=="pdf":
            from .reports.battery_report_pdf import generate_pdf
            stream=generate_pdf(report);ctype="application/pdf"
        else:
            from .reports.battery_report_html import generate_html
            stream=generate_html(report);ctype="text/html"
        filename=f'SM_Battery_Life_{slugify(project.name) or "project"}_{now:%Y%m%d_%H%M%S}UTC.{kind}'
        resp=FileResponse(stream,content_type=ctype,as_attachment=True,filename=filename)
        resp["Cache-Control"]="private, no-store"
        resp["X-Content-Type-Options"]="nosniff"
        return resp
    except (ReportError,ValueError,UnicodeError) as exc:
        return JsonResponse({"error":str(exc)},status=400)
    except Exception:
        logger.exception("SM battery report generation failed for project %s",project.pk)
        return JsonResponse({"error":"Battery report generation failed. See the Django server log for details."},status=500)

@never_cache
@login_required
@csrf_protect
@require_http_methods(["GET","POST"])
def sm_battery_config(request):
    from .battery_report_config import load,save,ConfigConflict,MAX_BYTES
    settings=UserSettings.objects.filter(user=request.user).select_related("active_project").first()
    project=settings.active_project if settings else None
    if not project or project.is_deleted:
        return JsonResponse({"error":"No active project."},status=400)
    if not project.can_view(request.user):
        return JsonResponse({"error":"Permission denied."},status=403)
    can_edit=bool(project.can_edit(request.user))
    try:
        if request.method=="GET":
            document=load(project.db_path)
        else:
            if not can_edit: return JsonResponse({"error":"Only project editors can save model definitions."},status=403)
            if len(request.body)>MAX_BYTES: raise ReportError("Configuration request too large.")
            payload=json.loads(request.body)
            if not isinstance(payload,dict): raise ReportError("Invalid configuration request.")
            if str(payload.get("project_id"))!=str(project.pk):
                return JsonResponse({"error":"Active project changed. Refresh ROV."},status=409)
            document=save(project.db_path,payload.get("config"),payload.get("revision"))
        return JsonResponse({"ok":True,"project_id":str(project.pk),"can_edit":can_edit,"document":document})
    except ConfigConflict as exc:
        return JsonResponse({"error":str(exc)},status=409)
    except (ReportError,ValueError,UnicodeError) as exc:
        return JsonResponse({"error":str(exc)},status=400)
    except OSError:
        logger.exception("Battery configuration file operation failed")
        return JsonResponse({"error":"Could not access project battery model JSON. Check project folder permissions."},status=500)
