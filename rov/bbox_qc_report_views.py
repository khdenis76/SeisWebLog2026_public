"""Authenticated, read-only download endpoint."""
import json
import logging
from django.contrib.auth.decorators import login_required
from django.http import FileResponse, JsonResponse
from django.views.decorators.http import require_POST
from django.views.decorators.csrf import csrf_protect
from core.models import UserSettings
from .bbox_qc_report import generate, ReportError

log=logging.getLogger(__name__)

@login_required
@require_POST
@csrf_protect
def bbox_qc_report(request):
    settings=UserSettings.objects.filter(user=request.user).select_related("active_project").first()
    project=settings.active_project if settings else None
    if project is None or project.is_deleted:
        return JsonResponse({"error":"No active project."},status=400)
    if not project.can_view(request.user):
        return JsonResponse({"error":"You do not have access to this project."},status=403)
    try:
        payload=json.loads(request.body)
        if not isinstance(payload,dict):raise ReportError("Invalid request.")
        if str(payload.get("project_id"))!=str(project.pk):
            return JsonResponse({"error":"Active project changed. Refresh the ROV page before generating a report."},status=409)
        stream,name=generate(project.db_path,project.name,payload,prepared_by=request.user.get_full_name().strip() or request.user.get_username())
        return FileResponse(stream,as_attachment=True,filename=name)
    except (ReportError,json.JSONDecodeError,UnicodeDecodeError) as exc:
        return JsonResponse({"error":str(exc)},status=400)
    except Exception:
        log.exception("Black Box QC report failed for project %s",project.pk)
        return JsonResponse({"error":"Black Box QC report generation failed. See the Django server log for details."},status=500)
