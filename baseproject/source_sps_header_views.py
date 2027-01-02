"""Upload Source SPS project header templates with the existing permissions."""
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.http import JsonResponse
from django.views.decorators.csrf import csrf_protect
from django.views.decorators.http import require_POST

from core.models import UserSettings
from core.source_sps_headers import UPLOAD_TYPES, LABELS, MAX_SCAN, save_header


@login_required
@csrf_protect
@require_POST
def upload_source_sps_header(request):
    settings = UserSettings.objects.filter(user=request.user).first()
    project = settings.active_project if settings else None
    if not project:
        return JsonResponse({"error": "No active project."}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied
    if request.POST.get("source_header_project_id") != str(project.pk):
        return JsonResponse({"error": "Active project changed. Refresh Base Project Settings and retry."}, status=409)
    version = UPLOAD_TYPES.get(request.POST.get("file_type"))
    if not version:
        return JsonResponse({"error": "Select Source SPS 1.0 or Source SPS 2.1 header."}, status=400)
    files = request.FILES.getlist("files")
    if len(files) != 1:
        return JsonResponse({"error": "Select exactly one header file for this revision."}, status=400)
    try:
        raw = files[0].read(MAX_SCAN + 1)
        text = save_header(project.hdr_dir, version, raw[:MAX_SCAN], len(raw) > MAX_SCAN)
    except (ValueError, OSError) as exc:
        return JsonResponse({"error": str(exc)}, status=400)
    return JsonResponse({"status": "ok", "source_header_version": version,
                         "source_header_text": text, "upload_type": LABELS[version] + " header"})
