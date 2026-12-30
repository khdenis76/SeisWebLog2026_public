"""Existing BBOX editor, served on demand for the Preplot workspace."""
from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.template.loader import render_to_string
from django.views.decorators.http import require_GET
from django.views.decorators.cache import never_cache
from core.models import UserSettings
from rov.dsrclass import DSRDB

@login_required
@require_GET
@never_cache
def preplot_bbox_config_panel(request):
    settings = UserSettings.objects.filter(user=request.user).first()
    project = settings.active_project if settings else None
    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)
    if not project.can_edit(request.user):
        return JsonResponse({"ok": False, "error": "Project edit permission required."}, status=403)
    # Preserve the original ROV editor's schema/field discovery.
    dsr = DSRDB(project.db_path)
    dsr.ensure_bbox_config_schema()
    html = render_to_string(
        "baseproject/partials/preplot_bbox_config_editor.html",
        {"bbox_fields_selectors": dsr.get_config_selector_table()},
        request=request,
    )
    return JsonResponse({"ok": True, "html": html})
