"""Existing Project Settings URL, embedded in the Preplot & Shapes workspace."""
import logging
import sqlite3
from django.core.exceptions import PermissionDenied
from django.http import JsonResponse
from django.shortcuts import redirect
from django.template.loader import render_to_string
from django.urls import reverse
from django.views.decorators.cache import never_cache
from django.views.decorators.csrf import csrf_protect
from django.views.decorators.http import require_http_methods
from .models import UserSettings
from .preplot_interval_estimator import estimate_intervals
from .project_settings_service import read_settings, save_settings, SettingsError, SettingsConflict, SECTIONS

logger = logging.getLogger(__name__)

def failure(message, status):
    return JsonResponse({"ok": False, "error": message}, status=status)

@never_cache
@csrf_protect
@require_http_methods(["GET", "POST"])
def project_settings_panel(request):
    # The existing URL is still protected by login_required in core.views.
    # Maintain the existing active-project and edit permission checks.
    embedded = request.GET.get("embedded") == "1"
    settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = settings.active_project
    if not project or getattr(project, "is_deleted", False):
        if request.method == "GET" and not embedded:
            return redirect("projects")
        return failure("No active project. Select a project and reload the page.", 409)
    if not project.can_edit(request.user):
        if request.method == "GET" and not embedded:
            raise PermissionDenied
        return failure("Project edit permission required.", 403)

    base_url = reverse("base_project_settings") + "?tab=project-settings"
    if request.method == "GET" and not embedded:
        # Keep the existing sidebar/menu link and bookmarks working.
        return redirect(base_url)

    sent_id = request.GET.get("project_id") if request.method == "GET" else request.POST.get("swl_project_id")
    if str(project.pk) != str(sent_id):
        return failure("The active project changed. Reload the page before editing settings.", 409)
    try:
        if request.method == "GET":
            if request.GET.get("action") == "estimate_intervals":
                result = estimate_intervals(project.db_path)
                return JsonResponse({"ok": True, "project_id": str(project.pk), **result})
            data, token = read_settings(project.db_path)
            html = render_to_string(
                "projects/partials/preplot_settings_form.html",
                {**data, "project": project, "can_edit": True, "swl_revision": token},
                request=request,
            )
            return JsonResponse({"ok": True, "html": html, "project_id": str(project.pk)})

        count = save_settings(project.db_path, request.POST, request.POST.get("swl_revision"))
        section = request.POST.get("swl_section")
        if section not in SECTIONS:
            section = "geometry"
        return JsonResponse({
            "ok": True,
            "changed_fields": count,
            "redirect": base_url + "&section=" + section + "&saved=1",
        })
    except SettingsConflict as exc:
        return failure(str(exc), 409)
    except SettingsError as exc:
        return failure(str(exc), 400)
    except sqlite3.Error:
        logger.exception("Project Settings database operation failed")
        return failure("Unable to read or save project settings. Check the database schema and whether it is locked. No settings were committed.", 500)
    except Exception:
        logger.exception("Project Settings failed")
        # POST returns immediately after the service has committed.
        return failure("Project Settings request failed. Reload the page and verify the saved values before retrying.", 500)
