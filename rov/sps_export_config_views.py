"""Authenticated project-specific SPS configuration API."""
import json
import logging

from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.views.decorators.cache import never_cache
from django.views.decorators.csrf import csrf_protect
from django.views.decorators.http import require_http_methods

from core.models import UserSettings
from .sps_export_configs import (
    ConfigConflict, ConfigError, MAX_BYTES, config_path, load_configs, change_configs,
)

logger = logging.getLogger(__name__)


@never_cache
@login_required
@csrf_protect
@require_http_methods(["GET", "POST"])
def sps_export_config_api(request):
    user_settings = UserSettings.objects.filter(user=request.user).first()
    project = user_settings.active_project if user_settings else None
    if not project:
        return JsonResponse({"ok": False, "message": "No active project."}, status=400)
    if not project.can_view(request.user):
        return JsonResponse({"ok": False, "message": "Permission denied."}, status=403)
    can_edit = bool(project.can_edit(request.user))
    project_id = str(project.pk)

    try:
        path = config_path(project.db_path)
        if request.method == "GET":
            document = load_configs(path)
            return JsonResponse({"ok": True, "project_id": project_id,
                                 "can_edit": can_edit, "document": document})
        if not can_edit:
            return JsonResponse({"ok": False, "message": "Only project editors can manage configurations."}, status=403)
        if len(request.body) > MAX_BYTES + 4096:
            raise ConfigError("Configuration request is too large.")
        try:
            body = json.loads(request.body)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise ConfigError("Invalid JSON request.") from exc
        if not isinstance(body, dict):
            raise ConfigError("Invalid configuration request.")
        if body.get("project_id") != project_id:
            raise ConfigConflict("The active project changed. Reopen the export dialog.")
        document, selected, message = change_configs(path, body)
        return JsonResponse({"ok": True, "project_id": project_id, "can_edit": can_edit,
                             "document": document, "selected_id": selected, "message": message})
    except ConfigConflict as exc:
        return JsonResponse({"ok": False, "message": str(exc)}, status=409)
    except ConfigError as exc:
        return JsonResponse({"ok": False, "message": str(exc)}, status=400)
    except OSError:
        logger.exception("SPS export configuration file operation failed")
        return JsonResponse({"ok": False, "message": "Could not access the project configuration file. Check the project folder and permissions."}, status=500)
