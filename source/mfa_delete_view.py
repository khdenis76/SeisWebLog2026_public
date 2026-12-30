"""Authenticated, project-scoped MFA deletion."""
import json
import logging
from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.views.decorators.http import require_POST
from django.views.decorators.csrf import csrf_protect
from core.models import UserSettings
from utils.decorators import log_action
from .workspace_totals import delete_mfa_files

logger = logging.getLogger(__name__)


@login_required
@require_POST
@csrf_protect
@log_action("delete MFA files", object_type="SOU_MFA")
def mfa_delete_selected(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project or not project.can_edit(request.user):
        return JsonResponse({"ok": False, "error": "No active project or permission denied."}, status=403)
    try:
        data = json.loads(request.body)
        ids = data.get("ids") if isinstance(data, dict) else None
        if not isinstance(ids, list) or len(ids) > 10000:
            raise ValueError("Select up to 10,000 MFA files.")
        deleted = delete_mfa_files(project.db_path, ids)
    except (ValueError, TypeError, UnicodeDecodeError) as exc:
        return JsonResponse({"ok": False, "error": str(exc)}, status=400)
    except LookupError as exc:
        return JsonResponse({"ok": False, "error": str(exc)}, status=409)
    except Exception:
        logger.exception("MFA deletion failed")
        return JsonResponse({"ok": False, "error": "MFA deletion failed. No database changes were committed."}, status=500)
    return JsonResponse({"ok": True, "deleted": deleted})
