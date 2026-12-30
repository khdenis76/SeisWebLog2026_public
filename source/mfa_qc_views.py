"""Project-scoped lazy MFA QC endpoints."""
import logging
import sqlite3
from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.views.decorators.http import require_GET
from core.models import UserSettings
from .mfa_qc_data import list_pages, page_data

logger = logging.getLogger(__name__)


def _response(payload, status=200):
    response = JsonResponse(payload, status=status, json_dumps_params={"allow_nan": False})
    response["Cache-Control"] = "private, no-store"
    return response


def _read(request, reader, *ids):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project or not project.can_view(request.user):
        return _response({"ok": False, "error": "No active project or permission denied."}, 403)
    try:
        return _response({"ok": True, **reader(project.db_path, *ids)})
    except LookupError as exc:
        return _response({"ok": False, "error": str(exc)}, 404)
    except (OSError, sqlite3.Error):
        logger.exception("MFA QC database read failed")
        return _response({"ok": False, "error": "Unable to read MFA data from the active project."}, 500)


@login_required
@require_GET
def mfa_qc_pages(request, file_id):
    return _read(request, list_pages, file_id)


@login_required
@require_GET
def mfa_qc_page(request, file_id, page_id):
    return _read(request, page_data, file_id, page_id)


@login_required
@require_GET
def mfa_qc_table(request, file_id, page_id):
    from .mfa_qc_data import page_table
    try:
        offset = int(request.GET.get("offset", "0"))
        if offset < 0 or offset > 2147483647:
            raise ValueError()
    except (TypeError, ValueError):
        return _response({"ok": False, "error": "Invalid table offset."}, 400)
    return _read(request, page_table, file_id, page_id, offset)
