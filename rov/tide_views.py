"""Permission-checked project tide data management endpoints."""
import csv
import sqlite3

from django.contrib.auth.decorators import login_required
from django.http import JsonResponse, StreamingHttpResponse
from django.views.decorators.http import require_http_methods
from django.views.decorators.csrf import csrf_protect
from core.models import UserSettings
from .tides import TideError, TideStore


class _CsvEcho:
    def write(self, value):
        return value


@login_required
@require_http_methods(["GET", "POST"])
@csrf_protect
def rov_tide_prediction(request):
    settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)
    if not project.can_view(request.user):
        return JsonResponse({"ok": False, "error": "Permission denied."}, status=403)
    can_edit = project.can_edit(request.user)
    try:
        store = TideStore(project.db_path)
        if request.method == "GET":
            action = request.GET.get("action", "status")
            if action == "status":
                response = JsonResponse({"ok": True, "prediction": store.status(), "can_edit": can_edit})
            elif action == "chart":
                data = store.chart(request.GET.get("start"), request.GET.get("end"))
                response = JsonResponse({"ok": True, **data})
            elif action == "csv":
                if not store.status():
                    raise TideError("No tide data to export.")
                writer = csv.writer(_CsvEcho())
                response = StreamingHttpResponse((writer.writerow(row) for row in store.csv_rows()),
                    content_type="text/csv; charset=utf-8")
                response["Content-Disposition"] = 'attachment; filename="TidePrediction_UTC_MSL.csv"'
            else:
                raise TideError("Unknown tide management action.")
            response["Cache-Control"] = "no-store"
            return response
        if not can_edit:
            return JsonResponse({"ok": False, "error": "You do not have editing permission."}, status=403)
        action = request.POST.get("action")
        legacy_replace = request.POST.get("replace") in ("1", "on", "true")
        if not action:
            action = "replace" if legacy_replace else "new"
        confirmed = request.POST.get("confirm") in ("1", "on", "true")
        if action in {"replace", "delete_range", "delete_all", "merge"}:
            if not confirmed and not (action == "replace" and legacy_replace):
                raise TideError("Confirm this tide database operation before proceeding.")
        if action in {"delete_range", "delete_all"}:
            info, count = store.delete(start=request.POST.get("start"), end=request.POST.get("end"),
                                       all_records=action == "delete_all")
            return JsonResponse({"ok": True, "prediction": info, "can_edit": can_edit,
                                 "operation": action, "counts": {"deleted": count}})
        if action not in {"new", "merge", "replace"}:
            raise TideError("Unknown tide management action.")
        file = request.FILES.get("file")
        if not file:
            raise TideError("Select a prediction file.")
        if file.size > 20 * 1024 * 1024:
            raise TideError("Tide file exceeds the 20 MB limit.")
        info, counts = store.upload(file.read(), file.name, datum=request.POST.get("datum", ""),
                                    mode=action, return_counts=True)
        return JsonResponse({"ok": True, "prediction": info, "can_edit": can_edit,
                             "operation": action, "counts": counts})
    except TideError as exc:
        return JsonResponse({"ok": False, "error": str(exc)}, status=400)
    except (sqlite3.Error, OSError):
        return JsonResponse({"ok": False, "error": "Could not access the active project's tide database."}, status=500)
