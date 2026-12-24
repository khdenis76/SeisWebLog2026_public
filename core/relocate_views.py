"""Two-step, owner/admin-only project relocation. No project DB writes."""
import logging

from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core import signing
from django.core.exceptions import PermissionDenied, ValidationError
from django.db import DatabaseError, transaction
from django.shortcuts import get_object_or_404, redirect, render
from django.views.decorators.csrf import csrf_protect
from django.views.decorators.http import require_http_methods

from .models import Project
from .project_location import (
    can_relocate, database_present, inspect_location, same_database, saved_database_path, LocationError,
)

LOG = logging.getLogger("seisweblog.audit")
TOKEN_SALT = "seisweblog-project-relocation-v1"


def _check_duplicate(project, candidate):
    for other in Project.objects.exclude(pk=project.pk).only("root_path", "folder_name"):
        try:
            duplicate = same_database(other.db_path, candidate["db_path"])
        except (OSError, RuntimeError, ValueError):
            duplicate = False
        if duplicate:
            raise LocationError("This database is already registered under another project.")


def _snapshot(project, candidate, user):
    return {
        "pk": project.pk,
        "user": user.pk,
        "old_root": project.root_path,
        "old_folder": project.folder_name,
        "candidate": candidate,
    }


@login_required
@csrf_protect
@require_http_methods(["GET", "POST"])
def project_relocate_view(request, pk):
    project = get_object_or_404(Project, pk=pk)
    if not can_relocate(project, request.user):
        raise PermissionDenied("Only the project owner with write access or a superuser can relocate it.")

    path = ""
    candidate = None
    token = ""
    error = ""
    if request.method == "POST":
        action = request.POST.get("action", "check")
        path = request.POST.get("location", "").strip()
        try:
            if action == "check":
                candidate = inspect_location(path)
                _check_duplicate(project, candidate)
                token = signing.dumps(_snapshot(project, candidate, request.user), salt=TOKEN_SALT)
            elif action == "confirm":
                try:
                    confirmed = signing.loads(request.POST.get("token", ""), salt=TOKEN_SALT, max_age=900)
                except signing.BadSignature as exc:
                    raise LocationError("The confirmation has expired or is invalid. Check the new location again.") from exc
                if confirmed.get("pk") != project.pk or confirmed.get("user") != request.user.pk:
                    raise LocationError("This confirmation does not belong to your project. Check the location again.")
                path = confirmed["candidate"]["db_path"]
                if request.POST.get("confirm_database") != "yes":
                    raise LocationError("Check the database identity and tick the confirmation box first.")
                # Serialize changes to the registry where supported. The
                # compare-and-update also catches a stale confirmation on SQLite.
                with transaction.atomic():
                    project = get_object_or_404(Project.objects.select_for_update(), pk=pk)
                    if not can_relocate(project, request.user):
                        raise PermissionDenied
                    new = inspect_location(path)
                    if _snapshot(project, new, request.user) != confirmed:
                        raise LocationError("The project location or database has changed. Check it again before saving.")
                    _check_duplicate(project, new)
                    old_path = saved_database_path(project)
                    # Only these two registry fields change. Never call a
                    # project creation/init routine and never rewrite survey data.
                    project.root_path = new["root_path"]
                    project.folder_name = new["folder_name"]
                    project.full_clean()
                    updated = Project.objects.filter(
                        pk=pk, root_path=confirmed["old_root"], folder_name=confirmed["old_folder"]
                    ).update(root_path=project.root_path, folder_name=project.folder_name)
                    if updated != 1:
                        raise LocationError("Another user changed the project location. Check it again.")
                LOG.info("Project relocation: project_id=%s user=%s old=%s new=%s",
                         project.pk, request.user.username, old_path, new["db_path"])
                messages.success(request, f"{project.name} reconnected to its new location.")
                return redirect("projects")
            else:
                raise LocationError("Unknown action. Check the new location again.")
        except DatabaseError:
            LOG.exception("Project relocation registry update failed")
            error = "Could not save the new location. The registry may be busy; check the location again."
            candidate = None
            token = ""
        except (LocationError, ValidationError) as exc:
            error = "; ".join(exc.messages) if isinstance(exc, ValidationError) else str(exc)
            # If confirmation failed, require a fresh preview.
            candidate = None
            token = ""
            project.refresh_from_db()

    return render(request, "projects/relocate.html", {
        "project": project,
        "old_available": database_present(project),
        "old_db_path": saved_database_path(project),
        "location": path,
        "candidate": candidate,
        "token": token,
        "error": error,
    })
