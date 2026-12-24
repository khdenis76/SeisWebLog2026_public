from pathlib import Path

from django.contrib import messages

from core.models import UserSettings
from core.project_location import database_present  # SWL_PROJECT_RELOCATION_V1


def get_valid_active_project(request, warn=True):
    """
    Returns the user's active project if it exists and its db file is present.
    If unavailable, preserves active_project and returns None.
    """
    if not request.user.is_authenticated:
        return None

    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        if warn:
            messages.warning(request, "Please select a project first.")
        return None

    if getattr(project, "is_deleted", False) or not project.can_view(request.user) or not database_present(project):
        if warn:
            messages.warning(
                request,
                "Your active project is unavailable. Relocate it from the Projects page or select another project."
            )
        return None

    return project