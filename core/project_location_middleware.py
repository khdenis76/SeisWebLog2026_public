"""Keep the active-project reference when its external database is missing."""
from django.contrib import messages
from django.shortcuts import redirect
from django.urls import Resolver404, resolve

from .models import UserSettings
from .project_location import database_present

# These views operate on the central registry, not the survey database. They
# must remain usable even when the currently active project is missing.
REGISTRY_VIEWS = {
    "projects", "project_create", "project_detail", "project_relocate",
    "project_set_active", "project_delete", "project_members",
    "login", "logout", "signup", "set_theme", "api_version",
}


class ActiveProjectMiddleware:
    def __init__(self, get_response):
        self.get_response = get_response

    def __call__(self, request):
        request.active_project = None
        if not request.user.is_authenticated:
            return self.get_response(request)

        settings_obj, _ = UserSettings.objects.get_or_create(user=request.user)
        project = settings_obj.active_project
        if project is None:
            return self.get_response(request)

        # URL resolution normally happens *after* middleware __call__.
        # Explicitly resolve before deciding whether a recovery view is allowed.
        try:
            match = resolve(request.path_info, urlconf=getattr(request, "urlconf", None))
        except Resolver404:
            return self.get_response(request)

        available = (
            not getattr(project, "is_deleted", False)
            and project.can_view(request.user)
            and database_present(project)
        )
        if available:
            request.active_project = project
            return self.get_response(request)

        # Preserve the FK so the user can reconnect the very same project.
        # Do not allow any survey view to open an absent DB (SQLite could
        # otherwise silently create an empty replacement at the old path).
        if match.url_name in REGISTRY_VIEWS or match.namespace == "admin":
            return self.get_response(request)

        messages.warning(request, "The active project database is unavailable. "
                         "Use Relocate on its project card, or select another project.")
        return redirect("projects")
