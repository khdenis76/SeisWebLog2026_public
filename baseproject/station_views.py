"""Shared handler behind existing RP/SP deletion endpoints."""
import json
import logging
from django.http import JsonResponse
from django.template.loader import render_to_string
from core.models import UserSettings
from core.projectdb import ProjectDB
from .station_service import delete_stations, StationConflict

logger=logging.getLogger(__name__)

def delete_preplot_station_selection(request,kind):
    try:
        payload=json.loads(request.body.decode("utf-8"))
        if not isinstance(payload,dict) or payload.get("confirmed") is not True:
            return JsonResponse({"ok":False,"error":"Confirm the station deletion first."},status=400)
        settings=UserSettings.objects.filter(user=request.user).first()
        project=settings.active_project if settings else None
        if not project: return JsonResponse({"ok":False,"error":"No active project."},status=400)
        if not project.can_edit(request.user):
            return JsonResponse({"ok":False,"error":"Project edit permission required."},status=403)
        if str(project.pk)!=str(payload.get("project_id")):
            return JsonResponse({"ok":False,"error":"The active project changed. Refresh the page before deleting stations."},status=409)
        result=delete_stations(project.db_path,kind,payload.get("line_id"),payload.get("point_ids"))
    except StationConflict as exc:
        return JsonResponse({"ok":False,"error":str(exc)},status=409)
    except (ValueError,TypeError,UnicodeError) as exc:
        return JsonResponse({"ok":False,"error":str(exc)},status=400)
    except Exception:
        logger.exception("Station delete failed")
        return JsonResponse({"ok":False,"error":"Station deletion failed; no changes were committed."},status=500)

    # Deletion/geometry are committed at this point. Report refresh failures
    # separately; never return a misleading 'delete failed' after a commit.
    points=result.pop("points")
    result.update(ok=True)
    try:
        template="rl_point_list.html" if kind=="R" else "sl_point_list.html"
        result["point_table"]=render_to_string("baseproject/partials/"+template,
            {"point_list":points,"line_id":result["line_id"]},request=request)
        pdb=ProjectDB(project.db_path)
        summary=pdb.get_preplot_summary_allfiles()
        result["prep_stat"]=render_to_string("baseproject/partials/preplot_stat_body.html",
            {"sou_preplot_summary":summary.get("SLPreplot") or {},"rec_preplot_summary":summary.get("RLPreplot") or {}},request=request)
        from bokeh.embed import json_item
        from .preplot_graphics import PreplotGraphics
        result["preplot_map"]=json_item(PreplotGraphics(project.db_path).preplot_map(
            src_epsg=pdb.get_main().epsg,show_shapes=True,show_layers=True,show_scale_bar=True))
        if result["preplot_map"] is None: result["warning"]="Station deletion completed. Reload the page to refresh the map."
    except Exception:
        logger.exception("Station deletion succeeded; page refresh failed")
        result["warning"]="Station deletion completed. Reload the page to refresh the remaining data and map."
    return JsonResponse(result)
