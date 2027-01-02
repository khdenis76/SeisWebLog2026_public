import json
import tempfile
from datetime import date
from pathlib import Path

from django.contrib.auth.decorators import login_required
from django.shortcuts import render, redirect
from django.core.exceptions import PermissionDenied
from django.template.loader import render_to_string
from django.views.decorators.csrf import csrf_protect

from core.projectdb import ProjectDB   # <-- change to your real import
from core.models import UserSettings,SPSRevision
from django.http import FileResponse, JsonResponse
from django.views.decorators.http import require_POST
import re
import plotly.io as pio
from utils.decorators import log_action
from .mfa.mfa_db import MFADB
from .source_data import SourceData   # adjust path
from .source_map_graph import SourceMapGraphics
from source.sps_bathymetry_gdal_graphics import SPSBathymetryGDALGraphics
def _generate_source_bathymetry_map(
    *,
    g,
    output_dir: Path,
    fire_code: str,
    cell_size: float,
    shape_filename: str | None,
    algorithm: str,
    colorscale: str,
    vertical_exaggeration: float,
    export_tif: bool,
    export_html: bool,
    export_png: bool,
    depth_field: str = "WaterDepth",
    map_title: str = "Bathymetry 3D Surface",
    file_prefix: str = "sps_bathy",
) -> dict:
    raw_dem = output_dir / f"{file_prefix}_dem_{fire_code}_{cell_size:g}m.tif"
    clipped_dem = output_dir / f"{file_prefix}_dem_{fire_code}_{cell_size:g}m_clipped.tif"
    hillshade_tif = output_dir / f"{file_prefix}_hillshade_{fire_code}_{cell_size:g}m.tif"
    hillshade_png = output_dir / f"{file_prefix}_hillshade_{fire_code}_{cell_size:g}m.png"
    surface_html = output_dir / f"{file_prefix}_3d_{fire_code}_{cell_size:g}m.html"

    stats = g.make_dem_geotiff_from_sps(
        output_tif=str(raw_dem),
        fire_code=fire_code,
        depth_field=depth_field,
        cell_size=cell_size,
        algorithm=algorithm,
    )

    dem_for_products = str(raw_dem)

    if shape_filename:
        dem_for_products = g.clip_raster_by_shape(
            input_tif=str(raw_dem),
            output_tif=str(clipped_dem),
            shape_filename=shape_filename,
        )

    if export_png:
        g.make_hillshade_from_dem(
            dem_tif=dem_for_products,
            output_tif=str(hillshade_tif),
            output_png=str(hillshade_png),
        )

    html_path = str(surface_html) if export_html else None

    fig = g.make_3d_surface_from_dem(
        dem_tif=dem_for_products,
        save_html=html_path,
        colorscale=colorscale,
        vertical_exaggeration=vertical_exaggeration,
        max_grid_size=500,
        is_show=False,
    )

    fig.update_layout(
        title=f"{map_title} | {depth_field} | FireCode={fire_code} | cell={cell_size:g}m"
    )

    return {
        "map_title": map_title,
        "plotly_json": pio.to_json(fig),
        "html_path": html_path,
        "tif_path": dem_for_products if export_tif else None,
        "png_path": str(hillshade_png) if export_png else None,
        "stats": {
            **stats,
            "depth_field": depth_field,
            "dem_for_products": dem_for_products,
            "shape_filename": shape_filename,
        },
    }
def _generate_source_density_map(
        *,
        g,
        output_dir,
        fire_code,
        search_radius=1127.0,
        cells_per_radius=1,
        density_type="gaussian",
        area_units="sq_km",
        shape_filename=None,
        colorscale="Turbo",
        vertical_exaggeration=3.0,
        export_tif=True,
        export_html=True,
):
    import plotly.io as pio

    search_radius = float(search_radius or 1127.0)
    cells_per_radius = int(cells_per_radius or 1)

    if cells_per_radius < 1:
        cells_per_radius = 1

    density_cell_size = search_radius / cells_per_radius

    safe_fire_code = str(fire_code).replace("/", "_").replace("\\", "_")
    safe_density_type = str(density_type).replace("/", "_").replace("\\", "_")
    safe_area_units = str(area_units).replace("/", "_").replace("\\", "_")

    file_prefix = (
        f"sps_density_{safe_fire_code}_"
        f"{safe_density_type}_"
        f"{safe_area_units}_"
        f"r{int(search_radius)}_"
        f"cpr{int(cells_per_radius)}"
    )

    tif_path = output_dir / f"{file_prefix}.tif"
    html_path = output_dir / f"{file_prefix}_3d.html"

    stats = g.make_sp_density_grid(
        output_tif=str(tif_path),
        fire_code=fire_code,
        cell_size=density_cell_size,
        search_radius=search_radius,
        cells_per_radius=cells_per_radius,
        density_type=density_type,
        area_units=area_units,
        shape_filename=shape_filename,
    )

    raster_for_plot = stats.get("clipped_density_tif") or stats["density_tif"]

    fig = g.make_3d_density_surface_from_raster(
        density_tif=raster_for_plot,
        save_html=str(html_path) if export_html else None,
        colorscale=colorscale,
        vertical_exaggeration=vertical_exaggeration,
        density_units=stats.get("density_units", "SP count / cell"),
        is_show=False,
    )

    return {
        "map_title": (
            f"SP Density 3D Surface | "
            f"{stats.get('density_units', 'SP count / cell')} | "
            f"{density_type} | "
            f"R={search_radius:g}m | "
            f"CPR={cells_per_radius}"
        ),
        "plotly_json": pio.to_json(fig),
        "tif_path": str(tif_path) if export_tif else None,
        "html_path": str(html_path) if export_html else None,
        "png_path": None,
        "stats": stats,
    }
@login_required
@log_action("open source home", object_type="SOU")
def source_home(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return redirect("projects")

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    pdb = ProjectDB(project.db_path)
    sd = SourceData(project.db_path)
    # BEGIN SOURCE WORKSPACE TOTALS
    from .workspace_totals import read_workspace_totals
    if request.method == "GET" and request.GET.get("workspace_totals") == "1":
        workspace_summary = sd.read_vessel_purpose_summary()
        workspace_response = JsonResponse({
            "ok": True,
            "totals": read_workspace_totals(project.db_path, workspace_summary["totals"]),
            "project_summary": render_to_string(
                "source/partials/vessel_purpose_summary.html",
                {"rows": workspace_summary["rows"], "totals": workspace_summary["totals"]},
                request=request,
            ),
        })
        workspace_response["Cache-Control"] = "no-store"
        return workspace_response
    # END SOURCE WORKSPACE TOTALS
    schema_result = sd.ensure_source_runtime_schema()
    mdb = MFADB(project.db_path)
    # ensure MFA schema exists
    mdb.ensure_tables()
    # render MFA files table
    mfa_files_table_body = mdb.render_mfa_files_table_body("source/partials/mfa_files_table_body.html",request)
    print(schema_result)
    #sd.ensure_stfiles_schema()
    #sd.ensure_shot_table_schema()
    sd.create_shot_table_indexes()
    #sd.ensure_shot_linesummary_table()



    gun_qc = pdb.get_gun_qc()
    min_depth_limit = gun_qc.depth - gun_qc.depth_tolerance
    max_depth_limit = gun_qc.depth + gun_qc.depth_tolerance

    shot_table_rows = sd.list_shot_table_summary()
    st_summary = render_to_string("source/partials/shot_table_tbody.html", {"rows": shot_table_rows})

    sps_table_rows = sd.list_sps_files_summary()
    sps_summary = render_to_string(
        "source/partials/sps_table_tbody.html",
        {
            "rows": sps_table_rows,
            "min_depth_limit": min_depth_limit,
            "max_depth_limit": max_depth_limit,
            "gun_qc": gun_qc,
        }
    )

    res = sd.read_vessel_purpose_summary()
    project_summary = render_to_string(
        "source/partials/vessel_purpose_summary.html",
        {"rows": res["rows"], "totals": res["totals"]},
        request=request
    )

    data = sd.get_shot_line_summary()
    shot_line_summary = render_to_string(
        "source/partials/_shot_line_summary_tbody.html",
        {"rows": data["rows"]},
        request=request,
    )
    shot_line_summary_count = len(data["rows"])
    fleet = pdb.list_project_fleet()

    fleet_vessels = []
    for v in fleet:
        vtype = str(v.get("vessel_type") or "").strip().lower()
        is_active = int(v.get("is_active") or 0)
        if is_active == 1 and vtype == "source":
            fleet_vessels.append(v)

    years = list(range(date.today().year, 1999, -1))
    tiers = list(range(1, 11))
    sps_revisions = SPSRevision.objects.all()
    shot_filter_options = sd.get_shot_summary_filter_options()
    st_file_name = sd.get_latest_stfile_name()
    return render(
        request,
        "source/source_home.html",
        {
            "fleet_vessels": fleet_vessels,
            "years": years,
            "tiers": tiers,
            "sps_revisions": sps_revisions,
            "st_summary": st_summary,
            "sps_summary": sps_summary,
            "gun_qc": gun_qc,
            "project_summary": project_summary,
            "source_workspace_totals": read_workspace_totals(project.db_path, res["totals"]),
            "project": project,
            "source_project_totals": res["totals"],
            "shot_line_summary": shot_line_summary,
            "shot_filter_options": shot_filter_options,
            "shot_line_summary_count": shot_line_summary_count,
            "st_file_name": st_file_name,
            "mfa_files_table_body":mfa_files_table_body,
        },
    )
@login_required
@require_POST
@log_action("upload source files", object_type="SOU_UPL")
def source_upload_files(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)

    if not project.can_edit(request.user):
        return JsonResponse({"ok": False, "error": "Permission denied."}, status=403)

    file_type = (request.POST.get("file_type") or "").strip().upper()
    files = request.FILES.getlist("files")
    if not files:
        return JsonResponse({"ok": False, "error": "No files selected."}, status=400)

    # MFA uploads share the main Source upload modal and retain the original
    # MFA importer's replacement, filename parsing and sail-line linkage.
    if file_type in ("MFA", "MFA_ZIP"):
        from .mfa_upload_service import import_mfa_uploads
        mfa_db = MFADB(project.db_path)
        result = import_mfa_uploads(mfa_db, files, zipped=file_type == "MFA_ZIP")
        if result["imported_count"]:
            return JsonResponse({
                "ok": True, "file_type": file_type, **result,
                "target_tbody": "mfa-files-tbody",
                "tbody_html": mfa_db.render_mfa_files_table_body(
                    "source/partials/mfa_files_table_body.html", request
                ),
            })
        errors = "; ".join(f"{item['file_name']}: {item['error']}" for item in result["failed"])
        return JsonResponse({"ok": False, "error": errors or "No MFA files imported.", **result}, status=400)

    sd = SourceData(project.db_path)
    pdb = ProjectDB(project.db_path)

    sps_revision = None
    tier = 1
    year = None
    src_id = None

    detect_by_seq = str(request.POST.get("detect_vessel_by_seq") or "").strip().lower() in ("1", "true", "on", "yes")
    auto_year_by_jday = str(request.POST.get("auto_year_by_jday") or "").strip().lower() in ("1", "true", "on", "yes")

    if file_type == "SPS":
        source_vessel_id = (request.POST.get("source_vessel_id") or "").strip()
        sps_revision_id = (request.POST.get("sps_revision_id") or "").strip()
        tier_raw = (request.POST.get("tier") or "").strip()
        year_raw = (request.POST.get("year") or "").strip()

        if (not detect_by_seq) and (not source_vessel_id):
            return JsonResponse({"ok": False, "error": "Missing Source Vessel."}, status=400)
        if not sps_revision_id:
            return JsonResponse({"ok": False, "error": "Missing SPS Revision."}, status=400)
        if not tier_raw:
            return JsonResponse({"ok": False, "error": "Missing TIER."}, status=400)
        if (not auto_year_by_jday) and (not year_raw):
            return JsonResponse({"ok": False, "error": "Missing Year."}, status=400)

        try:
            sps_revision = SPSRevision.objects.get(id=int(sps_revision_id))
        except Exception:
            return JsonResponse({"ok": False, "error": "Invalid SPS Revision."}, status=400)

        try:
            tier = int(tier_raw)
        except Exception:
            return JsonResponse({"ok": False, "error": "Invalid TIER."}, status=400)

        if tier < 1 or tier > 10:
            return JsonResponse({"ok": False, "error": "TIER must be 1..10."}, status=400)

        if not auto_year_by_jday:
            try:
                year = int(year_raw)
            except Exception:
                return JsonResponse({"ok": False, "error": "Invalid Year."}, status=400)

        if not detect_by_seq:
            fleet = pdb.list_project_fleet()
            try:
                src_id = int(source_vessel_id)
            except Exception:
                return JsonResponse({"ok": False, "error": "Invalid Source Vessel id."}, status=400)

            vessel_row = next((v for v in fleet if int(v.get("id") or 0) == src_id), None)
            if not vessel_row:
                return JsonResponse({"ok": False, "error": "Source Vessel not found in project fleet."}, status=400)

    try:
        total_inserted = 0
        file_results = []
        target_tbody = None
        tbody_html = None
        extras = {}

        if file_type == "SHOT":
            total_duplicates = 0
            total_metadata_repaired = 0
            total_unparsed_nav = 0
            changed_lines = set()
            deleted_lines = set()
            tracked_lines = 0
            total_skipped_deleted = 0
            total_restored_deleted = 0
            total_replaced_lines = 0
            total_replaced_shots = 0
            total_smart_new_lines = 0
            total_smart_unchanged_lines = 0
            total_smart_unchanged_shots = 0
            total_smart_baseline_rows = 0
            smart_seen_codes = set()
            smart_refresh_lines = set()
            smart_mode = str(request.POST.get("shot_smart_import") or "").strip().lower() in (
                "1", "true", "on", "yes")

            use_tail_import = str(request.POST.get("shot_use_tail_import") or "").strip().lower() in (
            "1", "true", "on", "yes")
            track_line_bytes = str(request.POST.get("shot_track_line_bytes") or "").strip().lower() in (
            "1", "true", "on", "yes")
            delete_missing_lines = str(request.POST.get("shot_delete_missing_lines") or "").strip().lower() in (
            "1", "true", "on", "yes")
            restore_deleted_lines = str(request.POST.get("shot_restore_deleted_lines") or "").strip().lower() in (
            "1", "true", "on", "yes")

            replace_existing_lines = str(request.POST.get("shot_replace_existing_lines") or "").strip().lower() in (
            "1", "true", "on", "yes")
            if smart_mode:
                replace_existing_lines = False
                use_tail_import = False
                delete_missing_lines = False
            elif replace_existing_lines:
                use_tail_import = False
                delete_missing_lines = False

            with sd.get_conn() as conn:
                sd.ensure_stfiles_schema(conn=conn)
                sd.ensure_shot_table_schema(conn=conn)
                sd.ensure_shot_linesummary_table(conn=conn)
                sd.create_shot_table_indexes(conn=conn, drop_duplicates=False)

                if not getattr(sd, "seq_ranges", None):
                    sd.load_sequence_mapping(conn=conn)

                conn.execute("BEGIN IMMEDIATE;")

                for f in files:
                    if smart_mode:
                        from .shot_smart_import import load_shot_table_smart
                        res = load_shot_table_smart(
                            sd, f, conn=conn, track_line_bytes=track_line_bytes,
                            restore_deleted_lines=restore_deleted_lines,
                            seen_codes=smart_seen_codes, debug=True,
                        )
                        total_smart_new_lines += int(res.get("new_lines") or 0)
                        total_smart_unchanged_lines += int(res.get("unchanged_lines") or 0)
                        total_smart_unchanged_shots += int(res.get("unchanged_shots") or 0)
                        total_smart_baseline_rows += int(res.get("baseline_rows") or 0)
                        smart_refresh_lines.update(res.get("refresh_lines") or [])
                    else:
                        res = sd.load_shot_table_h26_incremental(
                            f,
                            conn=conn,
                            chunk_size=100000,
                            use_tail_import=use_tail_import,
                            track_line_bytes=track_line_bytes,
                            delete_missing_lines=delete_missing_lines,
                            restore_deleted_lines=restore_deleted_lines,
                            replace_existing_lines=replace_existing_lines,
                            debug=True,
                        )

                    inserted_this = int(res.get("inserted") or 0)
                    duplicates_this = int(res.get("duplicates") or 0)
                    repaired_this = int(res.get("metadata_repaired") or 0)
                    unparsed_this = int(res.get("unparsed_nav_rows") or 0)
                    skipped_deleted_this = int(res.get("skipped_deleted") or 0)
                    restored_deleted_this = int(res.get("restored_deleted") or 0)
                    lines_this = res.get("changed_lines") or []
                    deleted_this = res.get("deleted_lines") or []
                    replaced_lines_this = int(res.get("replaced_lines") or 0)
                    replaced_shots_this = int(res.get("replaced_shots") or 0)

                    if replace_existing_lines:
                        overlap = changed_lines.intersection(lines_this)
                        if overlap:
                            examples = ", ".join(sorted(overlap)[:5])
                            raise ValueError(
                                "Replacement cancelled: the same sail line occurs in more than one "
                                f"selected file ({examples}). Upload one complete file per sail line."
                            )

                    total_replaced_lines += replaced_lines_this
                    total_replaced_shots += replaced_shots_this
                    total_inserted += inserted_this
                    total_duplicates += duplicates_this
                    total_metadata_repaired += repaired_this
                    total_unparsed_nav += unparsed_this
                    total_skipped_deleted += skipped_deleted_this
                    total_restored_deleted += restored_deleted_this
                    tracked_lines += int(res.get("tracked_lines") or 0)
                    changed_lines.update(lines_this)
                    deleted_lines.update(deleted_this)

                    file_results.append({
                        "name": f.name,
                        "stfile_id": int(res.get("stfile_id") or 0),
                        "import_mode": res.get("import_mode"),
                        "start_byte": int(res.get("start_byte") or 0),
                        "end_byte": int(res.get("end_byte") or 0),
                        "inserted": inserted_this,
                        "duplicates": duplicates_this,
                        "metadata_repaired": repaired_this,
                        "unparsed_nav_rows": unparsed_this,
                        "skipped_deleted": skipped_deleted_this,
                        "restored_deleted": restored_deleted_this,
                        "replaced_lines": replaced_lines_this,
                        "replaced_shots": replaced_shots_this,
                        "new_lines": int(res.get("new_lines") or 0),
                        "unchanged_lines": int(res.get("unchanged_lines") or 0),
                        "unchanged_shots": int(res.get("unchanged_shots") or 0),
                        "changed_lines": len(lines_this),
                        "deleted_lines": len(deleted_this),
                        "tracked_lines": int(res.get("tracked_lines") or 0),
                    })

                affected_lines = sorted(changed_lines | deleted_lines | smart_refresh_lines)
                # Chunking avoids SQLite parameter limits on very large surveys.
                if smart_mode:
                    if affected_lines:
                        conn.execute("CREATE INDEX IF NOT EXISTS idx_swl_sps_line_seq ON SPSolution(Line, Seq)")
                    for i in range(0, len(affected_lines), 300):
                        sd.refresh_shot_linesummary_lines(affected_lines[i:i+300], conn=conn)
                elif affected_lines:
                    sd.refresh_shot_linesummary_lines(affected_lines, conn=conn)

            shot_line_data = sd.get_shot_line_summary()
            latest_st_file_name = sd.get_latest_stfile_name()
            tbody_html = render_to_string(
                "source/partials/_shot_line_summary_tbody.html",
                {"rows": shot_line_data["rows"]},
                request=request,
            )
            target_tbody = "shot-summary-tbody"

            extras = {
                "duplicates": int(total_duplicates),
                "metadata_repaired": total_metadata_repaired,
                "unparsed_nav_rows": total_unparsed_nav,
                "changed_lines": len(changed_lines),
                "deleted_lines": len(deleted_lines),
                "tracked_lines": int(tracked_lines),
                "skipped_deleted": int(total_skipped_deleted),
                "restored_deleted": int(total_restored_deleted),
                "replaced_lines": total_replaced_lines,
                "replaced_shots": total_replaced_shots,
                "replace_existing_lines": bool(replace_existing_lines),
                "smart_import": smart_mode,
                "smart_new_lines": total_smart_new_lines,
                "smart_unchanged_lines": total_smart_unchanged_lines,
                "smart_unchanged_shots": total_smart_unchanged_shots,
                "smart_baseline_rows": total_smart_baseline_rows,
                "use_tail_import": bool(use_tail_import),
                "track_line_bytes": bool(track_line_bytes),
                "delete_missing_lines": bool(delete_missing_lines),
                "restore_deleted_lines": bool(restore_deleted_lines),
                "st_file_name": latest_st_file_name,
            }

        elif file_type == "SPS":
            for f in files:
                res = sd.load_source_sps_uploaded_file_fast(
                    f,
                    sps_revision=sps_revision,
                    geometry=pdb.get_geometry(),
                    vessel_fk=(None if detect_by_seq else src_id),
                    tier=tier,
                    line_bearing=0.0,
                    default=0,
                    year=year,
                    batch_size=50000,
                    detect_vessel_by_seq=detect_by_seq,
                    auto_year_by_jday=auto_year_by_jday,
                )

                sd.update_slsolution_from_spsolution_timebased(file_fk=res["file_fk"])
                sd.update_seq_maxspi(
                    production_code=pdb.get_geometry().production_code,
                    seq=res["seq"],
                )
                sd.update_slsolution_from_preplot_timebased(file_fk=res["file_fk"])

                total_inserted += int(res.get("points") or 0)
                file_results.append({"name": f.name, **res})

            with sd.get_conn() as conn:
                sd.ensure_shot_linesummary_table(conn=conn)
                sd.create_shot_line_summary_table(conn=conn)

            gun_qc = pdb.get_gun_qc()
            min_depth_limit = None
            max_depth_limit = None
            if gun_qc and getattr(gun_qc, "depth", None) is not None and getattr(gun_qc, "depth_tolerance", None) is not None:
                min_depth_limit = gun_qc.depth - gun_qc.depth_tolerance
                max_depth_limit = gun_qc.depth + gun_qc.depth_tolerance

            sps_table_rows = sd.list_sps_files_summary()
            tbody_html = render_to_string(
                "source/partials/sps_table_tbody.html",
                {
                    "rows": sps_table_rows,
                    "gun_qc": gun_qc,
                    "min_depth_limit": min_depth_limit,
                    "max_depth_limit": max_depth_limit,
                },
                request=request,
            )
            target_tbody = "sps-table-tbody"

            extras = {
                "gun_qc": {
                    "depth": getattr(gun_qc, "depth", None) if gun_qc else None,
                    "depth_tolerance": getattr(gun_qc, "depth_tolerance", None) if gun_qc else None,
                },
                "min_depth_limit": min_depth_limit,
                "max_depth_limit": max_depth_limit,
            }

        else:
            return JsonResponse({"ok": False, "error": "Unsupported file type."}, status=400)

        out = {
            "ok": True,
            "file_type": file_type,
            "files": file_results,
            "rows_inserted": int(total_inserted),
            "target_tbody": target_tbody,
            "tbody_html": tbody_html,
        }
        out.update(extras)

        return JsonResponse(out)

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)

@login_required
@require_POST
@log_action("delete sps", object_type="SOU_DEL")
def sps_delete_selected(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        # No active project → go to project list
        return redirect("projects")

    if not project.can_edit(request.user):
        raise PermissionDenied("You are not a member of this project.")

    pdb = ProjectDB(project.db_path)
    sd = SourceData(project.db_path)
    try:
        payload = json.loads(request.body or "{}")
        payload = json.loads(request.body or "{}")
        ids = payload.get("ids", [])
        if not ids:
            return JsonResponse({"ok": False, "error": "No rows selected"}, status=400)
        # convert to int
        try:
            ids = [int(i) for i in ids]
            del_count = sd.delete_sps_by_ids(ids)
            rows = sd.list_sps_files_summary()
            sps_summary = render_to_string("source/partials/sps_table_tbody.html",{"rows": rows})
            return JsonResponse({"ok": True,"sps_summary": sps_summary})

        except ValueError as e:
            return JsonResponse({"ok": False, "error": f"Invalid IDs {e}"}, status=400)


    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=400)

@login_required
@log_action("upload QC map", object_type="SOU")
def source_qc_progress_map_json(request):
    # build your SourceData / whatever class you use
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        # No active project → go to project list
        return redirect("projects")

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")
    pdb = ProjectDB(project.db_path)
    smd = SourceMapGraphics(project.db_path)  # adapt to your project
    item = smd.build_source_progress_map(
        production_only=True,
        use_tiles=True,          # or False
        is_show=False,
        json_return=True,
        show_shapes=True,
        show_layers=True,
        default_epsg=pdb.get_main().epsg,  # adapt
        max_csv_labels=5,
    )
    return JsonResponse(item)
@login_required
@log_action("upload source chart", object_type="SOU")
def source_qc_sunburst_json(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return redirect("projects")
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    # optional theme from querystring: ?theme=dark|light
    theme = (request.GET.get("theme") or "light").strip().lower()
    if theme not in ("light", "dark"):
        theme = "light"

    smd = SourceMapGraphics(project.db_path)

    item = smd.build_source_sunburst(
        is_show=False,
        json_return=True,
        theme=theme,      # <-- you added this earlier
        drop_zeros=True,
        title="Source — Vessel → Purpose → Shot totals",
    )
    # Compute the expensive preplot comparison only when Statistics opens.
    import sqlite3
    from .source_radial_summary import add_radial_maxima
    summary = SourceData(project.db_path).read_vessel_purpose_summary()
    try:
        add_radial_maxima(project.db_path, summary)
        radial_note = "Max radial offset: all valid matched SPS points; unmatched/ambiguous or invalid coordinates excluded. — = no matched points."
    except (sqlite3.Error, ValueError, KeyError, TypeError):
        radial_note = "Radial offsets unavailable; check the SPS/preplot database and schema."
    item["project_summary"] = render_to_string(
        "source/partials/vessel_purpose_summary.html",
        {"rows": summary["rows"], "totals": summary["totals"], "radial_note": radial_note},
        request=request,
    )
    return JsonResponse(item)
@login_required
@log_action("upload source dbd graph", object_type="SOU")
def source_daybyday_production_json(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"error": "No active project selected."}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    production_code = request.GET.get("production_code", "K")
    non_production_code = request.GET.get("non_production_code", "")
    kill_code = request.GET.get("kill_code", "X")
    include_other = request.GET.get("include_other", "0") in ("1", "true", "True", "yes")
    max_days = request.GET.get("max_days")

    try:
        max_days = int(max_days) if max_days not in (None, "", "null") else None
    except ValueError:
        max_days = None

    smd = SourceMapGraphics(project.db_path)
    pdb = ProjectDB(project.db_path)
    item = smd.build_daybyday_source_production(
        production_code=pdb.get_geometry().production_code,
        non_production_code=pdb.get_geometry().non_production_code,
        kill_code=pdb.get_geometry().kill_code,
        is_show=False,
        include_other=False,
        json_return=True,
        title="Day-by-Day Source Production",
    )

    return JsonResponse(item)
@log_action("convert to int", object_type="AUX_MATH")
def _to_int_or_none(v):
    try:
        v = str(v or "").strip()
        return int(v) if v != "" else None
    except Exception:
        return None

@log_action("convert to float", object_type="AUX_MATH")
def _to_float_or_none(v):
    try:
        s = str(v).strip()
        if s == "":
            return None
        return float(s)
    except Exception:
        return None


def _norm_str(v):
    return str(v or "").strip()


def _row_text_for_search(row):
    parts = []
    for val in row.values():
        if val is None:
            continue
        parts.append(str(val))
    return " ".join(parts).lower()


@login_required
@log_action("get sps data", object_type="SOU")
def source_sps_table_data(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    pdb = ProjectDB(project.db_path)
    sd = SourceData(project.db_path)

    gun_qc = pdb.get_gun_qc()
    min_depth_limit = None
    max_depth_limit = None
    if gun_qc:
        min_depth_limit = gun_qc.depth - gun_qc.depth_tolerance
        max_depth_limit = gun_qc.depth + gun_qc.depth_tolerance

    sps_table_rows = sd.list_sps_files_summary(
        search=request.GET.get("search", ""),
        vessel_fk=_to_int_or_none(request.GET.get("vessel")),
        purpose=request.GET.get("purpose", ""),
        sailline=request.GET.get("sailline", ""),
        attempt=request.GET.get("attempt", ""),
        line_from=_to_int_or_none(request.GET.get("line_from")),
        line_to=_to_int_or_none(request.GET.get("line_to")),
        seq_from=_to_int_or_none(request.GET.get("seq_from")),
        seq_to=_to_int_or_none(request.GET.get("seq_to")),
        wd=request.GET.get("wd", ""),
        gd=request.GET.get("gd", ""),
        min_depth_limit=min_depth_limit,
        max_depth_limit=max_depth_limit,
        sort_by=request.GET.get("sort_by", "seq"),
        sort_dir=request.GET.get("sort_dir", "asc"),
    )

    sps_summary = render_to_string(
        "source/partials/sps_table_tbody.html",
        {
            "rows": sps_table_rows,
            "min_depth_limit": min_depth_limit,
            "max_depth_limit": max_depth_limit,
            "gun_qc": gun_qc,
        },
        request=request,
    )

    return JsonResponse({
        "ok": True,
        "count": len(sps_table_rows),
        "sps_summary": sps_summary,
    })

@login_required
@log_action("source_sp_solution_vs_preplot", object_type="SOU")
def source_sp_solution_vs_preplot_json(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        line = int(request.GET.get("line"))
    except (ValueError, TypeError):
        return JsonResponse({"ok": False, "error": "Invalid or missing line."}, status=400)

    plot = request.GET.get("plot", "all")
    if plot not in ("all", "depth", "map", "offsets", "offsets_en", "offsets_ilxl", "timing", "info", "statistics"):
        return JsonResponse({"ok": False, "error": "Unknown plot type."}, status=400)

    if plot in ("depth", "offsets", "offsets_en", "offsets_ilxl", "timing", "info", "statistics"):
        from .line_qc_plots import ShotScope, depth_plot, offsets_plot, timing_plot
        from .line_qc_details import shot_table, line_statistics
        try:
            scope = ShotScope.from_query(line, request.GET)
        except ValueError as e:
            return JsonResponse({"ok": False, "error": str(e)}, status=400)
        try:
            dark = request.GET.get("theme") == "dark"
            pdb = ProjectDB(project.db_path)
            if plot == "info":
                details, summary = shot_table(project.db_path, scope, request.GET, dark=dark)
                return JsonResponse({"ok": True, "line": line, "details": details, "summary": summary})
            if plot == "statistics":
                details, summary = line_statistics(project.db_path, scope, pdb.get_geometry(),
                    pdb.get_gun_qc(), dark=dark, apply_tide=request.GET.get("apply_tide", "1") == "1")
                return JsonResponse({"ok": True, "line": line, "details": details, "summary": summary})
            if plot == "timing":
                item, summary = timing_plot(project.db_path, scope, dark=dark)
            elif plot == "depth":
                gun_qc = pdb.get_gun_qc()
                item, summary = depth_plot(project.db_path, scope, gun_qc, dark=dark,
                    apply_tide=request.GET.get("apply_tide", "1") == "1")
            else:
                from math import isfinite
                heading = float(pdb.get_geometry().sl_heading)
                if not isfinite(heading):
                    return JsonResponse({"ok": False, "error": "Invalid SL heading in project geometry."}, status=400)
                group = {"offsets_en": "horizontal", "offsets_ilxl": "inline"}.get(plot, "all")
                item, summary = offsets_plot(project.db_path, scope, pdb.get_gun_qc(), heading,
                                             group=group, dark=dark)
            return JsonResponse({"ok": True, "line": line, "item": item, "summary": summary})
        except Exception as e:
            return JsonResponse({"ok": False, "error": str(e)}, status=500)

    # Preserve the original map and legacy combined response for existing callers.
    try:
        label_every = max(1, min(20, int(request.GET.get("label_every", 10))))
    except (TypeError, ValueError):
        label_every = 10
    try:
        point_size = max(2, int(request.GET.get("point_size", 7)))
    except (TypeError, ValueError):
        point_size = 7

    try:
        sm = SourceMapGraphics(project.db_path)
        map_item = sm.build_sp_solution_vs_preplot(
            line=line, is_show=False, json_return=True,
            label_every=label_every, point_size=point_size, dark=request.GET.get("theme") == "dark",
        )
        if plot == "map":
            return JsonResponse({"ok": True, "line": line, "item": map_item})
        pdb = ProjectDB(project.db_path)
        gun_qc = pdb.get_gun_qc()
        depth_result = sm.graph_sps_depths_stacked(
            sail_line=line, nominal_gun_depth=getattr(gun_qc, "depth", None),
            gun_depth_tolerance=getattr(gun_qc, "depth_tolerance", None),
            is_show=False, json_return=True, save_to_file=False, dark=request.GET.get("theme") == "dark",
        )
        depth_error = depth_result.get("error") if isinstance(depth_result, dict) else None
        return JsonResponse({"ok": True, "line": line, "item": map_item,
            "depth_item": None if depth_error else depth_result, "depth_error": depth_error})
    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)


def shot_line_summary_table(request):
    return None
@login_required
@log_action("click on st sailline", object_type="SOU")
@login_required
@log_action("click on st sailline", object_type="SOU")
def source_sps_shot_compare_tbody(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)

    if not project.can_view(request.user):
        return JsonResponse({"ok": False, "error": "Permission denied."}, status=403)

    line_code = (request.GET.get("line_code") or "").strip()
    mismatches_only = request.GET.get("mismatches_only") == "1"

    rows = []
    if line_code:
        sd = SourceData(project.db_path)
        rows = sd.get_sps_shot_compare_by_sailline(
            sailline=line_code,
            mismatches_only=mismatches_only,
        )

    tbody_html = render_to_string(
        "source/partials/sps_shot_compare_tbody.html",
        {
            "rows": rows,
        },
        request=request,
    )

    return JsonResponse({
        "ok": True,
        "tbody_html": tbody_html,
        "line_code": line_code,
        "row_count": len(rows),
        "mismatches_only": mismatches_only,
    })

@login_required
@require_POST
@log_action("delete sailline from ST", object_type="SOU")
def shot_delete_selected_lines(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return redirect("projects")

    if not project.can_edit(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        payload = json.loads(request.body.decode("utf-8"))
        nav_line_codes = payload.get("nav_line_codes", [])

        if not isinstance(nav_line_codes, list):
            return JsonResponse({
                "success": False,
                "error": "nav_line_codes must be a list."
            }, status=400)

        nav_line_codes = [str(x).strip() for x in nav_line_codes if str(x).strip()]
        nav_line_codes = list(dict.fromkeys(nav_line_codes))

        if not nav_line_codes:
            return JsonResponse({
                "success": False,
                "error": "No lines selected."
            }, status=400)

        sd = SourceData(project.db_path)

        result = sd.delete_lines(
            nav_line_codes,
            deleted_by=getattr(request.user, "username", None),
        )

        return JsonResponse({
            "success": True,
            "deleted_lines": result.get("deleted_lines", 0),
            "deleted_shots": result.get("deleted_shot_rows", 0),
            "deleted_summary_rows": result.get("deleted_summary_rows", 0),
            "marked_deleted_lines": result.get("marked_deleted_lines", 0),
            "lines": result.get("lines", []),
        })

    except Exception as exc:
        return JsonResponse({
            "success": False,
            "error": str(exc)
        }, status=500)
@login_required
@require_POST
@log_action("recalc saillines from ST", object_type="SOU")
def recalc_selected_lines(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({
            "success": False,
            "error": "No active project."
        }, status=400)

    if not project.can_edit(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        payload = json.loads(request.body.decode("utf-8"))
        nav_line_codes = payload.get("nav_line_codes", [])

        if not isinstance(nav_line_codes, list):
            return JsonResponse({
                "success": False,
                "error": "nav_line_codes must be a list."
            }, status=400)

        nav_line_codes = [str(x).strip() for x in nav_line_codes if str(x).strip()]
        nav_line_codes = list(dict.fromkeys(nav_line_codes))

        if not nav_line_codes:
            return JsonResponse({
                "success": False,
                "error": "No lines selected."
            }, status=400)

        sd = SourceData(project.db_path)

        with sd.get_conn() as conn:
            sd.ensure_shot_table_schema(conn=conn)
            sd.ensure_shot_linesummary_table(conn=conn)
            sd.create_shot_table_indexes(conn=conn, drop_duplicates=False)
            sd.refresh_shot_linesummary_lines(nav_line_codes, conn=conn)

        shot_line_data = sd.get_shot_line_summary()
        tbody_html = render_to_string(
            "source/partials/_shot_line_summary_tbody.html",
            {"rows": shot_line_data["rows"]},
            request=request,
        )

        return JsonResponse({
            "success": True,
            "recalculated_lines": len(nav_line_codes),
            "lines": nav_line_codes,
            "target_tbody": "shot-summary-tbody",
            "tbody_html": tbody_html,
        })

    except Exception as exc:
        return JsonResponse({
            "success": False,
            "error": str(exc)
        }, status=500)
@login_required
@log_action("filter shot line summary", object_type="SOU")
def source_shot_line_summary_tbody(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)

    if not project.can_view(request.user):
        return JsonResponse({"ok": False, "error": "Permission denied."}, status=403)

    sd = SourceData(project.db_path)

    # 🔥 reuse your style
    rows = sd.get_shot_line_summary_filtered(
        nav_line_code=request.GET.get("nav_line_code"),
        nav_line=_to_int_or_none(request.GET.get("nav_line")),
        attempt=request.GET.get("attempt"),
        seq_from=_to_int_or_none(request.GET.get("seq_from")),
        seq_to=_to_int_or_none(request.GET.get("seq_to")),
        purpose_id=_to_int_or_none(request.GET.get("purpose_id")),
        vessel_id=_to_int_or_none(request.GET.get("vessel_id")),
        is_in_sl=_to_int_or_none(request.GET.get("is_in_sl")),
        qc_all_match=_to_int_or_none(request.GET.get("qc_all_match")),
        qc_any_match=_to_int_or_none(request.GET.get("qc_any_match")),
        diffsum=request.GET.get("diffsum"),
        limit=5000,
    )

    tbody_html = render_to_string(
        "source/partials/_shot_line_summary_tbody.html",
        {"rows": rows},
        request=request,
    )

    return JsonResponse({
        "ok": True,
        "tbody_html": tbody_html,
        "count": len(rows),
    })
@login_required
@log_action("generate options for bathy/density map", object_type="SOU")
def source_bathy_map_options(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    g = SPSBathymetryGDALGraphics(project.db_path)

    with g._connect() as conn:
        shapes = conn.execute("""
            SELECT FileName, FullName
            FROM project_shapes
            WHERE FileCheck = 1
            ORDER BY FileName;
        """).fetchall()

        fire_codes = conn.execute("""
            SELECT FireCode, COUNT(*) AS n
            FROM SPSolution
            WHERE FireCode IS NOT NULL
              AND FireCode != ''
            GROUP BY FireCode
            ORDER BY FireCode;
        """).fetchall()

    return JsonResponse({
        "ok": True,
        "shapes": [
            {
                "filename": row["FileName"],
                "fullname": row["FullName"],
            }
            for row in shapes
        ],
        "fire_codes": [
            {
                "fire_code": row["FireCode"],
                "count": row["n"],
            }
            for row in fire_codes
        ],
    })
@login_required
@require_POST
@log_action("generate source SP density grid", object_type="SOURCE")
def source_generate_sp_density_grid(request):
    """
    Generate SP density GeoTIFF and Plotly 3D HTML from SPSolution.

    Supports:
    - raw count density
    - Gaussian smoothed density
    - search radius / cells per radius
    - area units conversion
    - optional clipping by project shape
    """
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project selected."}, status=400)

    if not project.can_view(request.user):
        return JsonResponse({"ok": False, "error": "Permission denied."}, status=403)

    try:
        fire_code = request.POST.get("fire_code", "A").strip() or "A"
        density_type = request.POST.get("density_type", "count").strip() or "count"
        area_units = request.POST.get("area_units", "cell").strip() or "cell"

        search_radius = request.POST.get("search_radius", "").strip()
        search_radius = float(search_radius) if search_radius else None

        cells_per_radius = int(request.POST.get("cells_per_radius", 1) or 1)

        vertical_exaggeration = float(request.POST.get("vertical_exaggeration", 1.0) or 1.0)
        max_grid_size = int(request.POST.get("max_grid_size", 500) or 500)

        shape_filename = request.POST.get("shape_filename", "").strip() or None

        pdb = ProjectDB(project.db_path)
        main = pdb.get_main() or {}

        epsg = main.get("epsg")
        try:
            epsg = int(epsg) if epsg else None
        except Exception:
            epsg = None

        reports_dir = Path(getattr(project, "reports_dir", None) or Path(project.db_path).parent / "reports")
        output_dir = reports_dir / "source" / "sp_density"
        output_dir.mkdir(parents=True, exist_ok=True)

        safe_type = density_type.replace(" ", "_")
        safe_units = area_units.replace(" ", "_")

        density_tif = output_dir / f"sp_density_{fire_code}_{safe_type}_{safe_units}.tif"
        density_html = output_dir / f"sp_density_{fire_code}_{safe_type}_{safe_units}_3d.html"

        graph = SPSBathymetryGDALGraphics(project.db_path)

        stats = graph.make_sp_density_grid(
            output_tif=str(density_tif),
            fire_code=fire_code,
            search_radius=search_radius,
            cells_per_radius=cells_per_radius,
            density_type=density_type,
            area_units=area_units,
            shape_filename=shape_filename,
            epsg=epsg,
        )

        raster_for_3d = stats.get("clipped_density_tif") or stats["density_tif"]

        graph.make_3d_density_surface_from_raster(
            density_tif=raster_for_3d,
            save_html=str(density_html),
            vertical_exaggeration=vertical_exaggeration,
            max_grid_size=max_grid_size,
            density_units=stats.get("density_units", "SP count / cell"),
            is_show=False,
        )

        stats["html"] = str(density_html)
        stats["html_url"] = f"/media/source/sp_density/{density_html.name}"

        return JsonResponse({
            "ok": True,
            "stats": stats,
            "html_url": stats["html_url"],
        })

    except Exception as exc:
        return JsonResponse({"ok": False, "error": str(exc)}, status=500)

@login_required
@log_action("generate bathy/density map", object_type="SOU")
def source_generate_bathy_map(request):
    if request.method != "POST":
        return JsonResponse({"ok": False, "error": "POST required."}, status=405)

    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        data = json.loads(request.body.decode("utf-8"))
    except Exception:
        return JsonResponse({"ok": False, "error": "Invalid JSON payload."}, status=400)

    map_type = data.get("map_type", "bathymetry_3d")
    fire_code = data.get("fire_code", "A")
    shape_filename = data.get("shape_filename") or None

    cell_size = float(data.get("cell_size", 100) or 100)
    algorithm = data.get("algorithm", "average")
    colorscale = data.get("colorscale", "Earth")
    vertical_exaggeration = float(data.get("vertical_exaggeration", 3) or 3)

    export_tif = bool(data.get("export_tif", True))
    export_html = bool(data.get("export_html", True))
    export_png = bool(data.get("export_png", False))

    # Density-specific options from JS panel
    search_radius = float(data.get("search_radius", 1127) or 1127)
    cells_per_radius = int(data.get("cells_per_radius", 1) or 1)
    density_type = data.get("density_type", "gaussian") or "gaussian"
    area_units = data.get("area_units", "sq_km") or "sq_km"

    if cells_per_radius < 1:
        cells_per_radius = 1

    if search_radius <= 0:
        search_radius = 1127.0

    output_dir = Path(project.reports_dir) / "source_maps"
    output_dir.mkdir(parents=True, exist_ok=True)

    g = SPSBathymetryGDALGraphics(project.db_path)
    g.ensure_sps_indexes()

    if map_type == "bathymetry_3d":
        result = _generate_source_bathymetry_map(
            g=g,
            output_dir=output_dir,
            fire_code=fire_code,
            cell_size=cell_size,
            shape_filename=shape_filename,
            algorithm=algorithm,
            colorscale=colorscale,
            vertical_exaggeration=vertical_exaggeration,
            export_tif=export_tif,
            export_html=export_html,
            export_png=export_png,
        )

        return JsonResponse({"ok": True, **result})

    if map_type == "sp_density_3d":
        result = _generate_source_density_map(
            g=g,
            output_dir=output_dir,
            fire_code=fire_code,
            search_radius=search_radius,
            cells_per_radius=cells_per_radius,
            density_type=density_type,
            area_units=area_units,
            shape_filename=shape_filename,
            colorscale=colorscale,
            vertical_exaggeration=vertical_exaggeration,
            export_tif=export_tif,
            export_html=export_html,
        )

        return JsonResponse({"ok": True, **result})

    if map_type == "gun_depth_3d":
        result = _generate_source_bathymetry_map(
            g=g,
            output_dir=output_dir,
            fire_code=fire_code,
            cell_size=cell_size,
            shape_filename=shape_filename,
            algorithm=algorithm,
            colorscale=colorscale,
            vertical_exaggeration=vertical_exaggeration,
            export_tif=export_tif,
            export_html=export_html,
            export_png=export_png,
            depth_field="PointDepth",
            map_title="Gun Depth 3D Surface",
            file_prefix="sps_gun_depth",
        )

        return JsonResponse({"ok": True, **result})

    return JsonResponse(
        {"ok": False, "error": f"Unknown map type: {map_type}"},
        status=400,
    )
@login_required
@require_POST
@log_action("upload MFA files", object_type="SOU_MFA")
def mfa_upload(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project or not project.can_edit(request.user):
        return JsonResponse({"ok": False, "error": "No active project or permission denied."}, status=403)

    uploads = request.FILES.getlist("mfa_files")

    if not uploads:
        return JsonResponse({"ok": False, "error": "No MFA files selected."}, status=400)

    db = MFADB(project.db_path)

    imported = []
    failed = []

    for upload in uploads:
        suffix = Path(upload.name).suffix or ".mfa"

        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            for chunk in upload.chunks():
                tmp.write(chunk)
            tmp_path = Path(tmp.name)

        try:
            file_id = db.import_file(
                tmp_path,
                replace_existing=True,
                original_file_name=upload.name,
            )

            imported.append({
                "file_id": file_id,
                "file_name": upload.name,
            })

        except Exception as exc:
            failed.append({
                "file_name": upload.name,
                "error": str(exc),
            })

        finally:
            tmp_path.unlink(missing_ok=True)

    return JsonResponse({
        "ok": len(failed) == 0,
        "imported": imported,
        "failed": failed,
        "imported_count": len(imported),
        "failed_count": len(failed),
    })


@login_required
@require_POST
@log_action("generate MFA PDF report", object_type="SOU_MFA_REPORT")
def mfa_generate_report(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project or not project.can_view(request.user):
        return JsonResponse(
            {"ok": False, "error": "No active project or permission denied."},
            status=403,
        )

    try:
        file_id = int(request.POST.get("mfa_file_id") or "")
    except (TypeError, ValueError):
        return JsonResponse(
            {"ok": False, "error": "Select exactly one MFA file."},
            status=400,
        )

    db = MFADB(project.db_path)
    with db.connect() as conn:
        file_row = conn.execute(
            "SELECT FileName FROM MFA_Files WHERE ID = ?",
            (file_id,),
        ).fetchone()
    if not file_row:
        return JsonResponse(
            {"ok": False, "error": "The selected MFA file was not found."},
            status=404,
        )

    safe_stem = re.sub(r"[^A-Za-z0-9_.-]+", "_", Path(file_row["FileName"]).stem)
    reports_root = Path(
        getattr(project, "reports_dir", None)
        or Path(project.db_path).parent / "reports"
    )
    output_path = reports_root / "source" / "mfa" / f"{safe_stem}_MFA_QC_Report.pdf"

    try:
        db.generate_pdf_report(
            file_id=file_id,
            output_path=output_path,
            prepared_by=request.user.get_full_name() or request.user.get_username(),
        )
    except Exception as exc:
        return JsonResponse(
            {"ok": False, "error": f"Could not generate MFA report: {exc}"},
            status=500,
        )

    return FileResponse(
        output_path.open("rb"),
        as_attachment=True,
        filename=output_path.name,
        content_type="application/pdf",
    )
