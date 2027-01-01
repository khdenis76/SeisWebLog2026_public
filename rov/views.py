import io
import json
import math
import os
import re
from datetime import datetime, timedelta
from pathlib import Path
from urllib import request
import pickle

import numpy as np
from bokeh.embed import json_item, components
from .overview_theme import prepare_overview_bokeh
from bokeh.layouts import column, gridplot
from bokeh.palettes import Category20, Turbo256
from bokeh.models import (
    BasicTicker, ColorBar, ColumnDataSource, HoverTool,
    CustomJS, Legend, LegendItem, LinearColorMapper, Range1d, RangeSlider,
    Span,
)
from bokeh.plotting import figure
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.http import JsonResponse, FileResponse, Http404
from django.shortcuts import render, redirect
from django.template.loader import render_to_string
from django.utils.html import escape
from django.views.decorators.csrf import csrf_protect
from django.views.decorators.http import require_POST, require_GET

from core.models import UserSettings
from core.projectdb import ProjectDB
from rov.dsr_line_graphics import DSRLineGraphics
from rov.dsr_map_graphics import DSRMapPlots
from rov.dsrclass import DSRDB
from rov.bbox_graphics import BlackBoxGraphics
from django.core.cache import cache
from utils.decorators import log_action
from baseproject.utils.project_template_db import ProjectTemplateDB
from rov.reports.node_position_comparison import NodePositionComparisonReport
from rov.reports.node_position_comparison_html import InteractiveNodePositionComparisonReport
from utils.audit import audit_event


def _make_recdb_offsets_plot(rows):
    """Build the REC_DB/DSR maximum offset-by-line Bokeh chart."""
    data = {
        "line": [row["line"] for row in rows],
        "rec_db": [row.get("rec_db") for row in rows],
        "deployment": [row.get("deployment") for row in rows],
        "recovery": [row.get("recovery") for row in rows],
    }
    source = ColumnDataSource(data=data)
    plot = figure(
        height=390,
        sizing_mode="stretch_width",
        x_axis_label="Receiver Line",
        y_axis_label="Maximum Offset from Preplot (m)",
        tools="pan,wheel_zoom,box_zoom,reset,save",
        active_scroll="wheel_zoom",
        toolbar_location="above",
    )

    series = (
        ("rec_db", "REC_DB", "#3366ff", "circle"),
        ("deployment", "DSR Deployment", "#21a366", "triangle"),
        ("recovery", "DSR Recovery", "#f28e2b", "square"),
    )
    hover_renderers = []
    legend_items = []
    for field, label, color, marker in series:
        line_renderer = plot.line(
            x="line", y=field, source=source,
            line_width=2, color=color, alpha=0.9,
        )
        points = plot.scatter(
            x="line", y=field, source=source,
            marker=marker, size=8, color=color, alpha=0.95,
        )
        hover_renderers.append(points)
        legend_items.append(LegendItem(
            label=label,
            renderers=[line_renderer, points],
        ))

    plot.add_tools(HoverTool(
        renderers=hover_renderers,
        tooltips=[
            ("Line", "@line{0}"),
            ("REC_DB", "@rec_db{0.000} m"),
            ("Deployment", "@deployment{0.000} m"),
            ("Recovery", "@recovery{0.000} m"),
        ],
        mode="mouse",
    ))
    legend = Legend(
        items=legend_items,
        location="top_left",
        orientation="horizontal",
        click_policy="hide",
        background_fill_alpha=0.75,
    )
    plot.add_layout(legend, "above")
    plot.xgrid.grid_line_alpha = 0.25
    plot.ygrid.grid_line_alpha = 0.25
    return plot


def _make_recdb_line_offsets_plot(rows, line):
    """Build a station-by-station REC_DB/DSR offset chart for one line."""
    source = ColumnDataSource(data={
        "station": [row["station"] for row in rows],
        "rec_db": [row.get("rec_db") for row in rows],
        "deployment": [row.get("deployment") for row in rows],
        "recovery": [row.get("recovery") for row in rows],
    })
    plot = figure(
        title=f"Receiver Line {line} — Offset from Preplot by Station",
        height=650,
        sizing_mode="stretch_width",
        x_axis_label="Station",
        y_axis_label="Range to Preplot (m)",
        tools="pan,wheel_zoom,box_zoom,reset,save",
        active_scroll="wheel_zoom",
        toolbar_location="above",
    )

    series = (
        ("rec_db", "REC_DB", "#3366ff", "circle"),
        ("deployment", "DSR Deployment", "#21a366", "triangle"),
        ("recovery", "DSR Recovery", "#f28e2b", "square"),
    )
    hover_renderers = []
    legend_items = []
    for field, label, color, marker in series:
        line_renderer = plot.line(
            x="station", y=field, source=source,
            line_width=2, color=color, alpha=0.9,
        )
        points = plot.scatter(
            x="station", y=field, source=source,
            marker=marker, size=8, color=color, alpha=0.95,
        )
        hover_renderers.append(points)
        legend_items.append(LegendItem(
            label=label,
            renderers=[line_renderer, points],
        ))

    plot.add_tools(HoverTool(
        renderers=hover_renderers,
        tooltips=[
            ("Station", "@station{0}"),
            ("REC_DB", "@rec_db{0.000} m"),
            ("Deployment", "@deployment{0.000} m"),
            ("Recovery", "@recovery{0.000} m"),
        ],
        mode="mouse",
    ))
    plot.add_layout(Legend(
        items=legend_items,
        orientation="horizontal",
        click_policy="hide",
        background_fill_alpha=0.75,
    ), "above")
    plot.xgrid.grid_line_alpha = 0.25
    plot.ygrid.grid_line_alpha = 0.25
    return plot


def _make_recdb_offset_matrix_plot(rows, mode):
    """Build a line/station heat matrix colored by radial REC_DB-to-DSR offset."""
    lines = sorted({row["line"] for row in rows})
    stations = sorted({row["station"] for row in rows})

    def median_step(values, default=1.0):
        differences = [b - a for a, b in zip(values, values[1:]) if b > a]
        return float(np.median(differences)) if differences else default

    cell_width = max(median_step(lines) * 0.88, 0.8)
    cell_height = max(median_step(stations) * 0.88, 0.8)
    mapper = LinearColorMapper(
        palette=Turbo256,
        low=0.0,
        high=20.0,
        low_color=Turbo256[0],
        high_color=Turbo256[-1],
        nan_color="#d9d9d9",
    )
    source = ColumnDataSource(data={
        "line": [row["line"] for row in rows],
        "station": [row["station"] for row in rows],
        "offset": [row["offset"] for row in rows],
    })

    label = "Deployment" if mode == "deployment" else "Recovery"
    plot = figure(
        title=f"REC_DB vs DSR {label} — Radial Offset Matrix",
        height=720,
        sizing_mode="stretch_width",
        x_axis_label="Receiver Line",
        y_axis_label="Station",
        tools="pan,wheel_zoom,box_zoom,reset,save",
        active_scroll="wheel_zoom",
        toolbar_location="above",
    )
    cells = plot.rect(
        x="line", y="station",
        width=cell_width, height=cell_height,
        source=source,
        fill_color={"field": "offset", "transform": mapper},
        line_color=None,
    )
    plot.add_tools(HoverTool(
        renderers=[cells],
        tooltips=[
            ("Line", "@line{0}"),
            ("Station", "@station{0}"),
            ("Radial offset", "@offset{0.000} m"),
        ],
    ))
    color_bar = ColorBar(
        color_mapper=mapper,
        ticker=BasicTicker(),
        title="Offset (m)",
        label_standoff=8,
        width=18,
    )
    plot.add_layout(color_bar, "right")
    plot.xgrid.grid_line_alpha = 0.12
    plot.ygrid.grid_line_alpha = 0.12

    finite_offsets = [
        float(row["offset"])
        for row in rows
        if row.get("offset") is not None and np.isfinite(row["offset"])
    ]
    available_max = max(50.0, math.ceil(max(finite_offsets, default=20.0)))
    color_range = RangeSlider(
        title="Color scale range (m)",
        start=0.0,
        end=available_max,
        value=(0.0, 20.0),
        step=0.5,
        sizing_mode="stretch_width",
    )
    color_range.js_on_change("value", CustomJS(
        args={"mapper": mapper},
        code="""
            mapper.low = cb_obj.value[0];
            mapper.high = cb_obj.value[1];
            mapper.change.emit();
        """,
    ))
    return column(color_range, plot, sizing_mode="stretch_width")


def _make_recdb_rov_histograms(rows, bin_width=0.5):
    """Build one percentage histogram per deployment ROV and recovery ROV1.

    Every plot uses the same 0.5 m bin boundaries and linked axis ranges so
    the ROV distributions can be compared directly.  Statistics use the
    sample standard deviation (ddof=1); a one-row group has STD = 0.0.
    """
    try:
        bin_width = float(bin_width)
    except (TypeError, ValueError):
        bin_width = 0.5
    if not np.isfinite(bin_width) or bin_width <= 0:
        bin_width = 0.5

    grouped = {"deployment": {}, "recovery": {}}
    all_values = []
    for row in rows:
        mode = str(row.get("mode") or "").strip().lower()
        if mode not in grouped:
            continue
        rov = str(row.get("rov") or "").strip()
        if not rov:
            continue
        try:
            value = float(row["offset"])
        except (TypeError, ValueError, KeyError):
            continue
        if np.isfinite(value) and value >= 0:
            grouped[mode].setdefault(rov, []).append(value)
            all_values.append(value)

    if not all_values:
        raise ValueError(
            "No matched REC_DB and DSR coordinates with ROV information were found."
        )

    # Fixed, common bin edges: 0.0, 0.5, 1.0, ... for every ROV and mode.
    upper = max(bin_width, math.ceil(max(all_values) / bin_width) * bin_width)
    edges = np.arange(0.0, upper + bin_width * 1.01, bin_width)
    if len(edges) < 2:
        edges = np.array([0.0, bin_width])

    prepared = []
    maximum_percentage = 0.0
    for mode in ("deployment", "recovery"):
        for rov in sorted(grouped[mode], key=str.casefold):
            values = np.asarray(grouped[mode][rov], dtype=float)
            counts, _ = np.histogram(values, bins=edges)
            percentages = counts.astype(float) / len(values) * 100.0
            maximum_percentage = max(
                maximum_percentage,
                float(percentages.max()) if percentages.size else 0.0,
            )
            prepared.append({
                "mode": mode,
                "rov": rov,
                "values": values,
                "counts": counts,
                "percentages": percentages,
                "mean": float(np.mean(values)),
                "std": float(np.std(values, ddof=1)) if len(values) > 1 else 0.0,
            })

    # Common linked X and Y ranges maintain identical scales across all plots.
    x_range = Range1d(start=0.0, end=float(edges[-1]))
    y_end = max(5.0, math.ceil(maximum_percentage / 5.0) * 5.0)
    y_range = Range1d(start=0.0, end=min(100.0, y_end))
    mode_colors = {"deployment": "#21a366", "recovery": "#f28e2b"}
    mode_labels = {
        "deployment": ("Deployment", "ROV", "Primary Deployment"),
        "recovery": ("Recovery", "ROV1", "Primary Recovery"),
    }

    plots = []
    for item in prepared:
        mode = item["mode"]
        rov = item["rov"]
        mode_label, rov_field, comparison_label = mode_labels[mode]
        color = mode_colors[mode]
        mean = item["mean"]
        std = item["std"]
        title = (
            f"{mode_label} — {rov_field} {rov} | REC_DB vs {comparison_label} | "
            f"N={len(item['values'])}, Mean={mean:.2f} m, STD={std:.2f} m"
        )
        plot = figure(
            title=title,
            height=330,
            sizing_mode="stretch_width",
            x_range=x_range,
            y_range=y_range,
            x_axis_label="Radial Offset (m) — common 0.5 m bins",
            y_axis_label="Percentage of Nodes (%)",
            tools="pan,wheel_zoom,box_zoom,reset,save",
            active_scroll="wheel_zoom",
            toolbar_location="above",
        )
        source = ColumnDataSource(data={
            "left": edges[:-1],
            "right": edges[1:],
            "count": item["counts"],
            "percentage": item["percentages"],
            "rov": [rov] * (len(edges) - 1),
            "mode": [mode_label] * (len(edges) - 1),
        })
        renderer = plot.quad(
            top="percentage", bottom=0,
            left="left", right="right",
            source=source,
            fill_color=color, fill_alpha=0.55,
            line_color=color, line_width=1.3,
        )
        plot.add_tools(HoverTool(
            renderers=[renderer],
            tooltips=[
                ("Mode", "@mode"),
                (rov_field, "@rov"),
                ("Offset range", "@left{0.0}–@right{0.0} m"),
                ("Percentage", "@percentage{0.0}%"),
                ("Nodes", "@count{0}"),
            ],
        ))

        # Mean and sample-standard-deviation markers.
        plot.add_layout(Span(
            location=mean,
            dimension="height",
            line_color="#1f1f1f",
            line_width=2,
            line_dash="solid",
        ))
        if std > 0:
            for location in (mean - std, mean + std):
                if 0.0 <= location <= edges[-1]:
                    plot.add_layout(Span(
                        location=location,
                        dimension="height",
                        line_color="#555555",
                        line_width=1.5,
                        line_dash="dashed",
                    ))

        plot.xgrid.grid_line_alpha = 0.20
        plot.ygrid.grid_line_alpha = 0.20
        plot.title.text_font_size = "13px"
        plots.append(plot)

    return column(*plots, sizing_mode="stretch_width")

# Create your views here.
@login_required
@log_action("show_rov_page", object_type="ROV")
def rov_main_view(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        # No active project → go to project list
        return redirect("projects")

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")


    dsrdb = DSRDB(project.db_path)
    dsrdb.ensure_bbox_config_schema()

    pdb=ProjectDB(project.db_path)

    dsrdb.ensure_dsr_line_summary_ready()
    dsrdb.ensure_recover_daily_view_schema()
    dsr_map_plot = DSRMapPlots(project.db_path,default_epsg=dsrdb.pdb.get_main().epsg,use_tiles=True)
    plotly_template="plotly_dark" if pdb.get_main().color_scheme == "dark" else "plotly_white"
    rp_data = dsr_map_plot.read_rp_preplot()
    dsr_data = dsr_map_plot.read_dsr()
    rec_db_data = dsr_map_plot.read_recdb()
    layers = [
       dict(
            name="Deployment",
            df='dsr',
            x_col="PrimaryEasting",
            y_col="PrimaryNorthing",
            marker="circle",
            size=6,
            alpha=0.9,
            color='blue',
            # color_col="ROV",                       # categorical color mapping
            where="ROV.notna() and ROV != '' and TimeStamp.notna()",  # filter: ROV not empty
        ),
        dict(
            name="SM (Deployment)",
            df='dsr',
            x_col="ActualX",
            y_col="ActualY",
            marker="circle",
            size=6,
            alpha=0.9,
            color='lightblue',
            where=" Deployed == 'Yes' ",
        ),
        dict(
            name="SM (Collected)",
            df='dsr',
            x_col="ActualX",
            y_col="ActualY",
            marker="circle",
            size=6,
            alpha=0.9,
            color='magenta',
            where="PickedUp == 'Yes'",
        ),


        dict(
            name="Recovered Nodes",
            df='dsr',
            x_col="PrimaryEasting1",
            y_col="PrimaryNorthing1",
            marker="circle",
            size=6,
            alpha=0.9,
            color='orange',
            # color_col="ROV",                       # categorical color mapping
            where="ROV1.notna() and ROV1 != ''",  # filter: ROV not empty
        ),


        dict(
            name="Processed Nodes",
            df='rec',
            x_col="REC_X",
            y_col="REC_Y",
            marker="circle",
            size=6,
            alpha=0.9,
            color='red',
            # color_col="ROV",                       # categorical color mapping
            where=None,  # filter: ROV not empty
        ),

    ]
    progress_map = dsr_map_plot.make_map_multi_layers(
        rp_df=rp_data,  # your RPPreplot dataframe
        dsr_df=dsr_data,  # your DSR dataframe
        rec_db_df=rec_db_data,
        title="PROJECT PROGRESS MAP",
        layers=layers,
        show_preplot=True,
        show_shapes=True,
        show_sm=True,
        show_tiles=True,  # if using mercator tiles
    )
    d_dep = dsr_map_plot.day_by_day_deployment(json_return=False)
    d_rec = dsr_map_plot.day_by_day_recovery(json_return=False)
    prepare_overview_bokeh(d_dep, "deployment")
    d_dep_script, d_dep_div= components(d_dep)
    prepare_overview_bokeh(d_rec, "recovery")
    d_rec_script, d_rec_div= components(d_rec)
    prepare_overview_bokeh(progress_map, "progress")
    pp_map_script, pp_map_div = components(progress_map)
    deployment_pie = dsr_map_plot.sunburst_prod_3layers_plotly(metric="Stations",
                                                               title="Node Deployment",
                                                               labels={"total": "Deployment"},
                                                               json_return=True,
                                                               template=plotly_template)
    recovery_pie = dsr_map_plot.sunburst_prod_3layers_plotly(metric="RECStations",
                                                             title="Node Recovery",
                                                             labels={"total": "Recovery"},
                                                             json_return=True,
                                                             template=plotly_template)
    dsr_lines_body = dsrdb.render_dsr_line_summary_body()
    bbox_config_list = dsrdb.get_bbox_configs_list()
    dsrdb.ensure_blackbox_file_stats_schema()
    rows = bbox_config_list
    sm_file_name = Path(project.export_csv / "sm.csv")
    # Preserve the historical export contract without regenerating unchanged CSVs.
    db_file = Path(project.db_path)
    wal_file = Path(str(db_file) + "-wal")
    db_mtime = max(db_file.stat().st_mtime_ns,
                   wal_file.stat().st_mtime_ns if wal_file.exists() else 0)
    if not sm_file_name.exists() or sm_file_name.stat().st_mtime_ns < db_mtime:
        dsrdb.export_dsr_to_csv(file_name=sm_file_name, sql=dsrdb.build_dsr_export_sql())
    dsr_statistics_table =dsrdb.get_dsr_html_stat()
    recdb_statistics = dsrdb.get_recdb_statistics()
    recdb_offsets_script = ""
    recdb_offsets_div = ""
    if recdb_statistics.get("offsets_by_line"):
        recdb_offsets_plot = _make_recdb_offsets_plot(recdb_statistics["offsets_by_line"])
        recdb_offsets_script, recdb_offsets_div = components(recdb_offsets_plot)
    bbox_vessel_options = dsrdb.get_bbox_vessel_options()
    bbox_file_tbody = dsrdb.get_bbox_file_table()
    dsr_lines =dsrdb.get_rlsolution_lines()
    from .sps_timestamp import project_sps_start_year
    return render(request,
                  "rov/rovpage.html",
                  {"project": project,
                   "sps_project_start_year": project_sps_start_year(pdb.get_main().start_project),
                   "dsr_lines_body": dsr_lines_body,
                   "bbox_config_list": bbox_config_list,
                   "bbox_file_tbody": bbox_file_tbody,
                   "ok": True,
                   "configs": rows,
                   "dsr_statistics_table":dsr_statistics_table,
                   "recdb_statistics": recdb_statistics,
                   "recdb_offsets_script": recdb_offsets_script,
                   "recdb_offsets_div": recdb_offsets_div,
                   "pp_map_script":pp_map_script,
                   "pp_map_div":pp_map_div,
                   "d_dep_script":d_dep_script,
                   "d_dep_div":d_dep_div,
                   "d_rec_div":d_rec_div,
                   "d_rec_script":d_rec_script,
                   "deployment_pie":deployment_pie,
                   "recovery_pie":recovery_pie,
                   "bbox_vessel_options": bbox_vessel_options,
                   "rl_lines":dsr_lines
                   })
@require_GET
@login_required
@log_action("refresh_progress_map", object_type="ROV")
def rov_progress_map_item(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        dsrdb = DSRDB(project.db_path)

        dsr_map_plot = DSRMapPlots(
            project.db_path,
            default_epsg=dsrdb.pdb.get_main().epsg,
            use_tiles=True,
        )

        rp_data = dsr_map_plot.read_rp_preplot()
        dsr_data = dsr_map_plot.read_dsr()
        rec_db_data = dsr_map_plot.read_recdb()

        layers = [
            dict(
                name="Deployment",
                df="dsr",
                x_col="PrimaryEasting",
                y_col="PrimaryNorthing",
                marker="circle",
                size=6,
                alpha=0.9,
                color="blue",
                where="ROV.notna() and ROV != '' and TimeStamp.notna()",
            ),
            dict(
                name="SM (Deployment)",
                df="dsr",
                x_col="ActualX",
                y_col="ActualY",
                marker="circle",
                size=6,
                alpha=0.9,
                color="lightblue",
                where="Deployed == 'Yes'",
            ),
            dict(name="SM (Collected)",df="dsr",x_col="ActualX",y_col="ActualY",
                 marker="circle",size=6,alpha=0.9,color="magenta",where="PickedUp == 'Yes'"),
            dict(
                name="Recovered Nodes",
                df="dsr",
                x_col="PrimaryEasting1",
                y_col="PrimaryNorthing1",
                marker="circle",
                size=6,
                alpha=0.9,
                color="orange",
                where="ROV1.notna() and ROV1 != ''",
            ),
            dict(
                name="Processed Nodes",
                df="rec",
                x_col="REC_X",
                y_col="REC_Y",
                marker="circle",
                size=6,
                alpha=0.9,
                color="red",
                where=None,
            ),
        ]

        progress_map = dsr_map_plot.make_map_multi_layers(
            rp_df=rp_data,
            dsr_df=dsr_data,
            rec_db_df=rec_db_data,
            title="PROJECT PROGRESS MAP",
            layers=layers,
            show_preplot=True,
            show_shapes=True,
            show_sm=True,
            show_tiles=True,
        )

        prepare_overview_bokeh(progress_map, "progress")
        return JsonResponse({
            "ok": True,
            "item": json_item(progress_map, target="rov-progress-map-target"),
        })

    except Exception as e:
        return JsonResponse({
            "ok": False,
            "error": str(e),
        }, status=500)
@require_POST
@login_required
@log_action("upload_dsr", object_type="DSR")
def rov_upload_dsr(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    if not user_settings or not user_settings.active_project:
        return JsonResponse({"error": "No active project"}, status=400)

    project = user_settings.active_project
    if not project:
        return redirect("projects")

    if not project.can_edit(request.user):
        raise PermissionDenied

    files = request.FILES.getlist("files")
    if not files:
        return JsonResponse({"error": "No files uploaded"}, status=400)

    try:
        tier = int(request.POST.get("tier", 1))
    except (TypeError, ValueError):
        tier = 1

    try:
        rec_idx = int(request.POST.get("rec_idx", 1))
    except (TypeError, ValueError):
        rec_idx = 1

    solution_name = request.POST.get("solution", "Normal")

    dsrdb = DSRDB(project.db_path)

    total_processed = 0
    total_upserted = 0
    total_skipped = 0
    result_files = []
    all_changed_lines = set()

    for f in files:
        try:
            processed, upserted, skipped, changed_lines = dsrdb.upsert_ip_stream(
                file_obj=f.file,
                rec_idx=rec_idx,
                tier=tier,
                solution_fk=dsrdb.get_or_create_solution(solution_name),
            )

            total_processed += processed
            total_upserted += upserted
            total_skipped += skipped

            if changed_lines:
                all_changed_lines.update(changed_lines)

            result_files.append({
                "file": f.name,
                "processed": processed,
                "upserted": upserted,
                "skipped": skipped,
                "changed_lines": sorted(changed_lines) if changed_lines else [],
            })

        except Exception as e:
            return JsonResponse(
                {
                    "ok": False,
                    "error": str(e),
                    "file": f.name,
                },
                status=500,
            )

    try:
        if all_changed_lines:
            refreshed_count = dsrdb.refresh_dsr_line_summary_lines(
                lines=sorted(all_changed_lines)
            )
        else:
            dsrdb.ensure_dsr_line_summary_table()
            refreshed_count = 0
    except Exception as e:
        return JsonResponse(
            {
                "ok": False,
                "error": f"DSR uploaded, but summary refresh failed: {e}",
                "files": result_files,
            },
            status=500,
        )

    try:
        dsr_lines_body = dsrdb.render_dsr_line_summary_body()
        dsr_statistics_table = dsrdb.get_dsr_html_stat()
    except Exception as e:
        return JsonResponse(
            {
                "ok": False,
                "error": f"DSR uploaded and summary refreshed, but HTML render failed: {e}",
                "files": result_files,
            },
            status=500,
        )

    try:
        file_name = Path(project.export_csv) / "dsr.csv"
        dsrdb.export_dsr_to_csv(file_name=file_name)
        if all_changed_lines:
            dsrdb.export_dsr_to_csv(file_name=Path(project.export_csv) / "sm.csv", sql=dsrdb.build_dsr_export_sql())
    except Exception:
        # CSV export should not break successful upload
        file_name = None

    return JsonResponse({
        "ok": True,
        "toast": {
            "title": "DSR upload",
            "message": (
                f"Processed {total_processed}, "
                f"upserted {total_upserted}, "
                f"skipped {total_skipped}. "
                f"Refreshed {refreshed_count} line summaries."
            ),
            "type": "success",
        },
        "tier": tier,
        "rec_idx": rec_idx,
        "solution": solution_name,
        "total_processed": total_processed,
        "total_upserted": total_upserted,
        "total_skipped": total_skipped,
        "refreshed_lines": refreshed_count,
        "changed_lines": sorted(all_changed_lines),
        "files": result_files,
        "dsr_lines_body": dsr_lines_body,
        "dsr_statistics_table": dsr_statistics_table,
        "export_file": str(file_name) if file_name else "",
    })
@require_POST
@login_required
@log_action("upload_survey_manager", object_type="SM")
def rov_upload_survey_manager(request):
    """Import SM fields into matching DSR rows and rebuild the line-summary cache."""
    from pathlib import Path
    import logging

    logger = logging.getLogger(__name__)
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied
    files = request.FILES.getlist("files")
    if not files:
        return JsonResponse({"ok": False, "error": "No files uploaded"}, status=400)

    dsrdb = DSRDB(project.db_path)
    results = []
    updated_total = 0
    input_total = 0
    unmatched_total = 0
    imported_files = 0
    changed_lines = set()
    matched_total = 0
    warnings = []
    for f in files:
        try:
            # The existing loader seeks to the beginning and parses the upload.
            # Keep its strict Line + Station + node ID matching. No DSR inserts.
            res = dict(dsrdb.load_sm_file_to_db(f))
            res["original_name"] = f.name
            if res.get("error") or res.get("success") is False:
                res["error"] = res.get("error") or "Import failed"
            else:
                count = int(res.get("updated_rows", res.get("updated_attempted", 0)) or 0)
                input_total += int(res.get("rows_in_file_raw", res.get("unique_sm_rows", 0)) or 0)
                unmatched_total += max(0, int(res.get("skipped_missing", 0) or 0))
                updated_total += count
                matched_total += int(res.get("matched_rows", count))
                changed_lines.update(res.get("changed_lines", []))
                imported_files += 1
            results.append(res)
        except Exception as exc:
            logger.exception("Survey Manager import failed: %s", f.name)
            results.append({"original_name": f.name, "error": str(exc)})

    errors = [r for r in results if r.get("error")]
    error_details = "; ".join(f"{r['original_name']}: {r['error']}" for r in errors)
    response = {
        "results": results,
        "updated_total": updated_total,
        "input_total": input_total,
        "unmatched_total": unmatched_total,
        "imported_files": imported_files,
    }
    if not imported_files:
        return JsonResponse({
            **response, "ok": False, "error": error_details or "No SM records imported."
        }, status=400)

    # SM updates DSR.Deployed/PickedUp, but DSR_LineSummary is a materialized
    # table, not a live view. Rebuild all lines once per successful batch:
    # this also repairs stale summaries left behind by earlier SM uploads.
    try:
        if changed_lines:
            refreshed_count = dsrdb.refresh_dsr_line_summary_lines(sorted(changed_lines))
        else:
            readiness = dsrdb.ensure_dsr_line_summary_ready()
            refreshed_count = readiness["rowcount"] if readiness["refreshed"] else 0
    except Exception as exc:
        logger.exception("SM rows committed but line summary refresh failed")
        return JsonResponse({
            **response, "ok": False,
            "error": (
                f"SM data was saved ({updated_total} DSR rows), but line summary refresh "
                f"failed: {exc}. Please correct the error and re-upload the SM file."
            ),
        }, status=500)
    response["refreshed_lines"] = refreshed_count

    # Keep the previous JSON keys for older client code. The new browser code
    # then reloads the ROV page to re-create all plots, not just the map.
    try:
        response["dsr_lines_body"] = dsrdb.render_dsr_line_summary_body()
        response["dsr_statistics_table"] = dsrdb.get_dsr_html_stat()
    except Exception as exc:
        logger.exception("SM import succeeded but HTML fragment rendering failed")
        warnings.append(f"Summary HTML refresh failed: {exc}")
    try:
        sm_file_name = Path(project.export_csv) / "sm.csv"
        if updated_total or not sm_file_name.exists():
            dsrdb.export_dsr_to_csv(file_name=sm_file_name, sql=dsrdb.build_dsr_export_sql())
    except Exception as exc:
        logger.exception("SM import succeeded but CSV export failed")
        warnings.append(f"SM CSV export failed: {exc}")

    message = (
        f"Imported {imported_files}/{len(files)} file(s). CSV rows: {input_total}; "
        f"DSR matched: {matched_total}; changed: {updated_total}; "
        f"unmatched SM rows: {unmatched_total}. "
        f"Refreshed {refreshed_count} line summaries."
    )
    if matched_total == 0:
        warnings.append("No DSR rows matched. Load the corresponding DSR first and check Line, Station and Node ID.")
    elif unmatched_total:
        warnings.append("Some SM records did not match DSR Line, Station and Node ID; they were not attached to a different node.")
    if errors:
        warnings.append("Failed files: " + error_details)
    if warnings:
        message += " " + " ".join(warnings)

    return JsonResponse({
        **response,
        "ok": True,
        "reload_rov_page": True,
        "warnings": warnings,
        "toast": {
            "title": "Survey Manager upload",
            "message": message,
            "type": "warning" if warnings else "success",
            "delay": 10000 if warnings else 6500,
        },
    })
@require_POST
@login_required
@log_action("upload_blackbox", object_type="BBOX")
def rov_upload_black_box(request):
    try:
        # --- read inputs ---
        try:
            config_id = int(request.POST.get("config_id", "0") or 0)
        except ValueError:
            return JsonResponse({"error": "config_id must be integer"}, status=400)

        if not config_id:
            return JsonResponse({"error": "config_id is required"}, status=400)

        files = request.FILES.getlist("files")
        if not files:
            f1 = request.FILES.get("file")
            if f1:
                files = [f1]

        if not files:
            return JsonResponse({"error": "No files uploaded"}, status=400)

        # --- active project ---
        user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
        project = user_settings.active_project
        if not project:
            return JsonResponse({"error": "No active project"}, status=400)
        if not project.can_edit(request.user):
            raise PermissionDenied
        dsr = DSRDB(project.db_path)

        # --- mapping ---
        mapping = dsr.get_bbox_config_mapping(config_id)
        if not mapping:
            return JsonResponse(
                {"error": "Selected config has no active field mapping (inUse=1)."},
                status=400
            )

        # Each file commits independently; report partial success accurately.
        inserted_total = 0
        processed = []
        errors = []
        warnings = []
        replace_existing = request.POST.get("replace_existing") == "1"
        for f in files:
            try:
                result = dsr.import_blackbox_file(uploaded_file=f,mapping=mapping,
                    file_name=f.name,config_id=config_id,replace_existing=replace_existing)
                result["file"] = f.name
                inserted_total += result["rows"]
                warnings.extend(result["warnings"])
                processed.append(result)
            except Exception as exc:
                errors.append(f"{f.name}: {exc}")
        if not processed:
            return JsonResponse({"ok":False,"error":"; ".join(errors)},status=400)
        unchanged = sum(r["status"]=="unchanged" for r in processed)
        message = (f"Saved {inserted_total} rows; {unchanged} unchanged file(s) skipped. "
                   + " ".join(warnings + errors))
        return JsonResponse({
            "ok":True,"rows":inserted_total,"files":processed,"warnings":warnings,
            "errors":errors,"bbox_file_tbody":dsr.get_bbox_file_table(),
            "toast":{"title":"Black Box upload","message":message,
                     "type":"warning" if warnings or errors else "success"}
        })

    except Exception as e:
        # optional: add traceback in console for debugging
        import traceback
        traceback.print_exc()
        return JsonResponse({"error": str(e)}, status=500)
@require_POST
@login_required
@log_action("upload_recdb", object_type="REC_DB")
def rov_upload_rec_db(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_edit(request.user):
        raise PermissionDenied

    files = request.FILES.getlist("files")
    if not files:
        return JsonResponse({"ok": False, "error": "No files uploaded"}, status=400)

    chunk_rows = request.POST.get("chunk_rows")
    try:
        chunk_rows = int(chunk_rows) if chunk_rows else 50000
    except ValueError:
        chunk_rows = 50000

    dsrdb = DSRDB(project.db_path)

    results = []
    total_rows_read = 0
    total_upserts = 0
    changed_lines = set()

    for f in files:
        res = dsrdb.load_fb_from_file(f, chunk_rows=chunk_rows)
        res["original_name"] = getattr(f, "name", "")
        results.append(res)

        if res.get("error"):
            continue

        total_rows_read += int(res.get("rows_read", 0))
        total_upserts += int(res.get("upserts_attempted", 0))

        for ln in res.get("changed_lines", []):
            try:
                changed_lines.add(int(ln))
            except Exception:
                pass

    errors = [r for r in results if r.get("error")]
    if errors:
        return JsonResponse({
            "ok": False,
            "error": "Some files failed",
            "results": results,
            "rows_read_total": total_rows_read,
            "upserts_attempted_total": total_upserts,
        }, status=400)

    # IMPORTANT: refresh summary AFTER REC_DB upload
    try:
        if changed_lines:
            refreshed_count = dsrdb.refresh_dsr_line_summary_lines(lines=sorted(changed_lines))
        else:
            dsrdb.ensure_dsr_line_summary_ready()
            refreshed_count = 0
    except Exception as e:
        return JsonResponse({
            "ok": False,
            "error": f"REC_DB uploaded, but summary refresh failed: {e}",
            "results": results,
        }, status=500)

    dsr_lines_body = dsrdb.render_dsr_line_summary_body()
    dsr_statistics_table = dsrdb.get_dsr_html_stat()

    return JsonResponse({
        "ok": True,
        "success": f"REC_DB uploaded: {len(results)} file(s)",
        "toast": {
            "title": "REC_DB upload",
            "message": f"Rows read: {total_rows_read}. Upserts: {total_upserts}.",
            "type": "success",
        },
        "results": results,
        "rows_read_total": total_rows_read,
        "upserts_attempted_total": total_upserts,
        "refreshed_lines": sorted(changed_lines),
        "dsr_lines_body": dsr_lines_body,
        "dsr_line_body_html": dsr_lines_body,
        "dsr_statistics_table": dsr_statistics_table,
    })


@require_POST
@login_required
@log_action("click_on_dsr", object_type="DSR")
def rov_dsr_line_click(request):
    user_settings = getattr(request.user, "usersettings", None)
    if not user_settings or not user_settings.active_project:
        return JsonResponse({"error": "No active project"}, status=400)

    line = request.POST.get("line")
    if not line:
        return JsonResponse({"error": "Missing line"}, status=400)

    try:
        line = int(line)
    except ValueError:
        return JsonResponse({"error": "Line must be integer"}, status=400)

    project = user_settings.active_project
    pdsr=DSRDB(project.db_path)
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")
    if project.can_edit(request.user):
        pdsr.set_dsr_line_clicked(line)
    

    return JsonResponse({
        "status": "ok",
        "line": line
    })
@require_POST
@login_required
@log_action("read_bbox_header", object_type="BBOX")
def read_bbox_headers(request):
    """This function take csv file from POST and read headers from the top and return list of them"""
    pass
@require_POST
@login_required
@log_action("save_cfg", object_type="CFG")
def save_bbox_config(request):
    try:
        user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
        if not user_settings or not user_settings.active_project:
            return JsonResponse({"error": "No active project"}, status=400)
        project = user_settings.active_project
        if not project:
            # No active project → go to project list
            return redirect("projects")
        if not project.can_edit(request.user):
            raise PermissionDenied
        dsrd = DSRDB(project.db_path)

        cfg_name = request.POST.get("layer_name", "").strip()
        vessel_name = request.POST.get("vessel_name", "").strip()
        rov1_name = request.POST.get("rov1_name", "").strip()
        rov2_name = request.POST.get("rov2_name", "").strip()
        gnss1_name = request.POST.get("gnss1_name", "").strip()
        gnss2_name = request.POST.get("gnss2_name", "").strip()
        mru1_name = request.POST.get("mru1_name", "").strip()
        mru2_name = request.POST.get("mru2_name", "").strip()
        mru3_name = request.POST.get("mru3_name", "").strip()
        Depth1_name = request.POST.get("Depth1_name", "").strip()
        Depth2_name = request.POST.get("Depth2_name", "").strip()


        mapping = json.loads(request.POST.get("mapping_json", "{}"))

        if not cfg_name:
            return JsonResponse({"error": "Config Name is required"}, status=400)

        if not mapping:
            return JsonResponse({"error": "No field mapping provided"}, status=400)

        # Save config only (no CSV)
        # pdb.save_bbox_config(
        #   name=cfg_name,
        #   vessel=vessel_name,
        #   rov1=rov1_name,
        #   rov2=rov2_name,
        #   gnss1=gnss1_name,
        #   gnss2=gnss2_name,
        #   mapping=mapping,
        # )
        cfg_id = dsrd.save_bbox_config(
            name=cfg_name,
            vessel_name=vessel_name,
            rov1_name=rov1_name,
            rov2_name=rov2_name,
            gnss1_name=gnss1_name,
            gnss2_name=gnss2_name,
            mru1_name=mru1_name,
            mru2_name=mru2_name,
            mru3_name=mru3_name,
            depth1_name=Depth1_name,
            depth2_name=Depth2_name,
            mapping=mapping,
            # SWL PREPLOT BBOX KEEP DEFAULT V1
            is_default=any(c["name"] == cfg_name and c["is_default"]
                           for c in dsrd.get_bbox_configs_list()),
        )
        return JsonResponse({"ok": True, "message": "BlackBox config saved", "toast": {"title": "Default BBox config", "message": "Default configuration updated.", "type": "success"}})

    except Exception as e:
        return JsonResponse({"error": str(e)}, status=500)
@require_POST
@login_required
@log_action("set_cfg", object_type="CFG")
def set_default_bbox_config(request):
    try:
        user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
        if not user_settings or not user_settings.active_project:
            return JsonResponse({"error": "No active project"}, status=400)
        project = user_settings.active_project
        if not project:
            # No active project → go to project list
            return redirect("projects")
        if not project.can_edit(request.user):
            raise PermissionDenied
        id = request.POST["id"]
        dsrd = DSRDB(project.db_path)
        dsrd.set_bbox_config_default(id)
        return JsonResponse({"ok": True, "message": "BlackBox config saved"})


    except Exception as e:
        return JsonResponse({"error": str(e)}, status=500)
@require_POST
@login_required
@log_action("delete_dsr", object_type="DSR")
def delete_selected_dsr_lines(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_edit(request.user):
        raise PermissionDenied

    try:
        payload = json.loads(request.body.decode("utf-8"))
        lines = payload.get("lines", [])
        mode = payload.get("mode", "all")
        lines = [int(x) for x in lines if str(x).strip()]
    except Exception:
        return JsonResponse({"ok": False, "error": "Invalid JSON"}, status=400)

    if not lines:
        return JsonResponse({"ok": False, "error": "No lines selected"}, status=400)

    if mode not in ("all", "recdb", "sm"):
        return JsonResponse({"ok": False, "error": f"Invalid delete mode: {mode}"}, status=400)

    dsrdb = DSRDB(project.db_path)
    placeholders = ",".join("?" for _ in lines)

    try:
        with dsrdb._connect() as conn:
            conn.execute("PRAGMA busy_timeout = 120000")
            conn.execute("BEGIN IMMEDIATE")

            if mode == "all":
                conn.execute(f"DELETE FROM DSR WHERE Line IN ({placeholders})", lines)
                conn.execute(f"DELETE FROM REC_DB WHERE Line IN ({placeholders})", lines)

            elif mode == "recdb":
                conn.execute(f"DELETE FROM REC_DB WHERE Line IN ({placeholders})", lines)

            elif mode == "sm":
                SM_NULL_COLS = [
                    "Area", "RemoteUnit", "AUQRCode", "AURFID", "CUSerialNumber",
                    "Status", "DeploymentType", "StartTimeEpoch", "StartTimeUTC",
                    "DeployTimeEpoch", "DeployTimeUTC", "PickupTimeEpoch",
                    "PickupTimeUTC", "StopTimeEpoch", "StopTimeUTC", "SPSX", "SPSY",
                    "SPSZ", "ActualX", "ActualY", "ActualZ", "Deployed", "PickedUp",
                    "Archived", "DeviceID", "BinID", "ExpectedTraces",
                    "CollectedTraces", "DownloadedDatainMB", "ExpectedDatainMB",
                    "DownloadError",
                ]
                existing_cols = {
                    r["name"] for r in conn.execute("PRAGMA table_info(DSR)").fetchall()
                }
                cols = [c for c in SM_NULL_COLS if c in existing_cols]
                if cols:
                    set_null = ", ".join(f"{c}=NULL" for c in cols)
                    conn.execute(f"UPDATE DSR SET {set_null} WHERE Line IN ({placeholders})", lines)

            conn.commit()

        # refresh summaries after delete
        try:
            dsrdb.refresh_dsr_line_summary_lines(lines=lines)
        except Exception:
            dsrdb.ensure_dsr_line_summary_ready()

        dsr_lines_body = dsrdb.render_dsr_line_summary_body()
        dsr_statistics_table = dsrdb.get_dsr_html_stat()

        return JsonResponse({
            "ok": True,
            "success": f"Mode '{mode}' applied to {len(lines)} line(s).",
            "toast": {
                "title": "Delete DSR lines",
                "message": f"Mode '{mode}' applied to {len(lines)} line(s).",
                "type": "success",
            },
            "lines": lines,
            "mode": mode,
            "dsr_lines_body": dsr_lines_body,
            "dsr_statistics_table": dsr_statistics_table,
        })

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)
@login_required
@require_POST
@log_action("delete_bbox", object_type="BBOX")
def delete_bbox_files(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied
    try:
        payload = json.loads(request.body)
        ids = payload.get("ids", [])

        if not ids:
            return JsonResponse({"ok": False, "error": "No IDs"})

        placeholders = ",".join("?" for _ in ids)
        dsrdb=DSRDB(project.db_path)
        with dsrdb._connect() as conn:
            cursor=conn.cursor()
            cursor.execute("PRAGMA foreign_keys = ON;")
            cursor.execute("BEGIN IMMEDIATE")
            for table in ("BlackBox_FileStats","BlackBox","SWL_ROV_BBoxImports"):
                if cursor.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                    cursor.execute(f"DELETE FROM {table} WHERE File_FK IN ({placeholders})", ids)
            cursor.execute(f"DELETE FROM main.BlackBox_Files WHERE ID IN ({placeholders})", ids)
            conn.commit()
        bbox_file_tbody = dsrdb.get_bbox_file_table()
        return JsonResponse({"ok": True,
                             "deleted": len(ids),
                             "toast": {"title": "Delete BBOX files", "message": f"Deleted {len(ids)} file(s).", "type": "success"},
                             "bbox_file_tbody": bbox_file_tbody})

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)
@require_POST
@login_required
@log_action("bbox_click", object_type="BBOX")
def bbox_file_selected(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        payload = json.loads(request.body or "{}")

        file_id = int(payload.get("file_id") or 0)
        file_name = payload.get("file_name") or ""
        plot_key = payload.get("plot_key") or "gnss_qc"

        if not file_id and not file_name:
            return JsonResponse(
                {"ok": False, "error": "No file_id / file_name"},
                status=400,
            )

        bbgr = BlackBoxGraphics(project.db_path)

        from rov.rov_optimization import file_identity
        with bbgr._connect() as conn:
            file_details = file_identity(conn,file_id,file_name)
        file_id, file_name = file_details["FileID"], file_details["FileName"]

        if plot_key == "pitch_roll":
            from rov.bbox_attitude_qc import load_attitude_data
            data = load_attitude_data(bbgr, file_name=file_name, file_id=file_id)
        else:
            data = bbgr.load_bbox_data(
                file_ids=[file_id],
            )

        if data is None or data.empty:
            return JsonResponse(
                {"ok": False, "error": "No BlackBox data found for selected file"},
                status=404,
            )

        if plot_key == "gnss_qc":
            # SWL_BBOX_GNSS_INS_LINKED_v1
            from rov.bbox_gnss_ins_linked import build_gnss_qc_layout
            fig = build_gnss_qc_layout(
                data, file_name=file_name,
                gnss1_label=file_details.get("gnss1_name"),
                gnss2_label=file_details.get("gnss2_name"),
            )

        elif plot_key == "gnss_delta":
            fig = bbgr.bokeh_gnss12_dxdy_ellipse(
                compact_layout=True,
                data=data,
                title="GNSS Antenna Difference",
                color_by="range",
                hist_bins=80,
                max_points=80000,
                is_show=False,
                return_json=False,
            )

        elif plot_key == "hdop":
            # SWL_BBOX_LINKED_QC_v1
            from rov.bbox_linked_qc import build_dop_layout
            fig = build_dop_layout(data, file_name=file_name)

        elif plot_key == "rovs_depths":
            from rov.bbox_depth_linked_qc import build_depth_layout
            fig = build_depth_layout(
                data, file_name=file_name, diff_threshold=10,
            )

        elif plot_key == "vessel_sog":
            from rov.bbox_linked_qc import build_motion_layout
            fig = build_motion_layout(data, "SOG", file_name=file_name)

        elif plot_key in ("vessel_cog", "vessel_hdg"):
            from rov.bbox_linked_qc import build_motion_layout
            metric = "COG" if plot_key == "vessel_cog" else "HDG"
            fig = build_motion_layout(data, metric, file_name=file_name)

        elif plot_key == "pitch_roll":
            # SWL_BBOX_PITCH_ROLL_v1
            from rov.bbox_attitude_qc import build_pitch_roll_layout
            fig = build_pitch_roll_layout(data, file_name=file_name)

        elif plot_key == "cog_vs_hdg":
            fig = bbgr.boke_cog_hdg_timeseries_all(
                df=data,
                is_show=False,
            )

        else:
            return JsonResponse(
                {"ok": False, "error": f"Unknown plot_key: {plot_key}"},
                status=400,
            )

        return JsonResponse({
            "ok": True,
            "plot_key": plot_key,
            "item": json_item(fig),
        })

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)

@require_GET
@login_required
@log_action("loaf_cfg", object_type="CFG")
def bbox_configs_list(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    dsrdb = DSRDB(project.db_path)
    rows = dsrdb.get_bbox_configs_list()  # you already have this

    # For datalist we only need names (and maybe default marker)
    return JsonResponse({
        "ok": True,
        "configs": rows,  # each: {id,name,is_default,rov1_name,...}
    })
@require_GET
@login_required
def bbox_config_detail(request, config_id: int):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    dsrdb = DSRDB(project.db_path)

    # header fields (from list)
    all_cfgs = dsrdb.get_bbox_configs_list()
    cfg = next((c for c in all_cfgs if int(c["id"]) == int(config_id)), None)
    if not cfg:
        return JsonResponse({"ok": False, "error": "Config not found"}, status=404)

    # mapping rows (FieldName -> FileColumn)
    mapping = dsrdb.get_bbox_config_mapping(config_id)

    return JsonResponse({
        "ok": True,
        "config": cfg,
        "mapping": mapping,  # {"VesselEasting":"IP E ...", ...}
    })
@require_POST
@login_required
def read_bbox_headers(request):
    """
    Read CSV headers from uploaded BlackBox CSV (in memory).
    Returns headers + <option> HTML for mapping selects.
    """
    f = request.FILES.get("csv_file")
    if not f:
        return JsonResponse({"ok": False, "error": "No CSV file provided"}, status=400)

    try:
        raw = f.read()
        try:
            text = raw.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = raw.decode("cp1252", errors="ignore")

        # detect separator from first line
        first_line = text.splitlines()[0] if text else ""
        if "," in first_line and first_line.count(",") >= first_line.count("\t"):
            sep = ","
        elif "\t" in first_line:
            sep = "\t"
        else:
            sep = None  # auto / whitespace

        from io import StringIO
        import pandas as pd

        df = pd.read_csv(
            StringIO(text),
            sep=sep,
            nrows=0,
            engine="python",
        )

        headers = [str(c).strip() for c in df.columns if str(c).strip()]
        if not headers:
            return JsonResponse({"ok": False, "error": "No headers found"}, status=400)

        options = ['<option value="">— Select column —</option>']
        options += [f'<option value="{h}">{h}</option>' for h in headers]

        return JsonResponse({
            "ok": True,
            "headers": headers,
            "options_html": "\n".join(options),
        })

    except Exception as e:
        return JsonResponse(
            {"ok": False, "error": f"Failed to read CSV headers: {e}"},
            status=500,
        )
@require_POST
@login_required
@log_action("sm_export", object_type="SM")
def dsr_export_sm(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    dsrdb = DSRDB(project.db_path)

    try:
        payload = json.loads(request.body.decode("utf-8"))
    except Exception:
        return JsonResponse({"ok": False, "error": "Invalid JSON"}, status=400)

    mode = (payload.get("mode") or "day").strip().lower()
    status = (payload.get("status") or "deployed").strip().lower()
    depth_mode = (payload.get("depth_mode") or "neg").strip().lower()
    fmt = (payload.get("format") or "z_nodes").strip().lower()
    rovs = payload.get("rovs") or []
    filename = (payload.get("filename") or "").strip()

    always_primary_deployment = bool(
        payload.get("always_primary_deployment", True)
    )

    line_from = (payload.get("line_from") or "").strip()
    line_to = (payload.get("line_to") or "").strip()
    station_from = (payload.get("station_from") or "").strip()
    station_to = (payload.get("station_to") or "").strip()

    has_line_station_filter = any([
        line_from,
        line_to,
        station_from,
        station_to,
    ])

    if status not in ("deployed", "recovered"):
        return JsonResponse({"ok": False, "error": "Invalid status"}, status=400)

    if fmt not in ("z_nodes", "mass_nodes"):
        return JsonResponse({"ok": False, "error": "Invalid format"}, status=400)

    if depth_mode not in ("neg", "abs"):
        return JsonResponse({"ok": False, "error": "Invalid depth_mode"}, status=400)

    if not isinstance(rovs, list) or not rovs:
        return JsonResponse({"ok": False, "error": "Select at least one ROV"}, status=400)

    for label, value in {
        "Line from": line_from,
        "Line to": line_to,
        "Station from": station_from,
        "Station to": station_to,
    }.items():
        if value and not value.isdigit():
            return JsonResponse(
                {"ok": False, "error": f"{label} must be a number"},
                status=400,
            )

    export_type = 0 if status == "deployed" else 1
    export_abs = 1 if depth_mode == "abs" else 0
    zexp = 1 if fmt == "z_nodes" else 0

    sm_folder = project.export_sm

    if not sm_folder:
        return JsonResponse({"ok": False, "error": "SM folder not configured"}, status=400)

    ts_from = None
    ts_to = None
    first_day = None
    last_day = None

    if mode == "day":
        first_day = (payload.get("day") or "").strip()

        if not first_day and not has_line_station_filter:
            return JsonResponse(
                {"ok": False, "error": "Missing day or Line/Station filter"},
                status=400,
            )

    elif mode == "interval":
        dt_from = (payload.get("from") or "").strip()
        dt_to = (payload.get("to") or "").strip()

        if (not dt_from or not dt_to) and not has_line_station_filter:
            return JsonResponse(
                {"ok": False, "error": "Missing from/to or Line/Station filter"},
                status=400,
            )

        if dt_from and dt_to:
            def _norm_dt(s: str) -> str:
                s = s.replace("T", " ")
                if len(s) == 16:
                    s += ":00"
                return s

            ts_from = _norm_dt(dt_from)
            ts_to = _norm_dt(dt_to)

            first_day = dt_from[:10]
            last_day = dt_to[:10]

    else:
        return JsonResponse({"ok": False, "error": "Invalid export mode"}, status=400)

    result = dsrdb.export_dsr_to_sm(
        first_day=first_day,
        last_day=last_day,
        rovs=rovs,
        export_type=export_type,
        export_abs=export_abs,
        zexp=zexp,
        output_dir=sm_folder,
        mark_exported=True,
        ts_from=ts_from,
        ts_to=ts_to,
        always_primary_deployment=always_primary_deployment,
        line_from=line_from,
        line_to=line_to,
        station_from=station_from,
        station_to=station_to,
        filename=filename,
    )

    if "error" in result:
        return JsonResponse({"ok": False, "error": result["error"]}, status=400)

    return JsonResponse({
        "ok": True,
        "message": "DSR successfully exported to SM format.",
        "file": result.get("success"),
        "filename": result.get("filename"),
        "rows": int(result.get("rows", 0)),
        "mode": result.get("mode"),
        "always_primary_deployment": result.get("always_primary_deployment"),
    })
@require_POST
@login_required
def dsr_rovs_for_timeframe(request):
    try:
        payload = json.loads(request.body.decode("utf-8"))
    except Exception:
        return JsonResponse({"error": "Invalid JSON"}, status=400)

    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    mode = (payload.get("mode") or "day").strip().lower()
    status = (payload.get("status") or "deployed").strip().lower()

    line_from = (payload.get("line_from") or "").strip()
    line_to = (payload.get("line_to") or "").strip()
    station_from = (payload.get("station_from") or "").strip()
    station_to = (payload.get("station_to") or "").strip()

    if status not in ("deployed", "recovered"):
        return JsonResponse({"error": "Invalid status"}, status=400)

    for label, value in {
        "Line from": line_from,
        "Line to": line_to,
        "Station from": station_from,
        "Station to": station_to,
    }.items():
        if value and not value.isdigit():
            return JsonResponse({"error": f"{label} must be a number"}, status=400)

    try:
        dsrdb = DSRDB(project.db_path)

        rovs = dsrdb.get_rovs_for_timeframe(
            mode=mode,
            status=status,
            day=payload.get("day"),
            dt_from=payload.get("from"),
            dt_to=payload.get("to"),
            line_from=line_from,
            line_to=line_to,
            station_from=station_from,
            station_to=station_to,
        )

        return JsonResponse({
            "ok": True,
            "rovs": rovs,
            "count": len(rovs),
        })

    except Exception as e:
        return JsonResponse(
            {"error": f"Failed to load ROV list: {e}"},
            status=500,
        )
@require_POST
@login_required
def select_prod_day(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    try:
        payload = json.loads(request.body.decode("utf-8"))
        day = (payload.get("day") or "").strip()
        if not day:
            return JsonResponse({"error": "Missing day"}, status=400)
    except Exception:
        return JsonResponse({"error": "Invalid JSON"}, status=400)
    dsrdb = DSRDB(project.db_path)
    deploy_rows = dsrdb.get_daily_recovery(date=day,view_name="Daily_Deployment")
    rec_rows = dsrdb.get_daily_recovery(date=day,view_name="Daily_Recovery")
    html = render_to_string("rov/partials/daily_production_tables.html",
                     {"deploy_rows": deploy_rows, "rec_rows": rec_rows})
    return JsonResponse({
        "html": html,
        "deploy_count": len(deploy_rows),
        "recovery_count": len(rec_rows),
    })
@require_POST
@login_required
def select_sm_day(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse(
            {
                "ok": False,
                "error": "No active project",
            },
            status=400,
        )

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        payload = json.loads(request.body.decode("utf-8"))
        day = str(payload.get("day") or "").strip()

        if not day:
            return JsonResponse(
                {
                    "ok": False,
                    "error": "Missing day",
                },
                status=400,
            )

    except Exception:
        return JsonResponse(
            {
                "ok": False,
                "error": "Invalid JSON",
            },
            status=400,
        )

    try:
        dsrdb = DSRDB(project.db_path)

        # ---------------- Deployment ----------------
        deploy_rows = dsrdb.get_daily_sm_comparison(
            date=day,
            day_field="Day",
        )

        # ---------------- Recovery ------------------
        recovery_rows = dsrdb.get_daily_sm_comparison(
            date=day,
            day_field="Day1",rov_field="ROV1"
        )

        deployment_html = render_to_string(
            "rov/partials/sm_daily_table.html",
            {
                "sm_rows": deploy_rows,
                "mode": "Deployment",
            },
            request=request,
        )

        recovery_html = render_to_string(
            "rov/partials/sm_daily_table.html",
            {
                "sm_rows": recovery_rows,
                "mode": "Recovery",
            },
            request=request,
        )

        return JsonResponse(
            {
                "ok": True,

                "deployment_html": deployment_html,
                "recovery_html": recovery_html,

                "deployment_count": len(deploy_rows),
                "recovery_count": len(recovery_rows),
            }
        )

    except Exception as ex:
        return JsonResponse(
            {
                "ok": False,
                "error": str(ex),
            },
            status=500,
        )

@require_POST
@login_required
def select_sm_line(request):
    user_settings, _ = UserSettings.objects.get_or_create(
        user=request.user
    )
    project = user_settings.active_project

    if not project:
        return JsonResponse(
            {"ok": False, "error": "No active project"},
            status=400,
        )

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        payload = json.loads(request.body.decode("utf-8"))
        line = str(payload.get("line") or "").strip()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JsonResponse(
            {"ok": False, "error": "Invalid JSON"},
            status=400,
        )

    if not line:
        return JsonResponse(
            {"ok": False, "error": "Missing line"},
            status=400,
        )

    try:
        dsrdb = DSRDB(project.db_path)

        rows = dsrdb.get_sm_comparison_by_line(line=line)
        recovery_rows = dsrdb.get_sm_comparison_by_line(line=line,recovery=True)

        deployment_html = render_to_string(
            "rov/partials/sm_daily_table.html",
            {
                "sm_rows": rows,
                "mode": "Deployment",
                "selected_line": line,
            },
            request=request,
        )

        recovery_html = render_to_string(
            "rov/partials/sm_daily_table.html",
            {
                "sm_rows": recovery_rows,
                "mode": "Recovery",
                "selected_line": line,
            },
            request=request,
        )

        return JsonResponse({
            "ok": True,
            "deployment_html": deployment_html,
            "recovery_html": recovery_html,
            "deployment_count": len(rows),
            "recovery_count": len(recovery_rows),
            "selected_line": line,
        })

    except Exception as exc:
        return JsonResponse(
            {"ok": False, "error": str(exc)},
            status=500,
        )
@require_POST
@login_required
def export_dsr_to_sps(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    dsrdb = DSRDB(project.db_path)
    pdb = ProjectDB(project.db_path)

    try:
        selected_lines = json.loads(request.POST.get("selected_lines", "[]"))

        if not selected_lines:
            return JsonResponse({"ok": False, "message": "No lines selected."}, status=400)

        export_header = request.POST.get("export_header") in ("1", "true", "on")
        use_seq = request.POST.get("use_seq") in ("1", "true", "on")
        use_line_seq = request.POST.get("use_line_seq") in ("1", "true", "on")
        use_line_fn = request.POST.get("use_line_fn") in ("1", "true", "on")

        seq = (request.POST.get("seq") or "01").strip()
        pcode = (request.POST.get("pcode") or "R1").strip()
        rov_export = request.POST.get("rov_export") or "0"
        sps_ver = request.POST.get("sps_ver") or "1"
        how_exp = request.POST.get("how_exp") or "2"
        xy_unit = (request.POST.get("xy_unit") or "m").strip().lower()
        z_unit = (request.POST.get("z_unit") or "m").strip().lower()

        export_dir = project.export_sps1 if sps_ver == "1" else project.export_sps21
        header_file_path = (
            f"{project.hdr_dir}/header1.txt"
            if sps_ver == "1"
            else f"{project.hdr_dir}/header2.txt"
        )

        if rov_export == "0":
            export_dir = f"{export_dir}/dep/"
        elif rov_export == "1":
            export_dir = f"{export_dir}/rec/"
        elif rov_export == "2":
            export_dir = f"{export_dir}/fb/"

        if not project.can_view(request.user):
            return JsonResponse({"ok": False, "message": "Permission denied."}, status=403)

        # SWL_SPS_DAY_NUMBERING_V1
        from .sps_timestamp import SPSTimestampError, resolve_sps_day_options
        try:
            sps_day_mode, sps_start_year = resolve_sps_day_options(
                request.POST.get("sps_day_mode"),
                (request.POST.get("sps_start_year") or "").strip(),
                pdb.get_main().start_project,
            )
        except SPSTimestampError as exc:
            return JsonResponse({"ok": False, "message": str(exc), "files": []}, status=400)

        result = dsrdb.export_dsr_lines_to_sps(
            export_dir=export_dir,
            selected_lines=selected_lines,
            header_file_path=header_file_path,
            export_header=export_header,
            pcode=pcode,
            sps_format=sps_ver,
            # SWL_SPS21_DEPTH_v1
            sps_point_depth=request.POST.get("sps_point_depth", "0.0"),
            # SWL_SPS21_INTEGER_DEPTH_v2
            sps_point_depth_mode=request.POST.get("sps_point_depth_mode", "standard"),
            kind=rov_export,
            use_seq=use_seq,
            use_line_seq=use_line_seq,
            seq=seq,
            how_exp=how_exp,
            line_code=pdb.get_main().line_code,
            use_line_code=use_line_fn,
            xy_unit=xy_unit,
            z_unit=z_unit,
            timestamp_source=(request.POST.get("timestamp_source") or "deployment").strip(),
            sps_start_year=sps_start_year,
            sps_day_mode=sps_day_mode,
            tide_scope=(request.POST.get("tide_scope") or "none").strip(),
            tide_time_source=(request.POST.get("tide_time_source") or "deployment").strip(),
            tide_confirm=request.POST.get("tide_confirm") in ("1", "true", "on"),
        )

        if not result.get("ok"):
            return JsonResponse(result, status=400)

        return JsonResponse({
            "ok": True,
            "message": (result.get("message", "SPS export completed.") +
                        (f" Day numbering: continuous (survey year {sps_start_year})."
                         if sps_day_mode == "continuous" else
                         " Day numbering: calendar-year reset (client convention)."
                         if sps_day_mode == "calendar" else "") +
                        (" Project-specific automatic Point Depth used (decimal to 99; integer above 99)."
                         if sps_ver == "2" and request.POST.get("sps_point_depth_mode") == "integer_total" else "")),
            "files": result.get("files", []),
            "tide": result.get("tide", {}),
            "meta": {
                "export_header": export_header,
                "use_seq": use_seq,
                "use_line_seq": use_line_seq,
                "seq": seq,
                "pcode": pcode,
                "rov_export": rov_export,
                "sps_ver": sps_ver,
                "how_exp": how_exp,
                "xy_unit":xy_unit,
                "z_unit":z_unit,
                "unit_factor": result.get("unit_factor"),
                "sps_day_mode": sps_day_mode,
                "sps_start_year": sps_start_year,
            },
        })

    except Exception as e:
        return JsonResponse({"ok": False, "message": str(e)}, status=500)
@require_POST
@login_required
def dsr_line_onclick (request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    return JsonResponse({"ok":"ok"})
@require_POST
@login_required
def load_battery_life_map(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
       return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    pdb=ProjectDB(project.db_path)
    pdb.update_days_in_water()

    map_plot = DSRMapPlots(project.db_path,default_epsg=pdb.get_main().epsg)
    rp_data = map_plot.read_rp_preplot()
    dsr_data = map_plot.read_dsr()
    rec_db_data = map_plot.read_recdb()
    layers=[
        dict(
            name="Battery Life",
            df='dsr',
            x_col="PrimaryEasting",
            y_col="PrimaryNorthing",
            marker="circle",
            size=6,
            alpha=0.9,
            color_col="TodayDaysInWater",  # categorical color mapping
            bins=8,  # number of bins
            bin_method="equal",  # "equal" or "quantile"
            include_lowest=True,
            palette="Turbo256",
            where="ROV1.isna() or ROV1.str.strip() == ''",  # filter: ROV is empty
        ),
    ]
    bl_map = progress_map = map_plot.make_map_multi_layers(
        rp_df=rp_data,  # your RPPreplot dataframe
        dsr_df=dsr_data,  # your DSR dataframe
        rec_db_df=rec_db_data,
        title="BATTERY LIFE MAP",
        layers=layers,
        show_preplot=True,
        show_shapes=True,
        show_tiles=True,  # if using mercator tiles
    )
    bl_json_map = json_item(bl_map)
    return JsonResponse({"ok": True, "map": bl_json_map})
@require_POST
@login_required
def load_battery_rest_days_map(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
       return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    data = json.loads(request.body)

    max_days = int(data.get("max_days_in_water", 130))
    bins_number = int(data.get("bins_number", 8))
    pdb=ProjectDB(project.db_path)
    pdb.update_days_in_water()


    map_plot = DSRMapPlots(project.db_path,default_epsg=pdb.get_main().epsg)
    rp_data = map_plot.read_rp_preplot()
    dsr_data = map_plot.read_dsr()
    dsr_data['RemDays'] = max_days - dsr_data["TodayDaysInWater"]
    rec_db_data = map_plot.read_recdb()
    layers=[
        dict(
            name="Remaining battery life (days).",
            df='dsr',
            x_col="PrimaryEasting",
            y_col="PrimaryNorthing",
            marker="circle",
            size=6,
            alpha=0.9,
            color_col='RemDays',  # categorical color mapping
            bins=bins_number,  # number of bins
            bin_method="equal",  # "equal" or "quantile"
            include_lowest=True,
            palette="Turbo256",
            where="ROV1.isna() or ROV1.str.strip() == ''",  # filter: ROV is empty
        ),
    ]
    bl_map = progress_map = map_plot.make_map_multi_layers(
        rp_df=rp_data,  # your RPPreplot dataframe
        dsr_df=dsr_data,  # your DSR dataframe
        rec_db_df=rec_db_data,
        title="Remaining battery life (days).",
        layers=layers,
        show_preplot=True,
        show_shapes=True,
        show_tiles=True,  # if using mercator tiles
    )
    bl_json_map = json_item(bl_map)
    return JsonResponse({"ok": True, "map": bl_json_map})
@login_required
@require_POST
def load_dsr_historgram (request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    payload = json.loads(request.body.decode("utf-8"))
    bins = int(payload.get("bins", 40))
    max_offset = int(payload.get("max_offset", 150))
    kde = bool(payload.get("kde", True))
    std = bool(payload.get("std", True))
    is_show = bool(payload.get("is_show", True))

    pdb=ProjectDB(project.db_path)
    dsr_plot = DSRMapPlots(project.db_path, default_epsg=pdb.get_main().epsg, use_tiles=True)
    rp_data = dsr_plot.read_rp_preplot()
    dsr_data = dsr_plot.read_dsr()
    dsr_data = dsr_plot.add_inline_xline_offsets(
        dsr_data, rp_data,
        from_xy=("PreplotEasting", "PreplotNorthing"),
        to_xy=("PrimaryEasting", "PrimaryNorthing"),
        out_prefix="Pri"
    )
    dsr_data = dsr_plot.add_inline_xline_offsets(
        dsr_data, rp_data,
        from_xy=("PreplotEasting", "PreplotNorthing"),
        to_xy=("SecondaryEasting", "SecondaryNorthing"),
        out_prefix="Pri"
    )
    hist = dsr_plot.build_offsets_histograms_by_rov(
        dsr_data,
        rov_col="ROV",
        inline_col="PriOffInline",
        xline_col="PriOffXline",
        radial_col="RangetoPrePlot",
        bins=bins,
        show_mean_line=True,
        title_prefix="Offsets",
        is_show=False,
        json_import=False,
        target_id="dsr_offsets_hist",
        max_offset=max_offset,
    )

    return JsonResponse({"ok": True, "hist": json_item(hist)})
@require_POST
@login_required
def load_min_max_line_qc(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
       return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    pdb=ProjectDB(project.db_path)
    pdb.update_days_in_water()

    map_plot = DSRMapPlots(project.db_path,default_epsg=pdb.get_main().epsg)
    line_sum = map_plot.read_line_summary()
    line_qc_plot = map_plot.build_line_summary_qc_grid(df=line_sum,json_export=False,is_show=False)
    return JsonResponse({"ok": True, "line_qc_plot": json_item(line_qc_plot)})

@require_POST
@login_required
@log_action("Plot bbox graph for selected file", object_type="BBOX")
def bbox_plot_item(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        payload = json.loads(request.body or "{}")

        file_id = int(payload.get("file_id") or 0)
        file_name = (payload.get("file_name") or "").strip()
        plot_key = (payload.get("plot_key") or "").strip()

        # SWL_BBOX_DEPTH_FILTER_v1
        rov_qc_options = {}
        if plot_key in ("rov1_ins_usbl", "rov2_ins_usbl", "rov_ins_usbl_time"):
            from rov.bbox_depth_filter import options_from_payload
            try:
                epsg = ProjectDB(project.db_path).get_main().epsg if payload.get("reject_invalid_utm") else None
                rov_qc_options = options_from_payload(payload, epsg)
            except ValueError as exc:
                return JsonResponse({"ok": False, "error": str(exc)}, status=400)

        if not plot_key:
            return JsonResponse({"ok": False, "error": "Missing plot_key"}, status=400)

        if not file_id and not file_name:
            return JsonResponse({"ok": False, "error": "No file_id / file_name"}, status=400)

        bbgr = BlackBoxGraphics(project.db_path)

        from rov.rov_optimization import file_identity
        with bbgr._connect() as conn:
            file_details = file_identity(conn,file_id,file_name)
        file_id, file_name = file_details["FileID"], file_details["FileName"]

        import hashlib
        with bbgr._connect() as conn:
            rev = None
            if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='SWL_ROV_BBoxImports'").fetchone():
                r = conn.execute("SELECT Sha256,MappingHash,Revision FROM SWL_ROV_BBoxImports WHERE File_FK=?",(file_id,)).fetchone()
                rev = tuple(r) if r else None
        cache_key = "bbox_v2_refstation:" + hashlib.sha256(repr((str(project.db_path),file_id,rev,file_details)).encode()).hexdigest()
        cached_data = None
        if rev is not None and plot_key != "pitch_roll":
            try:
                cached_data = cache.get(cache_key)
            except Exception:
                pass
        if plot_key == "pitch_roll":
            from rov.bbox_attitude_qc import load_attitude_data
            data = load_attitude_data(bbgr,file_id=file_id)
        elif cached_data is None:
            data = bbgr.load_bbox_data(file_ids=[file_id])
            if rev is not None:
                # Avoid over-large shared cache entries and repeated pickling.
                try:
                    payload_bytes = pickle.dumps(data,protocol=pickle.HIGHEST_PROTOCOL)
                    if len(payload_bytes) <= 16*1024*1024:
                        cache.set(cache_key,payload_bytes,timeout=300)
                except Exception:
                    pass
        else:
            data = pickle.loads(cached_data)

        if data is None or data.empty:
            return JsonResponse({
                "ok": False,
                "error": "No BlackBox data found for selected file",
            }, status=404)

        if plot_key == "gnss_qc":
            # SWL_BBOX_GNSS_INS_LINKED_v1
            from rov.bbox_gnss_ins_linked import build_gnss_qc_layout
            fig = build_gnss_qc_layout(
                data, file_name=file_name,
                gnss1_label=file_details.get("gnss1_name"),
                gnss2_label=file_details.get("gnss2_name"),
            )

        elif plot_key == "gnss_delta":
            fig = bbgr.bokeh_gnss12_dxdy_ellipse(
                compact_layout=True,
                data=data,
                title="GNSS Antenna Difference",
                color_by="range",
                hist_bins=80,
                max_points=80000,
                is_show=False,
                return_json=False,
            )

        elif plot_key == "rov1_ins_usbl":
            fig = bbgr.bokeh_rov_ins_usbl_dxdy_ellipse(
                compact_layout=True,
                data=data,
                pair="rov1",
                **rov_qc_options,
                title="ROV1 INS vs USBL Difference",
                color_by="range",
                hist_bins=80,
                max_points=80000,
                is_show=False,
                return_json=False,
            )

        elif plot_key == "rov2_ins_usbl":
            fig = bbgr.bokeh_rov_ins_usbl_dxdy_ellipse(
                compact_layout=True,
                data=data,
                pair="rov2",
                **rov_qc_options,
                title="ROV2 INS vs USBL Difference",
                color_by="range",
                hist_bins=80,
                max_points=80000,
                is_show=False,
                return_json=False,
            )

        # SWL_BBOX_INS_USBL_TIME_v1
        elif plot_key == "rov_ins_usbl_time":
            from rov.bbox_gnss_ins_linked import build_ins_usbl_layout
            fig = build_ins_usbl_layout(data, file_name=file_name, **rov_qc_options)

        elif plot_key == "hdop":
            # SWL_BBOX_LINKED_QC_v1
            from rov.bbox_linked_qc import build_dop_layout
            fig = build_dop_layout(data, file_name=file_name)

        elif plot_key == "rovs_depths":
            from rov.bbox_depth_linked_qc import build_depth_layout
            fig = build_depth_layout(
                data, file_name=file_name, diff_threshold=10,
            )

        elif plot_key == "vessel_sog":
            from rov.bbox_linked_qc import build_motion_layout
            fig = build_motion_layout(data, "SOG", file_name=file_name)

        elif plot_key in ("vessel_cog", "vessel_hdg"):
            from rov.bbox_linked_qc import build_motion_layout
            metric = "COG" if plot_key == "vessel_cog" else "HDG"
            fig = build_motion_layout(data, metric, file_name=file_name)

        elif plot_key == "pitch_roll":
            # SWL_BBOX_PITCH_ROLL_v1
            from rov.bbox_attitude_qc import build_pitch_roll_layout
            fig = build_pitch_roll_layout(data, file_name=file_name)

        elif plot_key == "cog_vs_hdg":
            fig = bbgr.boke_cog_hdg_timeseries_all(
                df=data,
                is_show=False,
            )

        else:
            return JsonResponse({
                "ok": False,
                "error": f"Unknown plot_key: {plot_key}",
            }, status=400)

        return JsonResponse({
            "ok": True,
            "plot_key": plot_key,
            "item": json_item(fig),
        })

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)


@require_POST
@login_required
def dsr_line_qc_plot_item(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        payload = json.loads(request.body or "{}")
        line = (payload.get("line") or "").strip()
        plot_key = (payload.get("plot_key") or "").strip()

        if not line or not plot_key:
            return JsonResponse({"ok": False, "error": "Missing line or plot_key"}, status=400)

        # You already have DSRLineGraphics class:
        g = DSRLineGraphics(project.db_path)
        pdb=ProjectDB(project.db_path)
        if project.can_edit(request.user):
            ldb_click = DSRDB(project.db_path)
            ldb_click.set_dsr_line_clicked(int(line))
        ldb=DSRDB(project.db_path)
        # Load df for this line (use your existing DB method)
        # Example: df = g.read_dsr_for_line(line)  (use your real function)
        df = g.line_df = g.read_dsr_for_line(line)
        # SWL GROUPED LINE QC V1
        from .line_qc_grouped import PLOT_KEYS, COMPARISONS, build_grouped_plot
        if plot_key in PLOT_KEYS:
            color_scheme = payload.get("color_scheme")
            if color_scheme not in ("light", "dark"):
                color_scheme = getattr(pdb.get_main(), "color_scheme", "light")
            # SWL FB RESPONSIVE V2
            if plot_key == "fbbullseye" and payload.get("fb_layout") == "responsive":
                from .line_qc_fb_bullseye import build_fb_bullseye_payload
                parts = build_fb_bullseye_payload(df,line,project.db_path,color_scheme)
                return JsonResponse({"ok": True, "plot_key": plot_key, **parts})
            heading = getattr(pdb.get_geometry(), "rl_heading", None) if plot_key in COMPARISONS else None
            layout = build_grouped_plot(
                g, ldb, df, line, plot_key, project.db_path, heading, color_scheme
            )
            return JsonResponse({"ok": True, "plot_key": plot_key, "item": json_item(layout)})
        # END SWL GROUPED LINE QC V1
        # SWL LINE QC DEPLOYMENT V1
        if plot_key in {"deplxyz", "deplpre"}:
            from .line_qc_offsets import build_deployment_qc_layout
            color_scheme = payload.get("color_scheme")
            if color_scheme not in ("light", "dark"):
                color_scheme = getattr(pdb.get_main(), "color_scheme", "light")
            geometry = pdb.get_geometry()
            layout = build_deployment_qc_layout(
                df=df, line=line, db_path=project.db_path,
                mode="xyz" if plot_key == "deplxyz" else "offsets",
                line_bearing=getattr(geometry, "rl_heading", None),
                color_scheme=color_scheme,
            )
            return JsonResponse({"ok": True, "plot_key": plot_key, "item": json_item(layout)})
        df['Primary_e95']= df['Sigma']*math.sqrt(5.991)
        df['Primary_n95']= df['Sigma1']*math.sqrt(5.991)
        df['Primary_z95']= df['Sigma4']*math.sqrt(5.991)  # <-- replace with YOUR method
        df['Secondary_e95'] = df['Sigma2'] * math.sqrt(5.991)
        df['Secondary_n95'] = df['Sigma3'] * math.sqrt(5.991)

        df['dX_primary'] = df['PreplotEasting'] - df['PrimaryEasting']
        df['dX_secondary'] = df['PreplotEasting'] - df['SecondaryEasting']

        df['dY_primary'] = df['PreplotNorthing'] - df['PrimaryNorthing']
        df['dY_secondary'] = df['PreplotNorthing'] - df['SecondaryNorthing']
        df['dX_primary1'] = df['PreplotEasting'] - df['PrimaryEasting1']
        df['dY_primary1'] = df['PreplotNorthing'] - df['PrimaryNorthing1']
        df['RangeToPreplotSecondary'] = np.sqrt(df['dX_secondary']**2+df['dY_secondary']**2)

        # Build ONE plot depending on tab requested
        if plot_key == "water":
            layout = g.bokeh_two_series_vs_station_with_diff_bar(
                df=df,
                title=f"Line {line} Water",
                x_col="Station",
                series1_col="PrimaryElevation",
                series2_col="SecondaryElevation",
                series1_label="PRIMARY DEPTH",
                series2_label="SECONDARY DEPTH",
                rov_col="ROV",
                line_col="Line",
                point_col="Point",
                ts_col="TimeStamp",
                y_label="Depth",
                diff_y_label="Primary - Secondary",
                diff_mode="series1_minus_series2",
                x_tick_step=2,
                json_return=False,
                is_show=False,
            )
            return JsonResponse({"ok": True, "plot_key": plot_key, "item": json_item(layout)})

        elif plot_key == "primsec":
            layout = g.bokeh_three_vbar_by_category_shared_x(df=df,
                                           rov_col="ROV",
                                           is_show=False,
                                           json_return=False,
                                           reverse_y_if_negative=False,
                                           y1_col="DeltaEprimarytosecondary",
                                           y2_col="DeltaNprimarytosecondary",
                                           y3_col="Rangeprimarytosecondary",
                                           title1="Δ Easting Primary(INS) to Secondary(USBL)",
                                           title2="Δ Northing Primary(INS) to Secondary(USBL)",
                                           title3="Radial Offset Primary(INS) to Secondary(USBL)",
                                           y1_label="ΔE",y2_label="ΔN",y3_label="Rad. Offset ",y_axis_label="Offset,m",
                                           p1_line1_col="dX_primary", p1_line2_col="dX_secondary",
                                           p2_line1_col="dY_primary", p2_line2_col="dY_secondary",
                                           p3_line1_col="RangetoPrePlot",
                                           p3_line2_col="RangeToPreplotSecondary",
                                           p1_line1_label='ΔX(Primary->Preplot)',
                                           p1_line2_label='ΔX(Secondary->Preplot)',
                                           p2_line1_label='ΔY(Primary->Preplot)',
                                           p2_line2_label='ΔY(Secondary->Preplot)',
                                           p3_line1_label='Range 2 Prep (Primary)',
                                           p3_line2_label='Range 2 Prep (Secondary)',
                                           )
            return JsonResponse({"ok": True, "plot_key": plot_key, "item": json_item(layout)})
        elif plot_key == "ellipse":
            layout = g.bokeh_three_vbar_by_category_shared_x(df=df,
                                           rov_col="ROV",
                                           is_show=False,
                                           json_return=False,
                                           reverse_y_if_negative=False,
                                           y1_col="Primary_e95",
                                           y2_col="Primary_n95",
                                           y3_col='Primary_z95',
                                           title1="σE → 95% Primary(INS)",
                                           title2="σN → 95% Primary(INS)",
                                           title3="σZ → 95% Primary(INS)",
                                           y1_label="σE",y2_label="σN",y3_label="σZ ",y_axis_label="Offset,m"
                                           )
            return JsonResponse({"ok": True, "plot_key": plot_key, "item": json_item(layout)})

        elif plot_key == "lineinfo":
            # For non-bokeh tab, return HTML
            max_sma = pdb.get_node_qc().max_sma
            warning_sma = pdb.get_node_qc().warning_sma
            max_rad_offset = pdb.get_node_qc().max_radial_offset
            html =render_to_string("rov/partials/dsr_single_line_tbody.html",{
                         "rows":df.itertuples(),
                         "max_sma": max_sma,
                         "warning_sma": warning_sma,
                         "max_rad_offset": max_rad_offset,
            })

            return JsonResponse({"ok": True,
                                 "plot_key": plot_key,
                                 "html": html})

        # placeholders for later tabs: "deplpre", "map", "xline", "timing", "3d"
        elif plot_key in {"delta"}:
            # example 1: if you already have a dataframe df_line
            layout = g.make_dxdy_primary_secondary_with_hists(
                df=df,
                dx_p_col="dX_primary",
                dy_p_col="dY_primary",
                dx_s_col="dX_secondary",
                dy_s_col="dY_secondary",
                line_col="Line",
                station_col="Station",
                rov_col="ROV",
                deploy_time_col="TimeStamp",
                range_to_preplot_col="RangeToPreplot",
                sma_col="SMA95",
                p_sma_e95_col="Primary_e95",
                p_sma_n95_col="Primary_n95",
                s_sma_e95_col="Secondary_e95",
                s_sma_n95_col="Secondary_n95",
                title=f"Line {line} - dX/dY Primary & Secondary",
                p_name="Primary",
                s_name="Secondary",
                red_radius_mode="max",
                red_is_show=True,
                display_radius_mode="p95",
                show_station_labels=True,
                max_station_labels=150,
                connect_pairs=True,
                show_pair_heatmap=True,
                show_worst_station=True,
                show_percentile_circles=True,
                show_colorbar=True,
                json_return=False,
            )
            return JsonResponse({"ok": True, "plot_key": plot_key,"item": json_item(layout)})
        elif plot_key == "deplpre":
            layout = g.deployment_offsets_vs_preplot(
                df=df,
                line=line,
                line_bearing = pdb.get_geometry().rl_heading,
                is_show=False,
                json_return=False,
            )
            return JsonResponse({
                "ok": True,
                "plot_key": plot_key,
                "item": json_item(layout)
            })
        elif plot_key == "timing":
            deploy_layout = g.graph_recover_time(
                df=df,
                line=line,
                is_deploy=True,
                is_show=False,
                json_return=False,
            )
            recover_layout = g.graph_recover_time(
                df=df,
                line=line,
                is_deploy=False,
                is_show=False,
                json_return=False,
            )
            return JsonResponse({
                "ok": True,
                "plot_key": plot_key,
                "items": [
                    json_item(deploy_layout),
                    json_item(recover_layout)
                ]
            })
        elif plot_key == "map":
            cfg = ldb.get_bbox_config_for_line(df)
            if cfg:
                config_id = cfg["config_id"]

                bbox_df = ldb.get_blackbox_for_line(
                    line=line,
                    config_id=config_id,
                    each_point=1
                )

                layout = g.plot_line_map(
                    df=df,
                    bbdata=bbox_df,
                    cfg_row=cfg,
                    line=line
                )
            return JsonResponse({
                "ok": True,
                "plot_key": plot_key,
                "item": json_item(layout)
            })
        elif plot_key == "noderec":
            layout = g.bokeh_three_vbar_by_category_shared_x(df=df,
                                                       rov_col="ROV1",
                                                       is_show=False,
                                                       json_return=False,
                                                       reverse_y_if_negative=False,
                                                       ts_col='TimeStamp1',
                                                       y1_col="DeployedtoRetrievedEasting",
                                                       y2_col="DeployedtoRetrievedNorthing",
                                                       y3_col='DeployedtoRetrievedRange',
                                                       title1="Δ Easting Primary(DEP) to Primary(REC)",
                                                       title2="Δ Northing Primary(DEP) to Primary(REC)",
                                                       title3="Δ Range Dep -> Rec",
                                                       y1_label="σE", y2_label="σN", y3_label="Rad offset ",
                                                       y_axis_label="Offset,m",
                                                       p1_line1_col="dX_primary", p1_line2_col="dX_primary1",
                                                       p2_line1_col="dY_primary", p2_line2_col="dY_primary1",
                                                       p3_line1_col="RangetoPrePlot", p3_line2_col="RangetoPrePlot1",
                                                       p1_line1_label='ΔX(Dep->Preplot)',
                                                       p1_line2_label='ΔX(Recp->Preplot)',
                                                       p2_line1_label='ΔY(Dep->Preplot)',
                                                       p2_line2_label='ΔY(Recp->Preplot)',
                                                       p3_line1_label='Range 2 Prep (Dep)',
                                                       p3_line2_label='Range 2 Prep (Rec)',)
            return JsonResponse({
                "ok": True,
                "plot_key": plot_key,
                "item": json_item(layout)
            })
        elif plot_key in {"recdbvsdep", "recdbvsrec"}:
            mg = DSRMapPlots(
                db_path=project.db_path,
                default_epsg=32615,
            )

            mode = "deployment" if plot_key == "recdbvsdep" else "recovery"

            layout = mg.bullseye_dsr_vs_recdb(
                lines=[int(line)],
                compare_mode=mode,
                color_by="ROV" if mode == "deployment" else "ROV1",
                max_offset=25,
                bins=50,
                point_size=7,
                plot_height=620,
                json_return=False,
                is_show=False,
            )

            return JsonResponse({
                "ok": True,
                "plot_key": plot_key,
                "item": json_item(layout),
            })

        return JsonResponse({"ok": False, "error": f"Unknown plot_key: {plot_key}"}, status=400)

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)
@login_required
@require_POST
@csrf_protect
def bbox_config_delete(request, config_id: int):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied
    dsr = DSRDB(project.db_path)                              # use your real init

    out = dsr.delete_bbox_config(int(config_id))
    status = 200 if out.get("ok") else 400
    return JsonResponse(out, status=status)
@login_required
@require_POST
@csrf_protect
def bbox_config_import_json(request):
    try:
        payload = json.loads(request.body.decode("utf-8-sig"))
    except Exception:
        return JsonResponse({"ok": False, "error": "Invalid JSON body"}, status=400)

    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied

    dsr = DSRDB(project.db_path)

    try:
        if not isinstance(payload, dict):
            return JsonResponse({"ok": False, "error": "Expected a JSON object"}, status=400)
        if "BBox_Configs_List" in payload or "BBox_Config" in payload:
            result = dsr.import_all_bbox_configs(str(project.export_dir), payload=payload)
            return JsonResponse(result, status=200 if result.get("ok") else 400)

        cfg = payload.get("config") or payload.get("Config")
        mapping = payload.get("mapping") or payload.get("Mapping")
        if not isinstance(cfg, dict):
            return JsonResponse({"ok": False, "error": "No configuration data found. If this file came from the old Export JSON button, recover the real bbox_configs.json from the project export folder."}, status=400)
        cfg = {str(k).lower(): v for k, v in cfg.items()}
        if mapping is None:
            mapping = cfg.get("mapping")
        name = (cfg.get("name") or "").strip()
        if not name:
            return JsonResponse({"ok": False, "error": "Config name is required"}, status=400)
        if not isinstance(mapping, dict) or not any(isinstance(v, str) and v.strip() for v in mapping.values()):
            return JsonResponse({"ok": False, "error": "No active field mappings in JSON"}, status=400)
        if any(not isinstance(k, str) or not k.strip() or (v is not None and not isinstance(v, str)) for k, v in mapping.items()):
            return JsonResponse({"ok": False, "error": "Invalid field mapping"}, status=400)

        cfg_id = dsr.save_bbox_config(
            name=name,
            vessel_name=(cfg.get("vessel_name") or cfg.get("Vessel_name") or "").strip(),
            rov1_name=(cfg.get("rov1_name") or "").strip(),
            rov2_name=(cfg.get("rov2_name") or "").strip(),
            gnss1_name=(cfg.get("gnss1_name") or "").strip(),
            gnss2_name=(cfg.get("gnss2_name") or "").strip(),
            mru1_name=(cfg.get("mru1_name") or "").strip(),
            mru2_name=(cfg.get("mru2_name") or "").strip(),
            mru3_name=(cfg.get("mru3_name") or "").strip(),
            depth1_name=(cfg.get("depth1_name") or cfg.get("Depth1_name") or "").strip(),
            depth2_name=(cfg.get("depth2_name") or cfg.get("Depth2_name") or "").strip(),
            mapping=mapping,
            is_default=str(cfg.get("is_default", cfg.get("isdefault", False))).lower() in ("true", "1"),
        )

        return JsonResponse({"ok": True, "config_id": cfg_id})

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=400)
@login_required
@require_GET
def bbox_config_export_all_json(request):
    # Use your real project DB path getter (same as other bbox endpoints)
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied
    dsr = DSRDB(project.db_path)
    data = dsr.export_all_bbox_configs(project.export_dir)
    return JsonResponse(data, status=200 if data.get("ok") else 400, json_dumps_params={"ensure_ascii": False, "indent": 2})
from django.views.decorators.http import require_POST

@login_required
@require_POST
def bbox_config_import_from_file(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied
    dsr = DSRDB(project.db_path)
    result = dsr.import_all_bbox_configs(str(project.export_dir))
    return JsonResponse(result, status=200 if result.get("ok") else 400)
@login_required
def bbox_config_export_to_file(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied
    dsr = DSRDB(project.db_path)

    result = dsr.export_all_bbox_configs_to_file()

    return JsonResponse(result)

@login_required
@log_action("recalc all bbox file stats", object_type="BBOX")
def recalc_all_bbox_file_stats(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied
    try:
        dsrdb = DSRDB(project.db_path)

        result = dsrdb.refresh_all_blackbox_file_stats()
        if isinstance(result, int):
            result = {"total_files": result, "recalculated": result, "skipped": 0, "errors": []}
        bbox_file_tbody = dsrdb.get_bbox_file_table()

        return JsonResponse({
            "success": True,
            "tbody": bbox_file_tbody,
            "total_files": result.get("total_files", 0),
            "recalculated": result.get("recalculated", 0),
            "skipped": result.get("skipped", 0),
            "errors": result.get("errors", []),
        })

    except Exception as e:
        return JsonResponse({
            "success": False,
            "error": str(e),
        }, status=500)
@login_required
@require_POST
@log_action("filter bbox files", object_type="BBOX")
def bbox_file_filter(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_edit(request.user):
        raise PermissionDenied

    try:
        payload = json.loads(request.body.decode("utf-8")) if request.body else {}
        vessel = (payload.get("vessel") or "").strip()
        start_day = (payload.get("start_day") or "").strip()
        end_day = (payload.get("end_day") or "").strip()

        dsrdb = DSRDB(project.db_path)
        bbox_file_tbody = dsrdb.get_bbox_file_table(
            vessel=vessel,
            start_day=start_day,
            end_day=end_day,
        )

        return JsonResponse({
            "ok": True,
            "bbox_file_tbody": bbox_file_tbody,
        })
    except Exception as e:
        return JsonResponse({
            "ok": False,
            "error": str(e),
        }, status=500)
@require_GET
@login_required
@log_action("load_recdb_preplot_histograms", object_type="REC_DB")
def load_recdb_preplot_histograms(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied

    try:
        bins = int(request.GET.get("bins", 60))
    except Exception:
        bins = 60

    max_offset = request.GET.get("max_offset")
    try:
        max_offset = float(max_offset) if max_offset not in (None, "", "none") else None
    except Exception:
        max_offset = None

    g = DSRLineGraphics(project.db_path)

    item = g.bokeh_recdb_histograms_all(
        bins=bins,
        max_offset=max_offset,
        qc_limits={
            "Inline": [-2, 2],
            "Xline": [-2, 2],
            "RangeToPreplot": [2, 5],
        },
        json_return=True,
    )

    return JsonResponse({"ok": True, "item": item}, safe=False)


@require_GET
@login_required
@log_action("load_recdb_primary_histograms", object_type="REC_DB")
def load_recdb_primary_histograms(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied

    try:
        bins = int(request.GET.get("bins", 60))
    except Exception:
        bins = 60

    max_offset = request.GET.get("max_offset")
    try:
        max_offset = float(max_offset) if max_offset not in (None, "", "none") else None
    except Exception:
        max_offset = None

    g = DSRLineGraphics(project.db_path)

    item = g.bokeh_recdb_primary_histograms_all(
        bins=bins,
        max_offset=max_offset,
        qc_limits={
            "dx": [-2, 2],
            "dy": [-2, 2],
            "RangeToPrimary": [2, 5],
        },
        json_return=True,
    )

    return JsonResponse({"ok": True, "item": item}, safe=False)
@require_GET
@login_required
@log_action("rov_dsr_rov_map_json", object_type="ROV_MAP")
def rov_dsr_rov_map_json(request, mode):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    dsrdb = DSRDB(project.db_path)
    epsg = dsrdb.pdb.get_main().epsg

    dsr_map_plot = DSRMapPlots(
        project.db_path,
        default_epsg=epsg,
        use_tiles=True,
    )

    line = request.GET.get("line")
    lines = [int(line)] if line and str(line).isdigit() else None

    try:
        layout = dsr_map_plot.make_dsr_rov_status_map(
            lines=lines,
            mode=mode,
            show_preplot=True,
            show_shapes=True,
            show_layers=True,
            is_show=False,
        )

        return JsonResponse({
            "ok": True,
            "item": json_item(layout, target=f"dsr-{mode}-rov-map"),
        })

    except Exception as e:
        return JsonResponse({
            "ok": False,
            "error": str(e),
        }, status=500)

@login_required
@log_action("rov_dsr_speed_heading_map_json", object_type="DSR_MAP")
def rov_dsr_speed_heading_map_json(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    line = request.GET.get("line")
    line = int(line) if line else None

    dsrdb = DSRDB(project.db_path)
    dsr_plot = DSRMapPlots(
        project.db_path,
        default_epsg=dsrdb.pdb.get_main().epsg,
        use_tiles=True,
    )

    item = dsr_plot.make_dsr_deploy_speed_heading_map(
        line=line,          # None = whole database
        solution_fk=1,
        jason_item=True,
        is_show=False,
    )

    return JsonResponse(item, safe=False)

@login_required
@log_action("rov_dsr_recovery_speed_heading_map_json", object_type="DSR_MAP")
def rov_dsr_recovery_speed_heading_map_json(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    line = request.GET.get("line")
    line = int(line) if line else None
    dsrdb = DSRDB(project.db_path)
    dsr_plot = DSRMapPlots(
        project.db_path,
        default_epsg=dsrdb.pdb.get_main().epsg,
        use_tiles=True,
    )
    item = dsr_plot.make_dsr_deploy_speed_heading_map(
        line=line,
        solution_fk=1,
        phase="recovery",
        jason_item=True,
        is_show=False,
    )
    return JsonResponse(item, safe=False)

@login_required
def rov_project_template_matrix_html(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({
            "ok": False,
            "error": "No active project",
        }, status=400)

    try:
        ptdb = ProjectTemplateDB(project.db_path)
        sl_order_mode = request.GET.get(
            "sl_order_mode",
            "custom_split",
        )

        sl_split_value = request.GET.get(
            "sl_split_value",
            17721,
        )

        left_group_order = request.GET.get(
            "left_group_order",
            "desc",
        )

        right_group_order = request.GET.get(
            "right_group_order",
            "desc",
        )
        matrix_data = ptdb.visual_offset_status_table_data()
        """
        matrix_data = ptdb.visual_offset_status_table_data(
            sl_order_mode=sl_order_mode,
            sl_split_value=sl_split_value,
            left_group_order=left_group_order,
            right_group_order=right_group_order,
        )
        """
        html = render_to_string(
            "baseproject/partials/project_template_status_matrix.html",
            matrix_data,
            request=request,
        )

        return JsonResponse({
            "ok": True,
            "html": html,
            "sl_count": matrix_data.get("sl_count", 0),
            "rline_count": matrix_data.get("rline_count", 0),
        })

    except Exception as exc:
        return JsonResponse({
            "ok": False,
            "error": str(exc),
        }, status=500)
@login_required
@log_action("load REC_DB bullseye QC plot", object_type="REC_DB")
def recdb_bullseye_qc_json(request, mode="deployment"):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    mode = (mode or "deployment").lower().strip()

    if mode not in ("deployment", "recovery"):
        return JsonResponse({"ok": False, "error": "Invalid mode."}, status=400)

    plots = DSRMapPlots(
        db_path=project.db_path,
        default_epsg=32615,
    )

    item = plots.bullseye_dsr_vs_recdb(
        compare_mode=mode,
        color_by="ROV",
        max_offset=float(request.GET.get("max_offset", 20)),
        bins=int(request.GET.get("bins", 100)),
        point_size=int(request.GET.get("point_size", 7)),
        plot_height=int(request.GET.get("plot_height", 620)),
        json_return=True,
    )

    return JsonResponse({"ok": True, "plot": item})


@require_GET
@login_required
@log_action("load REC_DB single-line offsets", object_type="REC_DB")
def recdb_line_offsets_json(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        line = int(request.GET.get("line", ""))
    except (TypeError, ValueError):
        return JsonResponse({"ok": False, "error": "Select a valid receiver line."}, status=400)

    rows = DSRDB(project.db_path).get_recdb_line_offsets(line)
    if not rows:
        return JsonResponse({
            "ok": False,
            "error": f"No REC_DB or DSR offset data found for line {line}.",
        }, status=404)

    plot = _make_recdb_line_offsets_plot(rows, line)
    return JsonResponse({"ok": True, "plot": json_item(plot)})


@require_GET
@login_required
@log_action("load REC_DB radial offset matrix", object_type="REC_DB")
def recdb_offset_matrix_json(request, mode="deployment"):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    mode = (mode or "deployment").strip().lower()
    if mode not in ("deployment", "recovery"):
        return JsonResponse({"ok": False, "error": "Invalid matrix mode."}, status=400)

    rows = DSRDB(project.db_path).get_recdb_offset_matrix(mode)
    if not rows:
        return JsonResponse({
            "ok": False,
            "error": f"No REC_DB vs DSR {mode} coordinate pairs found.",
        }, status=404)

    plot = _make_recdb_offset_matrix_plot(rows, mode)
    return JsonResponse({"ok": True, "plot": json_item(plot)})


@require_GET
@login_required
@log_action("load REC_DB offset histograms by ROV", object_type="REC_DB")
def recdb_rov_histograms_json(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project."}, status=400)
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    rows = DSRDB(project.db_path).get_recdb_offsets_by_rov()
    if not rows:
        return JsonResponse({
            "ok": False,
            "error": "No matched REC_DB and DSR coordinates with ROV information were found.",
        }, status=404)

    try:
        plot = _make_recdb_rov_histograms(rows, bin_width=0.5)
    except ValueError as exc:
        return JsonResponse({"ok": False, "error": str(exc)}, status=404)
    return JsonResponse({"ok": True, "plot": json_item(plot)})

@login_required
@log_action("export selected node position comparison reports", object_type="ROV")
def export_selected_node_position_comparison_pdfs(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project selected."}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    if request.method != "POST":
        return JsonResponse({"ok": False, "error": "POST request required."}, status=405)

    lines = request.POST.getlist("lines[]") or request.POST.getlist("lines")

    cleaned_lines = []
    for line in lines:
        try:
            cleaned_lines.append(int(line))
        except (TypeError, ValueError):
            continue

    cleaned_lines = sorted(set(cleaned_lines))

    if not cleaned_lines:
        return JsonResponse({"ok": False, "error": "No lines selected."}, status=400)

    output_dir = project.export_dir / "node_position_comparison"
    output_dir.mkdir(parents=True, exist_ok=True)

    report = NodePositionComparisonReport(project.db_path)

    exported = []
    failed = []

    for line in cleaned_lines:
        try:
            pdf_path = report.generate_pdf(line=line, output_dir=output_dir)
            exported.append({
                "line": line,
                "file": pdf_path.name,
                "path": str(pdf_path),
            })
        except Exception as exc:
            failed.append({
                "line": line,
                "error": str(exc),
            })

    return JsonResponse({
        "ok": True,
        "export_dir": str(output_dir),
        "exported_count": len(exported),
        "failed_count": len(failed),
        "exported": exported,
        "failed": failed,
    })


@login_required
@log_action("export selected interactive node position reports", object_type="ROV")
def export_selected_node_position_comparison_html(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project selected."}, status=400)
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")
    if request.method != "POST":
        return JsonResponse({"ok": False, "error": "POST request required."}, status=405)

    cleaned_lines = []
    for line in request.POST.getlist("lines[]") or request.POST.getlist("lines"):
        try:
            cleaned_lines.append(int(line))
        except (TypeError, ValueError):
            continue
    cleaned_lines = sorted(set(cleaned_lines))
    if not cleaned_lines:
        return JsonResponse({"ok": False, "error": "No lines selected."}, status=400)

    output_dir = project.export_dir / "node_position_comparison" / "interactive_html"
    output_dir.mkdir(parents=True, exist_ok=True)
    report = InteractiveNodePositionComparisonReport(project.db_path, project=project)
    exported, failed = [], []
    for line in cleaned_lines:
        try:
            html_path = report.generate_html(line=line, output_dir=output_dir)
            exported.append({"line": line, "file": html_path.name, "path": str(html_path)})
        except Exception as exc:
            failed.append({"line": line, "error": str(exc)})

    return JsonResponse({
        "ok": True, "export_dir": str(output_dir),
        "exported_count": len(exported), "failed_count": len(failed),
        "exported": exported, "failed": failed,
    })
@require_GET
@login_required
@log_action("load_dsr_polar_histograms", object_type="DSR")
def load_dsr_polar_histograms(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:

        angle_bins = int(request.GET.get("angle_bins", 36))

        max_radius = request.GET.get("max_radius", "")
        max_radius = float(max_radius) if max_radius not in ("", None, "none") else None

        pdb = ProjectDB(project.db_path)
        template = "plotly_dark" if pdb.get_main().color_scheme == "dark" else "plotly_white"

        plots = DSRMapPlots(
            project.db_path,
            default_epsg=pdb.get_main().epsg,
            use_tiles=True,
        )

        dsr_df = plots.read_dsr()

        plot_specs = [
            {
                "title": "DSR Primary Deployment vs Preplot",
                "e_col": "PrimaryEasting",
                "n_col": "PrimaryNorthing",
                "group_col": "ROV",
            },
            {
                "title": "DSR Secondary Deployment vs Preplot",
                "e_col": "SecondaryEasting",
                "n_col": "SecondaryNorthing",
                "group_col": "ROV",
            },
            {
                "title": "DSR Primary Recovery vs Preplot",
                "e_col": "PrimaryEasting1",
                "n_col": "PrimaryNorthing1",
                "group_col": "ROV1",
            },
            {
                "title": "DSR Secondary Recovery vs Preplot",
                "e_col": "SecondaryEasting1",
                "n_col": "SecondaryNorthing1",
                "group_col": "ROV1",
            },
        ]

        html_parts = []

        for spec in plot_specs:
            html_parts.append(
                f"""
                <div class="col-12 col-xl-6 mb-2">
                    <div class="card h-100">
                        <div class="card-body p-1" style="height: 430px;">
                            {plots.polar_histogram_plotly(
                                df=dsr_df,
                                e_col=spec["e_col"],
                                n_col=spec["n_col"],
                                preplot_e_col="PreplotEasting",
                                preplot_n_col="PreplotNorthing",
                                group_col=spec["group_col"],
                                title=spec["title"],
                                angle_bins=angle_bins,
                                max_radius=max_radius,
                                template=template,
                                is_show=False,
                                json_return=False,
                            )}
                        </div>
                    </div>
                </div>
                """
            )

        html = f"""
        <div class="row g-2">
            {''.join(html_parts)}
        </div>
        """

        return JsonResponse({"ok": True, "html": html})

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)
@require_GET
@login_required
@log_action("load_recdb_polar_histograms", object_type="REC_DB")
def load_recdb_polar_histograms(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project

    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)

    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")

    try:
        line = request.GET.get("line")
        lines = [int(line)] if line and str(line).isdigit() else None

        angle_bins = int(request.GET.get("angle_bins", 36))

        max_radius = request.GET.get("max_radius", "")
        max_radius = float(max_radius) if max_radius not in ("", None, "none") else None

        pdb = ProjectDB(project.db_path)
        template = "plotly_dark" if pdb.get_main().color_scheme == "dark" else "plotly_white"

        plots = DSRMapPlots(
            project.db_path,
            default_epsg=pdb.get_main().epsg,
            use_tiles=True,
        )

        rec_df = plots.read_recdb_with_dsr(lines=lines)

        rec_vs_rpre = plots.polar_histogram_plotly(
            df=rec_df,
            e_col="REC_X",
            n_col="REC_Y",
            preplot_e_col="RPRE_X",
            preplot_n_col="RPRE_Y",
            group_col=None,
            title="REC_DB REC_X / REC_Y vs RPRE_X / RPRE_Y",
            angle_bins=angle_bins,
            max_radius=max_radius,
            template=template,
            is_show=False,
            json_return=False,
        )

        rec_vs_rfield = plots.polar_histogram_plotly(
            df=rec_df,
            e_col="REC_X",
            n_col="REC_Y",
            preplot_e_col="RFIELD_X",
            preplot_n_col="RFIELD_Y",
            group_col=None,
            title="REC_DB REC_X / REC_Y vs RFIELD_X / RFIELD_Y",
            angle_bins=angle_bins,
            max_radius=max_radius,
            template=template,
            is_show=False,
            json_return=False,
        )

        rec_vs_dsr_recovery = plots.polar_histogram_plotly(
            df=rec_df,
            e_col="REC_X", n_col="REC_Y",
            preplot_e_col="DSR_PrimaryEasting1",
            preplot_n_col="DSR_PrimaryNorthing1",
            group_col=None,
            title="REC_DB REC_X / REC_Y vs DSR Primary Recovery",
            angle_bins=angle_bins, max_radius=max_radius, template=template,
            is_show=False, json_return=False,
        )

        comparison_specs = [
            ("RPRE_X", "RPRE_Y", "REC_DB vs RPRE — Percent"),
            ("RFIELD_X", "RFIELD_Y", "REC_DB vs RFIELD — Percent"),
            ("DSR_PrimaryEasting1", "DSR_PrimaryNorthing1", "REC_DB vs DSR Primary Recovery — Percent"),
        ]
        percent_plots = [plots.polar_histogram_plotly(
            df=rec_df, e_col="REC_X", n_col="REC_Y",
            preplot_e_col=x_col, preplot_n_col=y_col, group_col=None,
            title=plot_title, angle_bins=angle_bins, max_radius=max_radius,
            template=template, is_show=False, json_return=False,
            percent=True, show_dominant_sector=True,
        ) for x_col, y_col, plot_title in comparison_specs]

        html = f"""
        <div class="row g-2">
            <div class="col-12 col-xl-4 mb-2">
                <div class="card h-100">
                    <div class="card-body p-1" style="height: 520px;">
                        {rec_vs_rpre}
                    </div>
                </div>
            </div>
            <div class="col-12 col-xl-4 mb-2">
                <div class="card h-100">
                    <div class="card-body p-1" style="height: 520px;">
                        {rec_vs_rfield}
                    </div>
                </div>
            </div>
            <div class="col-12 col-xl-4 mb-2">
                <div class="card h-100"><div class="card-body p-1" style="height: 520px;">
                    {rec_vs_dsr_recovery}
                </div></div>
            </div>
            {''.join(f'<div class="col-12 col-xl-4 mb-2"><div class="card h-100"><div class="card-body p-1" style="height: 520px;">{plot}</div></div></div>' for plot in percent_plots)}
        </div>
        """

        return JsonResponse({"ok": True, "html": html})

    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)

@require_GET
@login_required
@log_action("load_recdb_polar_histograms_by_rov", object_type="REC_DB")
def load_recdb_polar_histograms_by_rov(request):
    user_settings, _ = UserSettings.objects.get_or_create(user=request.user)
    project = user_settings.active_project
    if not project:
        return JsonResponse({"ok": False, "error": "No active project"}, status=400)
    if not project.can_view(request.user):
        raise PermissionDenied("You are not a member of this project.")
    try:
        line = request.GET.get("line")
        lines = [int(line)] if line and str(line).isdigit() else None
        angle_bins = int(request.GET.get("angle_bins", 36))
        max_radius = request.GET.get("max_radius", "")
        max_radius = float(max_radius) if max_radius not in ("", None, "none") else None
        pdb = ProjectDB(project.db_path)
        template = "plotly_dark" if pdb.get_main().color_scheme == "dark" else "plotly_white"
        plots = DSRMapPlots(project.db_path, default_epsg=pdb.get_main().epsg, use_tiles=True)
        rec_df = plots.read_recdb_with_dsr(lines=lines)
        rec_df["DSR_ROV"] = rec_df["DSR_ROV"].fillna("Unknown").astype(str).str.strip()
        rec_df.loc[rec_df["DSR_ROV"] == "", "DSR_ROV"] = "Unknown"
        rov_names = sorted(rec_df["DSR_ROV"].unique().tolist())
        specs = [
            ("RPRE_X", "RPRE_Y", "REC_DB vs RPRE"),
            ("RFIELD_X", "RFIELD_Y", "REC_DB vs RFIELD"),
            ("DSR_PrimaryEasting1", "DSR_PrimaryNorthing1", "REC_DB vs DSR Primary Recovery"),
        ]
        rov_sections = []
        for rov_name in rov_names:
            rov_df = rec_df[rec_df["DSR_ROV"] == rov_name].copy()
            cards = []
            for x_col, y_col, title in specs:
                plot = plots.polar_histogram_plotly(
                    df=rov_df, e_col="REC_X", n_col="REC_Y",
                    preplot_e_col=x_col, preplot_n_col=y_col,
                    group_col=None, title=f"{title} — ROV {rov_name}",
                    angle_bins=angle_bins, max_radius=max_radius,
                    template=template, is_show=False, json_return=False,
                    percent=True, show_dominant_sector=True,
                )
                cards.append(f'<div class="col-12 col-xl-4 mb-2"><div class="card h-100"><div class="card-body p-1" style="height: 540px;">{plot}</div></div></div>')
            rov_sections.append(
                f'<div class="col-12"><h5 class="mt-3 mb-1">ROV: {escape(rov_name)}</h5></div>'
                + "".join(cards)
            )
        if not rov_sections:
            return JsonResponse({"ok": True, "html": '<div class="alert alert-warning m-2">No matched DSR.ROV data found.</div>'})
        return JsonResponse({"ok": True, "html": f'<div class="row g-2">{"".join(rov_sections)}</div>'})
    except Exception as e:
        return JsonResponse({"ok": False, "error": str(e)}, status=500)

# SWL_BBOX_JSON_FIX_v1
