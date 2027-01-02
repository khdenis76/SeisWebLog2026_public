from django.urls import path
from . import views
from source.filter_view import shot_line_summary_filter
from source.filter_view import shot_line_summary_table

from .mfa_delete_view import mfa_delete_selected

from . import mfa_qc_views
from . import line_qc_report_views

urlpatterns = [
    path("mfa/qc/<int:file_id>/pages/", mfa_qc_views.mfa_qc_pages, name="source_mfa_qc_pages"),
    path("mfa/qc/<int:file_id>/page/<int:page_id>/", mfa_qc_views.mfa_qc_page, name="source_mfa_qc_page"),
    path("mfa/qc/<int:file_id>/page/<int:page_id>/table/", mfa_qc_views.mfa_qc_table, name="source_mfa_qc_table"),
    path("mfa/delete/", mfa_delete_selected, name="source_mfa_delete_selected"),
    path("", views.source_home, name="source_home"),
    path("upload/",views.source_upload_files,name="source_upload_files"),
    path("delete/sps",views.sps_delete_selected,name="sps_delete_selected"),
    path("qc/progress-map-json/", views.source_qc_progress_map_json, name="source_qc_progress_map_json"),
    path("qc/sunburst-json/",views.source_qc_sunburst_json,name="source_qc_sunburst_json",),
    path("daybyday-production/json/",views.source_daybyday_production_json,name="source_daybyday_production_json",),
    path("sps/table-data/", views.source_sps_table_data, name="source_sps_table_data"),
    path("sp-solution-vs-preplot-json/",views.source_sp_solution_vs_preplot_json,name="source_sp_solution_vs_preplot_json",),
    path("shot-line-summary/filter/",shot_line_summary_filter,   name="shot_line_summary_filter",),
    path("shot-table/filter/",shot_line_summary_table,   name="shot_line_summary_table",),
    path("source/sps-shot-compare-tbody/",views.source_sps_shot_compare_tbody,name="source_sps_shot_compare_tbody",),
    path("api/shot/delete-lines/",views.shot_delete_selected_lines,name="shot_delete_selected_lines",),
    path("api/recalc-lines/", views.recalc_selected_lines, name="recalc_selected_lines"),
    path("source/shot-summary/filter/",views.source_shot_line_summary_tbody,name="source_shot_line_summary_tbody",),
    path("api/bathy-map-options/", views.source_bathy_map_options, name="source_bathy_map_options"),
    path("api/generate-bathy-map/", views.source_generate_bathy_map, name="source_generate_bathy_map"),
    path("mfa/upload/",views.mfa_upload,name="source_mfa_upload",),
    path("mfa/report/", views.mfa_generate_report, name="source_mfa_generate_report"),
    path("sps/line-report/", line_qc_report_views.generate_report, name="source_line_qc_report"),
    path("bathymetry/sp-density/generate/",views.source_generate_sp_density_grid,name="source_generate_sp_density_grid",),


]

# SWL_SOURCE_SPS_EXPORT_V1
from .source_sps_export_views import source_sps_export_api
urlpatterns += [
    path("sps/export/", source_sps_export_api, name="source_sps_export_api"),
]
