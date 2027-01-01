# baseproject/urls.py
from django.urls import path
from rov.eol.views import eol_generate_reports
from .views import *
from .views import rov_progress_map_item
from .tide_views import rov_tide_prediction

from .bbox_qc_report_views import bbox_qc_report
from .battery_report_views import sm_battery_report, sm_battery_config
# SWL_BBOX_QC_REPORT_V1
from .sps_export_config_views import sps_export_config_api

# SWL PREPLOT BBOX CONFIG V1
from .bbox_config_panel_views import preplot_bbox_config_panel

urlpatterns = [
    path("bbox/config/preplot-editor/", preplot_bbox_config_panel, name="preplot_bbox_config_panel"),

    # SWL_SPS_EXPORT_CONFIGS_v1
    path("dsr/export/sps/configs/", sps_export_config_api, name="sps_export_config_api"),
    path('bbox/qc-report/', bbox_qc_report, name='bbox_qc_report'),
    path("tides/", rov_tide_prediction, name="rov_tide_prediction"),
    path("", rov_main_view, name="rov_main_view"),
    path("load/drs", rov_upload_dsr,name="rov_upload_dsr"),
    path("load/sm", rov_upload_survey_manager, name="rov_upload_survey_manager"),
    path("load/bbox",rov_upload_black_box,name="rov_upload_black_box"),
    path("load/rec_db",rov_upload_rec_db,name="rov_upload_rec_db"),
    path('select/line',rov_dsr_line_click,name='rov_dsr_line_click'),
    path('bbox_config/save',save_bbox_config,name='save_bbox_config'),
    path('bbox_config/set_default',set_default_bbox_config,name='set_default_bbox_config'),
    path('dsr/delete_line',delete_selected_dsr_lines,name="delete_selected_dsr_lines"),
    path('delete/bbox',delete_bbox_files,name="delete_bbox_files"),
    #path('bbox/file_selected',bbox_file_selected,name='bbox_file_selected'),
    path("rov/bbox/configs/", bbox_configs_list, name="bbox_configs_list"),
    path("rov/bbox/config/<int:config_id>/", bbox_config_detail, name="bbox_config_detail"),
    path("rov/bbox/read-headers/",read_bbox_headers,name="csv_headers",),
    path("export/sm/",dsr_export_sm,name="dsr_export_sm"),
    path("dsr/rovs-for-timeframe/",dsr_rovs_for_timeframe,name="dsr_rovs_for_timeframe"),
    path("dsr/production/day",select_prod_day,name="select_prod_day"),
    path("dsr/sm/day",select_sm_day,name="select_sm_day"),
    path("dsr/sm/line",select_sm_line,name="select_sm_line"),
    path("dsr/export/sps",export_dsr_to_sps,name="export_dsr_to_sps"),
    path("dsr/line.selected",dsr_line_onclick,name="dsr_line_onclick"),
    path("reports/sm-battery/", sm_battery_report, name="sm_battery_report"),
    path("reports/sm-battery/config/", sm_battery_config, name="sm_battery_config"),
    path("dsr/battery_life/",load_battery_life_map,name="load_battery_life_map"),
    path("dsr/battery_days_left",load_battery_rest_days_map,name="load_battery_rest_days_map"),
    path("dsr/hist",load_dsr_historgram,name="load_dsr_historgram"),
    path("dsr/line_qc_plot",load_min_max_line_qc,name="load_min_max_line_qc"),
    path("bbox/plot/item/", bbox_plot_item, name="bbox_plot_item"),
    path("project/rov/dsr/line/qc/plot-item/", dsr_line_qc_plot_item, name="dsr_line_qc_plot_item"),
    path("bbox/config/delete/<int:config_id>/", bbox_config_delete, name="bbox_config_delete"),
    path("bbox/config/export-all-json/", bbox_config_export_all_json, name="bbox_config_export_all_json"),
    path("bbox/config/import-json/", bbox_config_import_json, name="bbox_config_import_json"),
    #path("bbox/config/export-file/", bbox_config_export_to_file, name="bbox_config_export_file"),
    path("bbox/config/import-file/", bbox_config_import_from_file, name="bbox_config_import_file"),
    path("bbox/recalc_all/",recalc_all_bbox_file_stats,name="recalc_all_bbox_file_stats"),
    path("bbox/filter/", bbox_file_filter, name="bbox_file_filter"),
    path("eol/generate/", eol_generate_reports, name="eol_generate_reports"),
    path("progress-map/item/", rov_progress_map_item, name="rov_progress_map_item"),
    path("recdb/preplot/histograms/",load_recdb_preplot_histograms,name="load_recdb_preplot_histograms",),
    path("recdb/primary/histograms/",load_recdb_primary_histograms,name="load_recdb_primary_histograms",),
    path("api/map/dsr-rov/<str:mode>/", rov_dsr_rov_map_json, name="rov_dsr_rov_map_json"),
    path("api/dsr-speed-heading-map/",rov_dsr_speed_heading_map_json,name="rov_dsr_speed_heading_map_json",),
    path("api/dsr-recovery-speed-heading-map/",rov_dsr_recovery_speed_heading_map_json,name="rov_dsr_recovery_speed_heading_map_json",),
   path("project-template/matrix-html/",rov_project_template_matrix_html,name="rov_project_template_matrix_html",),
   path("qc/recdb/bullseye/<str:mode>/",recdb_bullseye_qc_json,name="recdb_bullseye_qc_json",),
    path("qc/recdb/line-offsets/",recdb_line_offsets_json,name="recdb_line_offsets_json"),
    path("qc/recdb/matrix/<str:mode>/",recdb_offset_matrix_json,name="recdb_offset_matrix_json"),
    path("qc/recdb/rov-histograms/",recdb_rov_histograms_json,name="recdb_rov_histograms_json"),
    path("reports/node-position-comparison/selected/pdf/",export_selected_node_position_comparison_pdfs,name="export_selected_node_position_comparison_pdfs",),
    path("reports/node-position-comparison/selected/html/",export_selected_node_position_comparison_html,name="export_selected_node_position_comparison_html",),
    path("dsr/polar-histograms/",load_dsr_polar_histograms,name="load_dsr_polar_histograms",),
    path("recdb/polar-histograms/",load_recdb_polar_histograms,name="load_recdb_polar_histograms",),
    path("recdb/polar-histograms/by-rov/",load_recdb_polar_histograms_by_rov,name="load_recdb_polar_histograms_by_rov",),

]
