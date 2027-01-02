# baseproject/urls.py
from django.urls import path

from .views import *
from . import views_project_templates
from .views_logs import log_viewer, export_logs_csv, export_logs_txt
from baseproject.solutions_views import (
    solutions_tab,
    solution_add,
    solution_delete,
)

urlpatterns = [
    path("", base_project_settings_view, name="base_project_settings"),
    path("upload/source-sps/", upload_source_sps, name="upload_source_sps"),
    path("upload/receiver-sps/", upload_receiver_sps, name="upload_receiver_sps"),
    path("upload/header-sps/", upload_header_sps, name="upload_header_sps"),
    path("upload/delete/rl",delete_selected_receiver_lines,name="delete_selected_receiver_lines"),
    path("upload/delete/sl",delete_selected_source_lines,name="delete_selected_source_lines"),
    path("upload/delete/hdr",upload_header_sps,name="upload_header_sps"),
    #path("upload/shapesearch/",shape_search,name="shape_search"),
    path("add/shapes/",add_shape_to_db,name="add_shape_to_db"),
    path("shapes/update/",project_shapes_update, name="project_shapes_update"),
    path("shapes/delete/", project_shapes_delete, name="project_shapes_delete"),
    path("layers/update/", project_layers_update, name="project_layers_update"),

    path("shapes/searchinfolder/", update_shape_folder_view, name="update_shape_folder_view"),
    path("export/soleol/",export_sol_eol_to_csv,name="export_sol_eol_to_csv"),
    path('export/csv',export_splited_csv,name="export_splited_csv"),
    path('export/solidcsv',export_to_csv,name="export_to_csv"),
    path('export/gpkg',export_gpkg,name="export_gpkg"),
    path('export/shapes',export_to_shapes,name="export_to_shapes"),
    path('export/sps1',export_to_sps,name="export_to_sps"),
    path ('detect/headers',csv_headers,name="csv_headers"),
    path('upload/csv',upload_csv_layer_ajax,name="upload_csv_layer_ajax"),
    path("layers/delete", delete_csv_layers, name="project_layers_delete"),
    path("rlines/select",rl_line_click,name="rl_line_click"),
    path("slines/select",sl_line_click,name="sl_line_click"),
    path("rlines/point_delete/",rp_points_delete,name="rp_points_delete"),
    path("slines/point_delete/",sp_points_delete,name="sp_points_delete"),
    path("api/projects/<int:project_id>/fleet/list/", api_project_fleet_list, name="api_project_fleet_list"),
    path("api/fleet/django/list/", api_django_vessels_list, name="api_django_vessels_list"),
    path("api/fleet/django/create/", api_django_vessel_create, name="api_django_vessel_create"),
    path("api/fleet/django/<int:pk>/update/", api_django_vessel_update, name="api_django_vessel_update"),
    path("api/fleet/django/<int:pk>/delete/", api_django_vessel_delete, name="api_django_vessel_delete"),
    path("api/projects/<int:project_id>/fleet/add/", api_project_fleet_add_from_django, name="api_project_fleet_add_from_django"),
    path("api/projects/<int:project_id>/fleet/remove/", api_project_fleet_remove, name="api_project_fleet_remove"),
    path("api/fleet/django/import-csv/", api_import_master_fleet_csv, name="api_import_master_fleet_csv"),
    path("logs/", log_viewer, name="log_viewer"),
    path("logs/export/csv/", export_logs_csv, name="export_logs_csv"),
    path("logs/export/txt/", export_logs_txt, name="export_logs_txt"),
    path("project-template/excel-sheets/",views_project_templates.project_template_excel_sheets,name="project_template_excel_sheets",),
    path("project-template/excel-columns/",views_project_templates.project_template_excel_columns,name="project_template_excel_columns",),
    path("project-template/excel-save/",views_project_templates.project_template_excel_save,name="project_template_excel_save",),
    path("project-template/delete/", views_project_templates.project_template_delete, name="project_template_delete"),
    path("solutions-tab/", solutions_tab, name="solutions_tab"),
    path("solutions/add/", solution_add, name="solution_add"),
    path("solutions/delete/", solution_delete, name="solution_delete"),

]
# SWL_SOURCE_PROJECT_HEADERS_V1
from .source_sps_header_views import upload_source_sps_header
urlpatterns += [
    path("upload/source-sps-header/", upload_source_sps_header, name="upload_source_sps_header"),
]
