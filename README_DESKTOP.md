# SeisWebLog Survey Optimizer Desktop v1.0

A separate Windows desktop application for planning OBN deployment/recovery and source acquisition. It uses the existing v1.9 receiver and source calculation engines, with a PySide6 / PyQtGraph interface and a Matplotlib Qt fallback. No browser, Bokeh server, Django service, database migration, or map API is needed.

## Install
1. Extract this ZIP directly into the SeisWebLog root folder, e.g. `D:\SeisWebLog2026_develop`. The two BAT files and the `survey_optimizer_desktop` folder will sit alongside `manage.py` and `db.sqlite3`. **Do not replace the existing optimizer web app.**
2. Double-click `run_survey_optimizer.bat`. The launcher uses an existing `.optimizer_env` or `myenv` if present. An installed Python with the required packages can otherwise be used.
3. If a dependency is missing, double-click `install_survey_optimizer.bat` to create a separate virtual environment and install the required packages. This requires Python 3.11+ and internet access to PyPI. It does not install into or modify SeisWebLog's existing environment.
4. Optional: start with synthetic sample data using `run_survey_optimizer.bat --demo`. Or pass `--project "D:\SomeProject\data\project.sqlite3"` or `--root-db "D:\SeisWebLog2026_develop\db.sqlite3"`.

## Connect data
- The program checks the root `db.sqlite3` for the current registered project. If several users have different active projects or a project is unavailable, choose the project from the list. Use **Registry…** to select another SeisWebLog registry, or **Open project…** to open the actual `project.sqlite3`.
- **Import CSV** supports separate receiver and source preplot files. Required column names: `Line, Point, Easting, Northing` (or `Line, Station, X, Y` / `Line, SP, X, Y`). Optional `Tier, PointIndex` default to 1. UTF-8, comma/semicolon/tab delimiters, projected metres. Receiver and source CSVs can coexist in one temporary workspace; importing the same type replaces its scratch table. Duplicates fail without overwriting earlier data. The temporary CSV database is removed when the app exits; original files are never modified.
- The registry and survey databases are opened read-only via SQLite URI. Only temporary demo / CSV databases and explicitly exported Excel workbooks are written. Local Windows filesystem permissions determine access; this standalone reader does not authenticate against Django users.

## Receiver planning
1. Pick a tier and point index, then check receiver lines. Two are initially selected; use **Select all** for a larger area.
2. See preplot and DSR deployment/recovery progress on the projected equal-scale map. Grey = not deployed, green = on seabed, blue = recovered, amber = unknown/conflicting. Hover a node for line/station, node ID, ROV and timestamp where available. Valid primary DSR fixes are displayed; missing/conflicting fixes fall back to preplot.
3. Choose Deployment or Recovery. Check **Plan remaining work only (DSR)** to exclude deployed/recovered points for deployment, and for recovery include only deployed-but-not-recovered points. Matching is by Line and Station, not by node serial or tier. Conflicting timestamps are flagged and rejected by the planner. This timestamp-presence method is the existing v1.9 convention, not validation of timestamp chronology.
4. Specify the number of vessels, edit vessel names and starts in the grid, or select a vessel and click **Pick start on map**, then click the projected map. Blank starts use first assigned work location. Vessel starts reset when you switch projects.
5. Set start UTC, ROV speeds, handling times, basket capacities, vessel speeds, max offset, minimum separation and basket/reset time. Select two-ROV pairing and station direction as required.
6. **Calculate routes** displays recommended vs fixed-order timing, vessel assignment, estimated EOJ, route geometry and simulated ROV/vessel positions. Choose a vessel in the dropdown; Play or drag the time slider to inspect activity.
7. **Refresh DSR** reloads current project progress and invalidates the prior plan. Recalculate after any input or project changes.
8. Export an Excel workbook with both scenarios and per-vessel activity logs.

## Source planning
Select source lines, specify vessel starts, shooting/transit speeds, minimum shot interval, run-in/out lengths, radius, turning speed, turn style, efficiency and straight/spline sail tracks. Select adjacent / skip-and-return / optimized shooting order. Calculate to display recommended vs fixed-order timing, shooting tracks, line changes and vessel assignments. Inspect an individual line change, including turning geometry, and export the Excel workbook with source-line timing. The initial overview uses source-line endpoints for speed; calculated tracks use actual selected SP preplots.

## Map
Projected X/Y coordinates in metres, equal aspect ratio; assumes project coordinates share a common projected CRS. Scroll to zoom, drag to pan, fit survey/route, toggle layers, select a vessel, pick start. Escape cancels picking. Map uses PyQtGraph by default; if it is unavailable, the Qt Matplotlib fallback is used. No geographic tiles are required.

## Model and limitations
This is a planning estimate based on the existing deterministic solver (heuristic optimization, planar distance, specified speeds and handling delays). It is not a navigation system, collision avoidance tool, or guarantee of an optimal route. Review constraints, live weather/current, bathymetry, turning requirements, subsea obstacles and actual operations before using the results. The solver uses preplot coordinates for timing even when actual DSR fixes are plotted. The copied engine assumes integer line/station identifiers and the existing Tier/PointIndex schema. No actual project database has been tested here; synthetic tests cover the offline engine and Qt UI. The available test environment used PyQt5/Matplotlib, not the preferred PySide6/PyQtGraph Windows runtime. Prior engine details in ENGINE_REFERENCE.md describe the original web planner.

## Run tests
From the root with Python dependencies installed:
```
python -m unittest discover -s survey_optimizer_desktop -t .
```
