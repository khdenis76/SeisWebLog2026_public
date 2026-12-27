# SeisWebLog OBN Optimizer v1.8

Extract beside manage.py, with the obn_optimizer directory directly below the project root. In the same Python environment as SeisWebLog run

    python install_obn.py
    python manage.py check

Restart, activate a project, open QC & Production → OBN Optimizer or /project/optimizer/. Requires Django and openpyxl for Excel. No migrations. The installer edits only the three files below, keeping a .before_obn copy on first edit. To remove, undo those entries and remove obn_optimizer. Keep any unrelated later edits.

Manual integration if your version differs

* mysite/settings.py — add 'obn_optimizer' to INSTALLED_APPS.
* mysite/urls.py — add path('project/optimizer/', include('obn_optimizer.urls')), before the root include.
* core/templates/_sidebar.html — add <li class="nav-item"><a class="nav-link" href="{% url 'obn_optimizer:planner' %}">OBN Optimizer</a></li> under QC & Production.

## Planning

Choose a tier and point index, then select lines using Ctrl or Shift. The first two lines are selected initially. Enter projected coordinates in metres, using a comma between E and N. Blank start uses the lowest selected eligible line's first eligible point. Change mode before editing service times because it resets them. A and B refer to the first and second ROV in each pair. Set real rates and limits before comparing routes.

All geometry comes from RPPreplot.Line, Point, X, Y. Assumes integer identifiers. Without filtering, both modes simulate all selected points. With filtering, DSR.TimeStamp and TimeStamp1 determine deployment and recovery status. Only use filtering when Line/Station is unique across relevant tiers and cycles. Null or blank timestamps mean absent. Missing DSR rows are eligible only for deployment. Conflicting duplicate statuses stop calculation. Recovery uses planned positions even for displaced nodes.

Fixed order keeps ascending line numbers. Both scenarios use the nearest feasible pair end unless station direction is locked. The heuristic prefers feasible pairs then nearest entry and falls back to A alone. The lower elapsed estimate wins, with vessel distance breaking ties. This does not guarantee a global optimum. Start with small line blocks since pair search and browser replay can be expensive.

Paired stations match by sequence, with simultaneous straight movement and service limited by the slower participant. The vessel follows the midpoint. Relative separation is checked along synchronized moves. Shorter lines finish first and the inactive ROV is assumed aboard immediately. Vessel-only transit connects groups. As of desktop v1.7, each ROV carries its basket usage across groups and is serviced only before handling a node beyond capacity; optionally service the other used basket during that same pause. No automatic group reset. No final return or unload. Launch and recovery, depth, turn radius, currents, cables, hazards and other operational constraints are outside this model. Use for scenario planning only.

Excel recalculates against the current project when clicked. Times are elapsed hours. Station rows show targets. Other rows show vessel endpoints. The data source is opened in SQLite read-only mode. No scenario records are written.

## Version 1.1

Existing v1 installation: replace the obn_optimizer folder beside manage.py, restart Django and refresh the page with Ctrl+F5. No installer rerun needed.

Display units defaults to nautical. Both ROVs start at 0.7 kn. Switch between kn and m/s for both ROVs and both vessel speeds, and between NM and km for vessel track length. Coordinates, separation and horizontal offset stay in metres. Excel includes both units. Calculations retain unrounded SI speeds even when the display rounds to six decimals.

## Version 1.2 — Fleet and expected EOJ

To upgrade v1 or v1.1, replace obn_optimizer (including fleet.py), restart Django and refresh with Ctrl+F5. No database changes. The desktop settings panel is 420 px wide with scrolling, inline help and hover hints.

Set the number of vessels, names and optional individual starting coordinates. All vessels use the same speed, basket and ROV settings and begin together at calculation time from the browser clock in UTC. Elapsed days are 24-hour periods including modeled pauses. EOJ is the latest finish, displayed to the minute. Recalculate to refresh the start. Excel reuses that start but reads current project data.

The baseline assigns contiguous whole receiver lines in numerical order by line count. The recommendation also tries balancing approximate single-ROV work per block using length, node count and approximate basket servicing. Each block uses the v1.1 route solver. Vessel order follows input order. No splitting a line across vessels. Excess vessels remain idle. These estimates exclude weather, shifts, traffic conflicts and shared resources. Use the map selector for each individual route. Fleet totals and assignments appear above it and in Excel.

## Version 1.3 — Line direction

Replace the existing obn_optimizer folder and restart Django. Under Line direction enable Same direction on every line and select low to high or high to low. Both scenarios use this station order for every vessel and ROV. The optimizer still chooses which lines to pair and visit. Transit to each next start counts toward distance, duration and EOJ. With blank vessel starts, the first station of the first assigned line follows the selected direction. The switch defaults off. This constrains station numbers, not compass headings.

## Version 1.4 — Map visibility

Click the legend buttons to toggle tracks, basket service, nodes and receiver-line labels. Hiding an ROV also hides its points, labels and playback marker. The controls affect display only. The fleet summary omits receiver line lists. Expand Receiver lines in settings to edit the selection. Excel retains line assignments.

## Version 1.5 — Nearest end

Leave Same direction on every line off for automatic entry. The vessel moves from its finishing position to the closer feasible midpoint of the next pair's ends. The planner matches physical ends by comparing endpoint distances, even with opposite station numbering. It checks separation and offset in each direction independently. For uneven lines, the last active ROV determines the finishing position. Turning on the direction lock gives the requested station order priority.

## Version 1.6 — Source time planner

For an existing installation replace the entire obn_optimizer folder, restart Django and refresh the page. Open Source time planner from the OBN route optimizer, or visit /project/optimizer/?source=1. No migrations. The project database stays read-only.

1. Choose the source tier and point index. All lines in that layout start selected. Expand Source lines to change the selection. Each selected line is one sail pass. For multiple parallel source tracks belonging to one pass use a single representative track per pass. No actual shot progress is deducted.
2. Set speeds, run-in and run-out lengths, extra turn minutes and efficiency. Defaults are illustrative. Leave the minimum shot interval at zero unless a firing cycle limits production. Source and receiver vessel settings are independent.
3. Enter vessel names and optional projected starting coordinates. Blank starts put vessels at the first assigned run-in. Select Calculate source time.
4. Compare fixed line order with the recommended schedule. Both use the same weighted contiguous line blocks and direction constraint. Recommended keeps the faster of nearest-entry and numerical order for each vessel. Version 1.7 adds the turn and sequence controls below. It is a heuristic. Click the map legend to hide layers. The dot marks the first SP.
5. Excel contains settings, fleet totals and both schedules with UTC timestamps for each line. Export rereads preplots using the original calculation start time.

### Previous v1.6 timing model

For each successive pair of points ordered by SP, shooting time is the greater of planar distance divided by shooting speed and minimum shot interval. N points give N−1 intervals. Gaps are traversed at the same speed. Every line includes run-in and run-out along the endpoint tangents. Straight-line transit at transit speed connects each exit to the next run-in. The extra turn allowance applies once between lines and excludes transit. No return to port is added.

Elapsed seconds equal the sum of activity times divided by the efficiency fraction. Delay is spread proportionally across all activities. The latest vessel finish determines EOJ. Days are 24 hours. Calculations use all points and projected metres. Display geometry is sampled. This estimate excludes physical turn paths, streamer geometry, currents, source interference, exclusion zones, receiver readiness and combined source/receiver scheduling.

## Version 1.7 — Source turns and shooting order

Replace the entire obn_optimizer folder, restart Django and reload. No migrations or extra packages. The source planner now uses curved line changes. The straight transit and turn allowance description in the v1.6 section applies only to the older version.

Choose shooting order independently of the manoeuvre.

* Optimize change time compares a greedy sequence with adjacent numerical order in each vessel block. It selects the faster schedule. No global optimum is guaranteed.
* Adjacent lines uses ascending line numbers.
* Skip and return groups lines by step within each vessel assignment, reversing the order in every second group. With six selected lines and step 2, the order is 1, 3, 5, 6, 4, 2. The adjacent reference remains available.
* Fastest entry evaluates both ends. Alternate SP order flips the shotpoint numbering direction each pass. Low or high SP locks the starting end.

Run-out and run-in follow the actual last and first SP segments. The turn solver joins these points and tangents in projected metres using forward circular arcs at the entered radius. Turn speed applies to arc length and transit speed applies to straight portions. Input values of 500 m and 4 kn are examples. Extra minutes default to zero and are added once per change. Efficiency is then applied to total time. Initial approach is straight because initial heading is unspecified.

Fastest feasible compares modeled times. Prefer teardrop selects three tangent arcs with a central sweep of at least 180 degrees and outer sweeps up to 180 degrees. When unavailable for a connection it flags a tangent fallback. Arc–straight–arc uses a common tangent between turn circles. Segments may reduce to zero, including the semicircle case at two radii separation. L means left, R right, S straight. Geometry codes follow travel order. The planned order can take longer than the adjacent reference when skip is forced.

Use the line-change selector or arrows above the map for a close view. Purple arcs have their own clickable legend entry. Times in the selected change exclude efficiency losses. Excel lists arc distances, times, geometry codes and fallback flags. Duration uses analytic arc lengths. Only the drawing uses sampled positions.

This is a planning model. It does not check available turning space, self-intersections, approach acceleration, turn-rate transitions, streamer or tow geometry, depth, weather, exclusion zones or interactions with other vessels. Confirm the vessel-specific inputs and proposed route with the survey team.

## Version 1.8 — Run-in and run-out alignment

For v1.7 installations replace the whole obn_optimizer directory and restart Django. Recalculate the plan.

In Source time planner choose Sail line. Straight is the default for parallel sail lines with staggered shot positions. The projected vessel centreline uses an orthogonal least-squares fit across the full line. The first and last projected positions anchor straight extensions on exactly the same axis. If shot order reverses along that axis, check the preplot or choose Smooth spline.

For curved lines, Smooth spline estimates the local sail track from a moving group of shotpoints. The default is 41 points, capped at the available count. Larger windows smooth more offsets. The planner joins local fits with cubic Hermite segments. Run-in and run-out are straight extensions tangent to the fitted curve. Lines shorter than five points use the straight fit.

This supersedes the v1.7 endpoint heading calculation. The map, turn solver, timing and Excel use the fitted track. Vessel distance and shooting time may decrease where individual source positions zigzag. All SPs still count and the minimum interval still applies per pair of consecutive shots. Preplot data stays unchanged. Curve distance uses chords between fitted SP positions. The turn radius constraint applies to inter-line changes only.

## Version 1.9 — DSR progress map and vessel start selection

This is an update for the v1.8 optimizer already registered in SeisWebLog.
The receiver and source maps are visible immediately after opening a layout.
No Django settings, URL changes, migrations, or new Python packages are needed.

### Receiver map

The entire selected tier/point-index layout is drawn before calculation, with
selected receiver lines highlighted. The DSR summary shows counts for the
selected lines and the entire layout. Use the legend buttons to hide/show
individual layers:

- Grey: no deployment/recovery timestamp.
- Green: deployed, not yet recovered (TimeStamp present, TimeStamp1 empty).
- Blue: recovered (TimeStamp1 present, even if TimeStamp is missing).
- Amber: unknown or conflicting DSR status, or missing status columns.

DSR matching uses the same Line + Station keys as v1.8's progress filter.
Do not use this status or progress filtering to distinguish repeated
Line/Station identifiers across tiers or deployment cycles. Conflicting
timestamp-presence states are shown as unknown; the original solver stops
when filtering conflicting DSR data. Nodes outside the chosen preplot layout
are not shown. The markers use DSR primary deployment/recovery coordinates
where valid, otherwise the preplot position with a warning. Duplicate
completed records with conflicting fixes also fall back to preplot.
Timestamp text is displayed as stored (both ISO and day/month/year formats
are supported because status is based on non-empty timestamp text).

Hover the map to view projected E/N and station details. Fit survey returns to
the layout extent; Fit route focuses on the selected calculated vessel.
Actual positions are display-only. Calculations are unchanged and use
RPPreplot coordinates. The DSR background layer is cached separately for
faster playback. Refresh DSR reloads the read-only preview after an import
and invalidates the old calculation. Enable Filter by DSR progress only
when planning remaining deployment/recovery work.

### Vessel start

For each receiver or source vessel, click Pick beside its coordinate field.
The map cursor becomes a crosshair. Click anywhere on the map to fill E,N
(to 0.01 m) for that vessel, place a labelled marker, and invalidate the old
calculation. Dragging pans the map without setting coordinates. Escape or
clicking Pick again cancels selection. Manual E,N entry remains available.
Recalculate to include the start-to-first-station/run-in transit.

The source pre-calculation overview uses first/last shotpoints per sail line
to avoid loading millions of SPs. Once calculated, the detailed fitted
sail tracks, run-ins and manoeuvres are displayed as before. Use Fit survey
for the overview and Fit map to focus the calculated vessel/turn.

The current Canvas maps remain lightweight and support playback; no Bokeh
dependency has been introduced. All input points and DSR records stay in
the project's SQLite database. Preview positions are not written back.
