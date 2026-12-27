"""Field help for the desktop planner, matching its actual calculation model."""
import html
import textwrap
from .qt import QtWidgets as W

# Key -> (label, explanation of the meaning, units and calculation behaviour).
COMMON={
'layout':('Tier / point index','Select the preplot layout to use. Only points from this exact Tier and PointIndex combination are included. Changing the layout refreshes the map and available lines.'),
'line_list':('Preplot lines','Tick the individual receiver lines (RL) or source lines (SL) to include in the next calculation. The displayed point count comes from the chosen preplot layout; the receiver DSR filter may reduce the remaining number. Use Select all or Clear to change the scope.'),
'vessel_count':('Number of vessels','Number of vessels working concurrently, not the number of ROVs. The optimizer assigns whole receiver/source lines to vessels. Extra vessels with no assigned lines remain idle. Fleet EOJ is controlled by the last vessel to finish, not the sum of their durations.'),
'fleet':('Vessel name and start E/N','Enter a unique vessel name and its starting coordinates in the survey’s projected metres (Easting, Northing). Double-click a cell to edit. Both coordinates must be supplied together. If blank, the model starts at the first assigned receiver work location or source run-in entry, so there is no initial approach time.'),
'pick':('Pick start on map','Select the vessel row first, activate Pick start, then click a position on the projected survey map. The selected E/N are copied into that vessel’s row. Escape cancels picking. It selects a start only; it does not define a way-point, anchoring plan or route obstacle.'),
'now':('Start at calculation time','When checked, each new calculation uses the current UTC timestamp automatically. Uncheck it to forecast for a future or historical start.'),
'start':('Start UTC','Reference date and time (UTC) for all vessel schedules and estimated end of job. Enable this by unchecking Start at calculation time. All active vessels are assumed to start at this same time.'),
'weather_pct':('Weather standby (%)','Estimated fraction of total calendar time lost to weather (not a percentage added to working time). Example: 10% weather and 5% technical yields calendar time = working time / 0.85. Must be non-overlapping with technical downtime and any source efficiency losses. No exact standby event dates are simulated.'),
'technical_pct':('Technical downtime (%)','Estimated fraction of total calendar time lost to technical faults/maintenance, separate from weather standby. Weather + technical must be less than 100%. Do not include basket changes or loss already accounted for in efficiency. It increases forecast EOJ, but the working route animation remains unchanged.'),
'scenario':('Scenario','Recommended displays the chosen heuristic plan; Fixed order shows the fixed-order comparison. Changing scenario updates the map, vessel list, timing estimates, and operation breakdown. Recommended is not a guarantee of a global optimum.'),
'route':('Displayed vessel','Choose a scheduled vessel from the selected scenario to inspect its route, operations and timing. This changes the view, not the fleet assignment. The Operation time tab also offers the critical vessel or accumulated vessel-hours.'),
}
RECEIVER={
'operation':('Operation','Deployment plans placement of nodes; Recovery plans retrieval. With the DSR filter enabled, deployment excludes stations already deployed or recovered; recovery includes deployed stations that have not been recovered. Switching mode also resets the default ROV handling times, so review the ROV settings.'),
'progress':('Plan remaining work only (DSR)','Use non-empty deployment and recovery timestamps in DSR to filter the receiver preplot by line/station. For deployment, exclude any deployed or recovered station; for recovery, keep only deployed, not recovered. Conflicting DSR statuses are rejected by the solver. Unchecked means plan the full selected preplot.'),
'transit_long':('Onboard transit speed','Vessel speed for a transit leg longer than the configured in-water distance limit, with ROVs recovered onboard.'),
'transit_limit':('Max in-water transit','Legs up to this distance use the in-water transfer speed. Longer legs use the onboard speed. Adjust for the vessel, TMS and operational limits.'),
'transit_allowance':('Onboard ROV allowance','Extra minutes per long transit for recovering and relaunching the ROVs. Use zero only if this is already included in another modeled pause; do not double count.'),
'dual':('Pair compatible line sections (two ROVs)','Allow ROV A and ROV B on each vessel to work compatible receiver lines concurrently. The recommended route compares the legacy plan with geometry-aligned partial pairing. ROV A may start a longer remaining line alone, then ROV B joins when the next stations align within the modeled separation and offset constraints. Either ROV may finish the unpaired tail alone. Station movement and handling are counted once using the longest simultaneous activity. Uncheck for single-ROV planning. This is a geometric planning model, not a live tether/collision safety check.'),
'direction':('Line direction','Nearest feasible end allows entry from either end; low → high and high → low force increasing or decreasing station numbers, respectively. This is station numbering, not compass heading. The choice influences line pairing, initial approach and inter-line transit.'),
'vessel':('Vessel working (kn)','Vessel speed while following the active ROVs between adjacent node stations. Units are knots (1 kn = 0.5144 m/s). The vessel travels towards the next midpoint for a pair, or towards the single active node. The elapsed movement time is the maximum of the vessel travel time and both active ROV travel times. Example: 0.7 kn ≈ 0.36 m/s.'),
'transit':('In-water transit (kn)','Vessel speed on short transfers up to Max in-water transit distance, with ROVs in the water. Set the operationally appropriate towing/TMS transfer speed; it is separate from working speed and onboard speed.'),
'offset':('Max ROV offset (m)','Maximum modeled horizontal ROV-to-vessel offset in metres for pairing. The vessel targets the midpoint of two simultaneous stations, so paired stations must be at most twice this offset apart. Example: 500 m allows up to 1,000 m between paired station positions. It does not check actual tether length, depth, current or obstacles.'),
'minimum':('Min ROV separation (m)','Minimum modeled horizontal distance between two active ROVs. Pairing checks the separation at paired stations and along the straight movement between paired stations. A pair below this limit is not allowed. Example: 50 m rejects pairs whose modeled separation falls below 50 m. This is not a live safety assurance.'),
'service_both':('Service both baskets during a required pause','Checked: when a capacity-triggered pause is necessary, service any other used ROV basket within that same pause. Uncheck to preserve the other ROV’s remaining capacity until it requires servicing. Never creates a line-change pause.'),
'delay':('Basket reload / unload (min)','Time to load new nodes for deployment or unload recovered nodes. Charged only when an active ROV has used its basket capacity and is about to handle another node. Each ROV retains its own count across all line changes. If both need service at the same stop, one shared pause is charged. Enable Service both baskets to top up/unload the other used basket during a required pause, without charging extra time. No line-end reset, no final unload/return. Do not double count the onboard ROV allowance.'),
}
for index,letter in enumerate('AB'):
    RECEIVER['rate'+str(index)]=(f'ROV {letter} · Travel speed (kn)',f'Horizontal working travel speed for ROV {letter} between adjacent receiver stations, in knots. Example: 0.6 kn ≈ 0.309 m/s. Use representative submerged travel data from the ROV speeds analyzer. A slower active ROV can determine the elapsed movement time. Vertical travel is not modeled separately.')
    RECEIVER['sec'+str(index)]=(f'ROV {letter} · Handling (s / node)',f'Time in seconds for ROV {letter} to complete one station: local positioning, node placement/retrieval, checks and any other stationary handling included in your estimate. Example: 180 s = 3 min per node. With two ROVs working simultaneously, the longer active handling time determines the elapsed station time.')
    RECEIVER['cap'+str(index)]=(f'ROV {letter} · Basket capacity',f'Number of nodes ROV {letter} can deploy or recover before needing a basket reset. The solver counts stations handled, not node model or individual basket compartments. Each count carries over across receiver lines. A pause is charged only before that ROV would exceed capacity; other ROV counts are preserved unless serviced in the same necessary pause. Example: capacity 56 means service before its 57th node if work remains.')
SOURCE={
'sequence':('Sequence','Optimize line changes evaluates candidate next lines and entries. Adjacent follows sorted source-line numbers. Skip and return steps through allocated lines at the specified line step, then returns through the remaining passes. The fixed-order comparison is available in the Scenario list.'),
'step':('Line step','For Skip and return, use every Nth line in the ordered set, then return for the other passes. Example: step 2 shoots every other allocated line, then the intervening lines. Ignored for the other sequence modes. It counts lines, not metres or SL-number increments.'),
'direction':('Direction','Fastest entry permits either SP-number direction; Alternate SP direction requires the opposite direction to the preceding line; Low → high or High → low fixes the SP-number direction. The choice affects both entry coordinates and turn geometry; it does not set a compass heading.'),
'speed':('Shooting speed (kn)','Target speed during source acquisition, run-in and run-out, in knots. Effective shot-to-shot duration is the larger of distance / speed and minimum shot interval. Example: 4.5 kn ≈ 2.315 m/s. This speed is distinct from transit and curved-turn speeds.'),
'transit':('Transit speed (kn)','Speed on the straight approach to the first run-in and the straight portions of line-change paths. Curved arcs use Turn speed; acquisition and lead/tail use Shooting speed. Units are knots.'),
'interval':('Minimum shot interval (s)','Minimum time between successive shotpoints, in seconds. The planner uses max(point spacing / shooting speed, this interval), so a longer interval can slow acquisition. Zero means no added minimum time constraint. Example: 25 m at 4.5 kn takes about 10.8 s; a 12 s minimum makes the shot interval 12 s.'),
'track':('Sail line','Straight fitted heading uses a straight fitted track and ignores lateral shotpoint scatter for length. Smooth spline follows the smoothed curved preplot track, with entry and exit headings derived from the track. Choose to match the actual survey geometry; check the map.'),
'window':('Spline window (SP)','Shotpoint smoothing window (number of points, 5–501) for the spline option. A larger window smooths more local variations but may remove real bends. A smaller window follows local variations more closely. Not used for straight fitted tracks.'),
'lead':('Run-in (m)','Distance before the first production shot along the entry heading. Travel time is length / shooting speed. The first shot begins after the approach transit, turn and run-in. Example: 500 m at 4.5 kn ≈ 3.6 minutes before the first shot.'),
'tail':('Run-out (m)','Distance after the final production shot along the exit heading, travelled at shooting speed. A line is considered finished after run-out. This distance also affects the entry geometry of the next line change.'),
'style':('Turn shape','Fastest feasible selects the fastest evaluated geometric connection. Prefer teardrop requests an RLR/LRL-type three-arc connection if feasible; a tangent path is used as fallback. Arc–straight–arc uses tangent connections. The radius is fixed by the turn setting; no obstacle avoidance or vessel dynamics are simulated.'),
'radius':('Turning radius (m)','Radius (not diameter) of the circular turns in metres. Example: 500 m radius corresponds to a 1,000 m turning diameter. Increasing radius usually increases line-change path extent and may alter the optimal shooting sequence. Validate manoeuvre feasibility with the vessel.'),
'turnSpeed':('Turn speed (kn)','Speed used to compute elapsed time on curved turning arcs; straight transit legs use Transit speed. Example: 4 kn ≈ 2.06 m/s. Does not model acceleration/deceleration or dynamic effects.'),
'turn':('Extra turn (min)','Additional fixed delay per line change, in minutes, over and above the calculated curved and straight transit times. No extra delay is charged on the approach to the first line. Use for agreed operational preparations not already captured in speed or efficiency.'),
'efficiency':('Efficiency (%)','Working-schedule efficiency factor applied to shooting, run-in/out, transit and turn times. Example: 90% gives elapsed working time = geometric activity time / 0.90. At 100% there is no additional loss. Do not include weather or technical downtime here if using the separate calendar allowances.'),
}
EXTRAS={
'play_rate':('Playback speed','Simulation speed multiplier: 60× means one real second represents one working minute; 600× represents ten minutes; 3600× represents one hour. Playback remains on modeled working time, not calendar time with random standby intervals.'),
'slider':('Playback position','Drag to inspect elapsed working time for the displayed vessel, from the start to the last modeled event. Weather and technical calendar allowances are not placed on the timeline.'),
'turn_select':('Inspect line change','Choose a specific line-to-line change to inspect the turn geometry and calculated arc + straight transit. Select All line changes to show the full vessel route. This selection does not change the plan.'),
}
SPEED={
'files':('Black Box files','Select one or more files from the current project. ROV name, vessel and configuration are resolved using BlackBox_Files and BBox_Configs_List. Unassigned files remain separate. Speeds are never differentiated across file boundaries. Select representative files to limit memory use.'),
'pos':('Horizontal source','Recorded SOG (kn) is the default horizontal speed, with derived INS speed as QC. Select derived INS or USBL instead to use distance between consecutive valid coordinates divided by elapsed time. Recorded SOG does not depend on coordinate-pair validity; both depth and time filters still apply.'),
'depth':('Depth source','Choose ROV Depth, Depth1 or Depth2 from both ROV slots according to your Black Box mapping. The default is ROV1_Depth/ROV2_Depth. Missing selected depth prevents a valid submerged interval.'),
'sign':('Depth convention','Auto uses the mapped elevation header (if available), otherwise a strongly dominant sign among underwater samples. Choose Negative down for MSL elevation: e.g. −1,900 m becomes +1,900 m depth. Choose Positive down for depth already positive. Above-water elevations are visible but excluded from submerged rates. On the chart, positive vertical speed means descent and negative ascent.'),
'min_depth':('Minimum depth (m)','Both interval endpoints must be at or below the specified positive-down depth. A 2 m threshold avoids typical surface/zero placeholders. Reduce towards zero only if the near-surface samples are valid. Invalid/missing depth is always excluded.'),
'gap':('Maximum sample gap (s)','Maximum difference between adjacent timestamps for deriving a valid speed. Longer gaps or file boundaries break the calculation. Example: 5 s permits samples up to 5 seconds apart, but no velocity is inferred across a long missing interval.'),
'threshold':('Dive/ascent threshold (m/s)','A positive averaged vertical speed at or above this threshold is descent; at or below its negative is ascent; smaller magnitudes are level. Short above-threshold runs may become Transient. This is a speed-based classification, not proof of operational mode or TMS status.'),
'window':('Vertical averaging (s)','Centered time-weighted average of depth change / actual timestamp difference. Example: 30 seconds removes most high-frequency pressure/elevation noise. It never crosses an invalid interval, file boundary or excessive timestamp gap. At least half the requested span must be valid. Zero displays raw interval rates.'),
'phase_min':('Min dive/ascent (s)','Minimum continuous time above the signed vertical threshold needed to label a sustained descent/ascent. Shorter movement is Transient, not a confirmed dive or ascent. Zero disables the duration test. A 60 s minimum reduces classification of short local movements as dives.'),
'moving_min':('Level moving min (kn)','Minimum chosen horizontal speed for the Level moving statistics row. Excludes stationary/slow phases when estimating representative ROV travel speed. This is a subset of Level and must not be added to its elapsed time. Default 0.30 kn is adjustable, not a contractual QC limit.'),
'max_h':('Max horizontal (kn)','Reject derived or recorded horizontal speed above this QC threshold. This is an adjustable spike-rejection limit, not a prescribed equipment speed. Zero/empty Easting or Northing is always rejected for derived speed.'),
'max_v':('Max vertical (m/s)','Reject raw absolute vertical speed above this QC limit (both descent and ascent), before averaging. It must exceed the phase threshold. Rejected values break the averaging window; they are omitted, not clipped or substituted.'),
'display':('Display ROV','Choose all analyzed ROV/configuration streams or one stream to show in the plots and phase statistics. The exports include all analyzed streams.'),
}
GIS={
'epsg':('Survey map CRS','Projected metre-based coordinate system of the receiver and source preplots, normally read from project_main.epsg. Enter the correct EPSG if missing or using independent CSVs. Do not choose a CRS just to make a map appear; it must match your actual survey coordinates.'),
'source':('Optional source EPSG override','Leave blank to use the GIS file’s declared projection. Enter the true source EPSG only if metadata is missing or known incorrect. The layer will be reprojected to the survey map CRS.'),
'list':('Reference layers','Tick to show or hide layers on both planning maps. Add SHP, GeoPackage vector layers, GeoJSON or supported KML; remove from the current session or reload project registrations. These are visual references, not route restrictions or obstacle checks.'),
}
def hints_for(mode):
    if mode=='receiver':return dict(COMMON,**RECEIVER,**{k:EXTRAS[k] for k in ('play_rate','slider')})
    if mode=='source':return dict(COMMON,**SOURCE,turn_select=EXTRAS['turn_select'])
    return SPEED if mode=='speed' else GIS

def attach(widget,entry):
    title,detail=entry
    lines='<br/>'.join(html.escape(line) for line in textwrap.wrap(detail,78))
    tip=f'<b>{html.escape(title)}</b><br/><br/>{lines}'
    widget.setToolTip(tip);widget.setToolTipDuration(30000);widget.setWhatsThis(tip);widget.setAccessibleDescription(detail)
    parent=widget.parentWidget()
    if parent and isinstance(parent.layout(),W.QFormLayout):
        label=parent.layout().labelForField(widget)
        if label:
            label.setToolTip(tip);label.setToolTipDuration(30000);label.setWhatsThis(tip)
    return widget

def attach_fields(owner,mode):
    hints=hints_for(mode)
    for key,entry in hints.items():
        field=getattr(owner,key,None)
        if not isinstance(field,W.QWidget):
            item=getattr(owner,'fields',{}).get(key)
            field=item[0] if isinstance(item,tuple) else item
        if isinstance(field,W.QWidget):attach(field,entry)
    if getattr(owner,'fleet',None) is not None:
        for i,desc in enumerate(('Unique vessel name used in the schedule.','Projected Easting, metres. Blank only if Northing is also blank.','Projected Northing, metres. Blank only if Easting is also blank.')):
            owner.fleet.horizontalHeaderItem(i).setToolTip(desc)

def show_guide(parent,mode):
    dialog=W.QDialog(parent);dialog.setWindowTitle('Field guide · '+{'receiver':'Receiver planning','source':'Source planning','speed':'ROV speeds','gis':'GIS layers'}[mode])
    dialog.resize(760,650);v=W.QVBoxLayout(dialog)
    search=W.QLineEdit();search.setPlaceholderText('Search for a field, unit or keyword…');v.addWidget(search)
    body=W.QTextBrowser();body.setOpenExternalLinks(False);v.addWidget(body,1)
    def populate(value=''):
        term=value.casefold().strip()
        blocks=[]
        for title,detail in hints_for(mode).values():
            if term and term not in (title+' '+detail).casefold():continue
            blocks.append(f'<h3 style="color:#187782;margin-top:14px;margin-bottom:4px">{html.escape(title)}</h3><p style="color:#263b4e;margin-top:0px;line-height:1.4">{html.escape(detail)}</p>')
        body.setHtml('<html><body style="font-family:Segoe UI;font-size:11pt;margin:10px">' + (''.join(blocks) or '<p>No matching fields.</p>')+'</body></html>')
    search.textChanged.connect(populate);populate()
    close=W.QDialogButtonBox(W.QDialogButtonBox.Close);close.rejected.connect(dialog.reject);v.addWidget(close)
    (getattr(dialog,'exec',None) or dialog.exec_)()
