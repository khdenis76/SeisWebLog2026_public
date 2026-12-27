"""Standalone Qt survey optimizer: receiver and source planners."""
from __future__ import annotations
from datetime import datetime,timezone
from pathlib import Path
import math
import time
import tempfile
import sqlite3
import traceback
import numpy as np
from .qt import QtCore,QtGui,QtWidgets,Qt,Signal,Slot
from . import core
from .map_data import (Layer,COLORS,LABELS,RECEIVER_LAYERS,SOURCE_LAYERS,arr,
                       preview_layers,overview_bounds,receiver_route_layers,source_route_layers,
                       route_bounds,Playback,receiver_operation_layers,operation_bounds)
from .map_widget import SurveyMap
from .operation_ui import OperationPanel
from .production_ui import DailyProductionPanel,CumulativeProductionPanel,OperationLogWindow
from .hints import attach,attach_fields,hints_for,show_guide

W=QtWidgets
class WorkerSignals(QtCore.QObject):
    done=Signal(object);failed=Signal(str);finished=Signal()
class Worker(QtCore.QRunnable):
    def __init__(self,fn,*args):
        super().__init__();self.fn=fn;self.args=args;self.signals=WorkerSignals()
    @Slot()
    def run(self):
        try:self.signals.done.emit(self.fn(*self.args))
        except Exception as exc:self.signals.failed.emit(str(exc) or type(exc).__name__)
        finally:self.signals.finished.emit()

def combo(options):
    c=W.QComboBox()
    for label,value in options:c.addItem(label,value)
    return c
def spin(value,minimum,maximum,decimals=1):
    if decimals==0:w=W.QSpinBox()
    else:w=W.QDoubleSpinBox();w.setDecimals(decimals)
    w.setRange(minimum,maximum);w.setValue(value);w.setKeyboardTracking(False)
    return w
def group(title):
    box=W.QGroupBox(title);form=W.QFormLayout(box);form.setContentsMargins(12,13,12,10);form.setSpacing(7)
    return box,form
def label(text,objectname=None):
    w=W.QLabel(text);w.setWordWrap(True)
    if objectname:w.setObjectName(objectname)
    return w
def table(headers):
    t=W.QTableWidget(0,len(headers));t.setHorizontalHeaderLabels(headers)
    t.verticalHeader().hide();t.setAlternatingRowColors(True)
    t.setSelectionBehavior(W.QAbstractItemView.SelectRows)
    t.setEditTriggers(W.QAbstractItemView.NoEditTriggers)
    t.horizontalHeader().setStretchLastSection(True)
    return t
def fill_table(t,rows):
    t.setSortingEnabled(False);t.setRowCount(len(rows))
    for i,row in enumerate(rows):
        for j,val in enumerate(row):
            item=W.QTableWidgetItem(str(val))
            if isinstance(val,(int,float)):item.setTextAlignment(Qt.AlignRight|Qt.AlignVCenter)
            t.setItem(i,j,item)
    t.resizeColumnsToContents()
def button(text,handler=None,primary=False):
    b=W.QPushButton(text)
    if handler:b.clicked.connect(handler)
    if primary:b.setObjectName('primary')
    return b

class PlannerPage(W.QWidget):
    def __init__(self,mode,pool,parent=None):
        super().__init__(parent);self.mode=mode;self.pool=pool
        self.project=None;self.preview=None;self.plan=None;self.config=None
        self.input_generation=0;self.preview_generation=0
        self.workers=[];self.in_calculation=False;self.preview_busy=False
        self._quiet=False;self._pick_row=None;self._route=None;self._playback=None
        self._preview_layers=[];self._route_layers=[];self._operation_layers=[];self._selected_operation=None;self._selecting_operation=False;self.gis_layers=[];self._last_hover=0.;self._tree=None;self._tree_rows=[]
        self._elapsed=0.;self.timer=QtCore.QTimer(self);self.timer.setInterval(40);self.timer.timeout.connect(self._tick)
        self.selection_timer=QtCore.QTimer(self);self.selection_timer.setSingleShot(True);self.selection_timer.setInterval(75);self.selection_timer.timeout.connect(self._selection_changed)
        self.fields={}
        self._construct()
        attach_fields(self,self.mode)
        self._set_project_enabled(False)
    def _construct(self):
        root=W.QVBoxLayout(self);root.setContentsMargins(12,12,12,12);root.setSpacing(10)
        split=W.QSplitter(Qt.Horizontal);split.setChildrenCollapsible(False);root.addWidget(split,1)
        left=W.QWidget();ll=W.QVBoxLayout(left);ll.setContentsMargins(0,0,0,0)
        scroll=W.QScrollArea();scroll.setWidgetResizable(True);scroll.setFrameShape(W.QFrame.NoFrame)
        controls=W.QWidget();cl=W.QVBoxLayout(controls);cl.setContentsMargins(1,1,5,1);cl.setSpacing(11)
        guide=button('Field guide  ?',lambda:show_guide(self,self.mode))
        guide.setToolTip('Open searchable help for every planning input. You can also hover over labels or controls.')
        ll.addWidget(guide)
        scroll.setWidget(controls);ll.addWidget(scroll,1)
        self.calc=button('Calculate routes' if self.mode=='receiver' else 'Calculate source time',self.calculate,True);self.calc.setMinimumHeight(40);ll.addWidget(self.calc)
        split.addWidget(left);left.setMinimumWidth(345)
        box,f=group('Preplot and scope')
        self.layout=combo([]);self.layout.currentIndexChanged.connect(self._layout_changed);f.addRow('Tier / point index',self.layout)
        self.line_list=W.QListWidget();self.line_list.setMinimumHeight(150);self.line_list.setMaximumHeight(185)
        self.line_list.itemChanged.connect(self._line_changed);f.addRow(self.line_list)
        row=W.QHBoxLayout();row.addWidget(button('Select all',lambda:self._select_all(True)));row.addWidget(button('Clear',lambda:self._select_all(False)))
        f.addRow(row);self.line_count=label('No preplot lines','muted');f.addRow(self.line_count)
        if self.mode=='receiver':
            self.operation=combo([('Deployment','Deployment'),('Recovery','Recovery')])
            self.operation.currentIndexChanged.connect(self._mode_changed);f.addRow('Operation',self.operation)
            self.progress=W.QCheckBox('Plan remaining work only (DSR)');self.progress.toggled.connect(self.invalidate);f.addRow(self.progress)
            f.addRow(label('Uses deployment / recovery timestamp presence. Match by line and station.','muted'))
        cl.addWidget(box)
        box,f=group('Fleet and start')
        self.vessel_count=spin(1,1,50,0);self.vessel_count.valueChanged.connect(self._vessel_count_changed);f.addRow('Number of vessels',self.vessel_count)
        self.fleet=table(['Vessel','Start E (m)','Start N (m)']);self.fleet.setEditTriggers(W.QAbstractItemView.DoubleClicked|W.QAbstractItemView.EditKeyPressed|W.QAbstractItemView.AnyKeyPressed)
        self.fleet.setMinimumHeight(94);self.fleet.setMaximumHeight(115);self.fleet.horizontalHeader().setSectionResizeMode(W.QHeaderView.Stretch)
        self.fleet.itemChanged.connect(self._fleet_changed);self.fleet.itemSelectionChanged.connect(self._fleet_selected)
        f.addRow(self.fleet)
        pickrow=W.QHBoxLayout();self.pick=button('Pick start on map',self._toggle_pick);self.pick.setCheckable(True);pickrow.addWidget(self.pick)
        pickrow.addWidget(button('Clear start',self._clear_start));f.addRow(pickrow)
        f.addRow(label('Select a vessel row, then Pick. Blank E/N uses the first assigned station or run-in.','muted'))
        self.start=W.QDateTimeEdit(QtCore.QDateTime.currentDateTimeUtc())
        self.start.setDisplayFormat("yyyy-MM-dd HH:mm 'UTC'");self.start.setCalendarPopup(True);self.start.setTimeSpec(Qt.UTC)
        self.start.dateTimeChanged.connect(self.invalidate)
        self.now=W.QCheckBox('Start at calculation time (UTC)');self.now.setChecked(True);self.now.toggled.connect(self.start.setDisabled);self.now.toggled.connect(self.invalidate);self.start.setDisabled(True)
        f.addRow(self.now);f.addRow('Start UTC',self.start);cl.addWidget(box)
        self._quiet=True;self._resize_fleet(1);self._quiet=False
        if self.mode=='receiver':
            box,f=group('Receiver operation')
            self.dual=W.QCheckBox('Pair compatible line sections (two ROVs)');self.dual.setChecked(True);self.dual.toggled.connect(self.invalidate);f.addRow(self.dual)
            self.direction=combo([('Nearest feasible end','auto'),('Low → high station','ascending'),('High → low station','descending')]);self.direction.currentIndexChanged.connect(self.invalidate);f.addRow('Line direction',self.direction)
            self._add_field(f,'vessel','Vessel working (kn)',.8/core.KNOT,.001,40,3,True)
            self._add_field(f,'transit','In-water transit (kn)',1.5,.001,60,3,True)
            self._add_field(f,'transit_long','Onboard transit (kn)',6,.001,60,3,True)
            self._add_field(f,'transit_limit','Max in-water transit (m)',1000,0,100000,1)
            self._add_field(f,'transit_allowance','Onboard ROV allowance (min)',0,0,1440,1)
            self._add_field(f,'offset','Max ROV offset (m)',500,1,100000,1)
            self._add_field(f,'minimum','Min ROV separation (m)',50,0,100000,1)
            self._add_field(f,'delay','Basket reload / unload (min)',30,0,1440,1)
            self.service_both=W.QCheckBox('Service both baskets during a required pause');self.service_both.setChecked(True);self.service_both.toggled.connect(self.invalidate)
            self.service_both.setToolTip('When one ROV requires basket service, also top up or unload the other used basket in the same configured pause. Uncheck to service only the ROV(s) that need capacity.')
            f.addRow(self.service_both)
            cl.addWidget(box)
            box,f=group('ROV equipment')
            for i in range(2):
                f.addRow(label('ROV '+('A' if i==0 else 'B'),'sectionLabel'))
                self._add_field(f,'rate'+str(i),'Travel speed (kn)',.7,.001,30,3,True)
                self._add_field(f,'sec'+str(i),'Handling (s / node)',60,.1,86400,1)
                self._add_field(f,'cap'+str(i),'Basket capacity',56,1,100000,0)
            cl.addWidget(box)
        else:
            box,f=group('Shooting order')
            self.sequence=combo([('Optimize line changes','auto'),('Adjacent lines','adjacent'),('Skip and return','skip')]);self.sequence.currentIndexChanged.connect(self.invalidate);f.addRow('Sequence',self.sequence)
            self._add_field(f,'step','Line step',2,2,10000,0)
            self.direction=combo([('Fastest entry','auto'),('Alternate SP direction','alternate'),('Low → high SP','ascending'),('High → low SP','descending')]);self.direction.currentIndexChanged.connect(self.invalidate);f.addRow('Direction',self.direction)
            cl.addWidget(box)
            box,f=group('Source production')
            self._add_field(f,'speed','Shooting speed (kn)',4.5,.001,40,3,True)
            self._add_field(f,'transit','Transit speed (kn)',8,.001,60,3,True)
            self._add_field(f,'interval','Minimum shot interval (s)',0,0,3600,2)
            self.track=combo([('Straight fitted heading','straight'),('Smooth spline','spline')]);self.track.currentIndexChanged.connect(self.invalidate);f.addRow('Sail line',self.track)
            self._add_field(f,'window','Spline window (SP)',41,5,501,0)
            self._add_field(f,'lead','Run-in (m)',500,0,100000,1)
            self._add_field(f,'tail','Run-out (m)',250,0,100000,1)
            cl.addWidget(box)
            box,f=group('Turns and delays')
            self.style=combo([('Fastest feasible','auto'),('Prefer teardrop','drop'),('Arc–straight–arc','tangent')]);self.style.currentIndexChanged.connect(self.invalidate);f.addRow('Turn shape',self.style)
            self._add_field(f,'radius','Turning radius (m)',500,.1,1000000,1)
            self._add_field(f,'turnSpeed','Turn speed (kn)',4,.001,40,3,True)
            self._add_field(f,'turn','Extra turn (min)',0,0,1440,1)
            self._add_field(f,'efficiency','Efficiency (%)',90,.01,100,2)
            cl.addWidget(box)
        cl.addWidget(label('Planning estimate only. Review equipment settings, current, weather, constraints and navigation safety before use.','muted'))
        cl.addStretch(1)
        right=W.QWidget();rl=W.QVBoxLayout(right);rl.setContentsMargins(10,0,0,0);rl.setSpacing(9);split.addWidget(right);split.setSizes([370,920]);split.setStretchFactor(1,1)
        # KPI strip
        cards=W.QHBoxLayout()
        self.kpis={}
        for k,title in [('work','Stations' if self.mode=='receiver' else 'Shotpoints'),('duration','Calendar days'),('eoj','Forecast EOJ (UTC)'),('savings','vs fixed order')]:
            frame=W.QFrame();frame.setObjectName('metricCard');lay=W.QVBoxLayout(frame);lay.setContentsMargins(13,9,13,9)
            lay.addWidget(label(title,'muted'));val=label('—','metric');lay.addWidget(val);cards.addWidget(frame,1);self.kpis[k]=val
        rl.addLayout(cards)
        allowance=W.QHBoxLayout()
        for key,title in [('weather_pct','Weather standby (%)'),('technical_pct','Technical downtime (%)')]:
            txt=label(title);attach(txt,hints_for(self.mode)[key]);allowance.addWidget(txt)
            w=spin(0,0,99.9,1);w.setSuffix(' %');w.setMaximumWidth(90);w.valueChanged.connect(self.invalidate)
            self.fields[key]=(w,False);allowance.addWidget(w)
        allowance.addStretch(1)
        allowance.addWidget(label('Calendar shares · exclude from source efficiency' if self.mode=='source' else 'Non-overlapping calendar shares','muted'))
        rl.addLayout(allowance)
        self.notice=label('Open a SeisWebLog project or import independent preplots.','info');rl.addWidget(self.notice)
        self.progress_label=label('','muted');rl.addWidget(self.progress_label)
        self.calendar_label=label('','muted');rl.addWidget(self.calendar_label)
        toolbar=W.QHBoxLayout()
        self.scenario=combo([('Avoid long transit (recommended)','recommended'),('Fastest tested','fastest'),('Fixed order','baseline')] if self.mode=='receiver' else [('Recommended','recommended'),('Fixed order','baseline')]);self.scenario.currentIndexChanged.connect(self._scenario_changed);toolbar.addWidget(self.scenario)
        if self.mode=='receiver':self.scenario.setToolTip('Recommended minimizes long onboard transit distance, then elapsed time. Fastest tested minimizes elapsed time, including both transfer speeds and allowances.')
        self.route=combo([]);self.route.currentIndexChanged.connect(self._route_changed);toolbar.addWidget(self.route,1)
        toolbar.addWidget(button('Fit survey',lambda:self._show_map_fit(False)));toolbar.addWidget(button('Fit route',lambda:self._show_map_fit(True)))
        self.refresh=button('Refresh DSR' if self.mode=='receiver' else 'Refresh preplot',self.refresh_preview);toolbar.addWidget(self.refresh)
        self.export=button('Export Excel',self.export_plan);self.export.setEnabled(False);toolbar.addWidget(self.export)
        rl.addLayout(toolbar)
        self.results_tabs=W.QTabWidget();rl.addWidget(self.results_tabs,1)
        self.map_page=W.QWidget();self.results_tabs.addTab(self.map_page,'Map and schedule')
        self.operation_panel=OperationPanel(self.mode)
        self.results_tabs.addTab(self.operation_panel,'Operation time')
        if self.mode=='receiver':
            self.daily_panel=DailyProductionPanel()
            self.cumulative_panel=CumulativeProductionPanel()
            self.log_window=OperationLogWindow(self);self._log_opened=False
            self.log_panel=self.log_window.panel
            self.log_panel.operation_selected.connect(self._select_operation)
            self.results_tabs.addTab(self.daily_panel,'Daily production')
            self.results_tabs.addTab(self.cumulative_panel,'Cumulative production')
            self.log_button=button('Open operation log…',self._open_operation_log)
            self.log_button.setToolTip('Open a separate, non-modal log window. Select an operation to highlight its exact map section.')
            self.log_button.setEnabled(False);self.results_tabs.setCornerWidget(self.log_button,Qt.TopRightCorner)
        rl=W.QVBoxLayout(self.map_page);rl.setContentsMargins(5,5,5,4);rl.setSpacing(7)
        self.map=SurveyMap();self.map.clicked.connect(self._picked);self.map.hovered.connect(self._hovered)
        rl.addWidget(self.map,5)
        self.map_info=label('Hover for projected E/N coordinates. Scroll to zoom; drag to pan.','muted');rl.addWidget(self.map_info)
        self.legend=W.QGridLayout();self.legend.setSpacing(5);self.visible={}
        keys=RECEIVER_LAYERS if self.mode=='receiver' else SOURCE_LAYERS
        for i,k in enumerate(keys):
            cb=W.QCheckBox(LABELS[k]);cb.setChecked(True);cb.setStyleSheet(f'color:{COLORS[k]};font-weight:600;')
            cb.toggled.connect(lambda checked,key=k:self._visibility(key,checked));self.visible[k]=True;self.legend.addWidget(cb,i//5,i%5)
        rl.addLayout(self.legend)
        if self.mode=='receiver':
            self.focus_strip=W.QWidget();focus_layout=W.QHBoxLayout(self.focus_strip);focus_layout.setContentsMargins(0,0,0,0)
            self.focus_info=label('','info');self.focus_info.setStyleSheet('color:#86198f;background:#fae8ff;padding:5px;border-radius:4px;')
            focus_layout.addWidget(self.focus_info,1)
            focus_layout.addWidget(button('Clear highlight',lambda:self._clear_operation_focus()))
            rl.addWidget(self.focus_strip);self.focus_strip.hide()
            playback=W.QHBoxLayout();self.play=button('Play',self._toggle_play);playback.addWidget(self.play)
            self.slider=W.QSlider(Qt.Horizontal);self.slider.setRange(0,10000);self.slider.valueChanged.connect(self._seek);playback.addWidget(self.slider,1)
            self.play_rate=combo([('60×',60),('600×',600),('3600×',3600)]);self.play_rate.setCurrentIndex(1);playback.addWidget(self.play_rate)
            self.play_time=label('0.00 h','muted');playback.addWidget(self.play_time)
            rl.addLayout(playback);self.activity=label('','muted');rl.addWidget(self.activity)
            self.fleet_summary=table(['Vessel','Lines','Nodes','Calendar days','Vessel track (NM)','Deadhead transit (NM)','Forecast EOJ UTC'])
        else:
            control=W.QHBoxLayout()
            self.turn_select=combo([]);self.turn_select.currentIndexChanged.connect(self._turn_changed);control.addWidget(label('Inspect line change'),0);control.addWidget(self.turn_select,1)
            self.turn_info=label('','muted');control.addWidget(self.turn_info,2);rl.addLayout(control)
            self.fleet_summary=table(['Vessel','Lines','Shots','Calendar days','Production (NM)','Forecast EOJ UTC'])
        self.fleet_summary.setMinimumHeight(80);self.fleet_summary.setMaximumHeight(106);rl.addWidget(self.fleet_summary)
        if self.mode=='source':
            self.line_summary=table(['SL','First SP','Last SP','Shots','First shot working UTC','Last shot working UTC','Finish working UTC','Turn'])
            self.line_summary.setMinimumHeight(95);self.line_summary.setMaximumHeight(140);rl.addWidget(self.line_summary)
    def _add_field(self,f,key,title,value,lo,hi,decimals,speed=False):
        obj=spin(value,lo,hi,decimals);obj.valueChanged.connect(self.invalidate);self.fields[key]=(obj,speed);f.addRow(title,obj)
    def _submit(self,fn,*args,on_done,on_error,on_finished=None):
        w=Worker(fn,*args);self.workers.append(w)
        w.signals.done.connect(on_done);w.signals.failed.connect(on_error)
        def end():
            if w in self.workers:self.workers.remove(w)
            if on_finished:on_finished()
        w.signals.finished.connect(end);self.pool.start(w)
    def _set_project_enabled(self,on):
        self.calc.setEnabled(on and not self.in_calculation)
        self.refresh.setEnabled(on)
    def set_project(self,project,layouts):
        self.selection_timer.stop();self.preview_generation+=1;self.input_generation+=1;self._cancel_pick();self._stop()
        # A start picked in another project may be in a different coordinate system.
        changed=self.project is None or self.project.path!=project.path
        if changed:
            self._quiet=True
            for i in range(self.fleet.rowCount()):
                for j in (1,2):self.fleet.item(i,j).setText('')
            self._quiet=False
        self.project=project;self.preview=None;self._tree=None;self._tree_rows=[];self._layouts=layouts
        self._quiet=True;self.layout.clear()
        keys=sorted({(int(r[0]),int(r[1])) for r in layouts if r[0] is not None and r[1] is not None})
        for a,b in keys:self.layout.addItem(f'{a} / {b}',f'{a}/{b}')
        self._quiet=False
        self._set_project_enabled(bool(keys))
        self._layout_changed()
        if not keys:
            self.notice.setText('No '+('receiver' if self.mode=='receiver' else 'source')+' preplots available. Import preplots or open another project.')
    def _layout_changed(self,*_):
        if self._quiet:return
        self._quiet=True;self.line_list.clear()
        key=self.layout.currentData()
        for r in getattr(self,'_layouts',[]):
            if f'{r[0]}/{r[1]}'!=key:continue
            it=W.QListWidgetItem(f'{("RL" if self.mode=="receiver" else "SL")} {r[2]}    ·    {r[3]:,} points')
            it.setData(Qt.UserRole,int(r[2]));it.setFlags(it.flags()|Qt.ItemIsUserCheckable)
            it.setToolTip('Tick to include this line in the next calculation. Displayed points are the full preplot count.')
            it.setCheckState(Qt.Checked if self.mode=='source' or self.line_list.count()<2 else Qt.Unchecked);self.line_list.addItem(it)
        self._quiet=False;self.refresh_preview()
    def selected(self):
        return {int(self.line_list.item(i).data(Qt.UserRole)) for i in range(self.line_list.count()) if self.line_list.item(i).checkState()==Qt.Checked}
    def _line_changed(self,*_):
        if self._quiet:return
        self.invalidate();self.selection_timer.start()
    def _select_all(self,on):
        self._quiet=True
        for i in range(self.line_list.count()):self.line_list.item(i).setCheckState(Qt.Checked if on else Qt.Unchecked)
        self._quiet=False;self.invalidate();self._selection_changed()
    def _selection_changed(self):
        self.line_count.setText(f'{len(self.selected())} of {self.line_list.count()} lines selected')
        self._build_preview_layers();self._update_map()
    def refresh_preview(self,*_):
        self.invalidate()
        self.preview_generation+=1;token=self.preview_generation
        self.preview=None;self._tree=None;self._tree_rows=[];self._preview_layers=[]
        self._selection_changed()
        if not self.project or not self.layout.currentData():return
        self.preview_busy=True;self.notice.setText('Reading preplot / DSR overview…')
        def done(val):
            if token!=self.preview_generation:return
            self.preview_busy=False;self.preview=val;self._build_preview_layers();self._build_tree()
            self._update_map();self.fit_route() if self.plan else self.fit_survey()
            self.notice.setText('Ready. '+(' '.join(val.get('warnings',[])) or 'Pick vessel starts and calculate.'))
        def error(msg):
            if token==self.preview_generation:self.preview_busy=False;self.notice.setText('Map preview: '+msg)
        self._submit(core.read_preview,self.project.path,self.mode,self.layout.currentData(),on_done=done,on_error=error)
    def _build_preview_layers(self):
        selected=self.selected()
        self._preview_layers=preview_layers(self.mode,self.preview,selected)
        if not self.preview:self.progress_label.setText('');return
        if self.mode=='receiver':
            counts={k:0 for k in ('pending','deployed','recovered','unknown')}
            for row in self.preview['points']:
                if row[0] in selected:counts[row[4]]+=1
            total=self.preview['counts']
            self.progress_label.setText('Selected / layout:   '+ '   ·   '.join(f'{LABELS[k]} {v:,} / {total.get(k,0):,}' for k,v in counts.items()))
        else:self.progress_label.setText(f'{len(self.preview["lines"]):,} source lines · endpoint overview before detailed calculation')
    def _build_tree(self):
        if self.mode!='receiver' or not self.preview:return
        self._tree_rows=self.preview.get('points',[])
        if not self._tree_rows:return
        try:
            from scipy.spatial import cKDTree
            self._tree=cKDTree(np.asarray([[r[5],r[6]] for r in self._tree_rows]))
        except ImportError:self._tree=None
    def _hovered(self,e,n,tolerance):
        if time.monotonic()-self._last_hover<.07:return
        self._last_hover=time.monotonic()
        text=f'E {e:,.2f} m   N {n:,.2f} m'
        if self._tree is not None and self._tree_rows:
            k=min(8,len(self._tree_rows));d,i=self._tree.query([e,n],k=k)
            for distance,idx in zip(np.atleast_1d(d),np.atleast_1d(i)):
                r=self._tree_rows[int(idx)]
                if distance<=tolerance and self.visible.get(r[4],True):
                    text+=f'   |   RL {r[0]} STA {r[1]} · {LABELS[r[4]]} · {r[10]}'
                    if r[7]:text+=' · Node '+r[7]
                    if r[9]:text+=' · '+r[9]
                    if r[8]:text+=' · '+r[8]
                    break
        self.map_info.setText(text)
    def _mode_changed(self,*_):
        if self._quiet:return
        self._quiet=True
        for k in ('sec0','sec1'):self.fields[k][0].setValue(90 if self.operation.currentData()=='Recovery' else 60)
        self._quiet=False;self.invalidate()
    def _resize_fleet(self,n):
        old=self.fleet.rowCount();self.fleet.setRowCount(n)
        for i in range(old,n):
            for j,v in enumerate((f'{("Vessel" if self.mode=="receiver" else "Source")} {i+1}','','')):
                self.fleet.setItem(i,j,W.QTableWidgetItem(v))
        if self.fleet.currentRow()<0 and n:self.fleet.selectRow(0)
    def _vessel_count_changed(self,n):
        self._cancel_pick();self._quiet=True;self._resize_fleet(n);self._quiet=False;self.invalidate();self._update_map()
    def _fleet_selected(self):
        if not self._quiet and self._pick_row is not None and self.fleet.currentRow()!=self._pick_row:self._cancel_pick()
    def _fleet_changed(self,*_):
        if self._quiet:return
        self.invalidate();self._update_map()
    def _fleet_data(self,strict=True):
        items=[]
        for i in range(self.fleet.rowCount()):
            name,e,n=[self.fleet.item(i,j).text().strip() if self.fleet.item(i,j) else '' for j in range(3)]
            start=''
            if e or n:
                try:
                    a,b=float(e),float(n)
                    if not math.isfinite(a) or not math.isfinite(b):raise ValueError
                    start=f'{a:.2f},{b:.2f}'
                except ValueError:
                    if strict:raise ValueError(f'{name or "Vessel "+str(i+1)}: enter both valid E and N coordinates.')
            if strict and not name:raise ValueError('Each vessel needs a name.')
            items.append(dict(name=name or f'Vessel {i+1}',start=start))
        if strict and len({r['name'].casefold() for r in items})!=len(items):raise ValueError('Vessel names must be unique.')
        return items
    def _toggle_pick(self,*_):
        if self._pick_row is not None:self._cancel_pick();return
        row=self.fleet.currentRow()
        if row<0 or (not self.preview and not self.plan):
            self.pick.setChecked(False);self.notice.setText('Select a vessel and load a preplot map first.');return
        self.results_tabs.setCurrentIndex(0)
        self._pick_row=row;self.pick.setChecked(True);self.map.set_picking(True)
        self.notice.setText(f'Click map to assign start for {self._fleet_data(False)[row]["name"]}. Escape cancels.')
    def _cancel_pick(self):
        self._pick_row=None
        if hasattr(self,'pick'):
            self.pick.setChecked(False);self.map.set_picking(False) if hasattr(self,'map') else None
    def _picked(self,e,n):
        if self._pick_row is None:return
        row=self._pick_row;name=self._fleet_data(False)[row]['name']
        self._quiet=True;self.fleet.item(row,1).setText(f'{e:.2f}');self.fleet.item(row,2).setText(f'{n:.2f}');self._quiet=False
        self._cancel_pick();self.invalidate();self._update_map();self.notice.setText(f'{name} start set. Calculate routes.')
    def _clear_start(self,*_):
        row=self.fleet.currentRow()
        if row<0:return
        self._quiet=True
        for j in (1,2):self.fleet.item(row,j).setText('')
        self._quiet=False;self._cancel_pick();self.invalidate();self._update_map()
    def _start_layers(self):
        points=[];labels=[]
        for r in self._fleet_data(False):
            if r['start']:points.append(list(map(float,r['start'].split(','))));labels.append(r['name']+' start')
        if not points:return []
        p=arr(points)
        return [Layer('starts',p,size=13,symbol='d'),Layer('starts',p,kind='text',labels=labels)]
    def _visibility(self,key,on):
        self.visible[key]=on;self.map.set_visibility(self.visible)
        if self.mode=='receiver' and self._playback:self._show_playback()
    def _update_map(self):
        self.map.set_layers(self.gis_layers+self._preview_layers+self._route_layers+self._start_layers(),self.visible)
        if self._operation_layers:self.map.set_operation_focus(self._operation_layers)
        if self.mode=='receiver' and self._playback:self._show_playback()
    def set_gis_layers(self,layers):
        new=[item for layer in layers for item in layer.items]
        unchanged=len(new)==len(self.gis_layers) and all(a is b for a,b in zip(new,self.gis_layers))
        self.gis_layers=new
        for key in list(self.visible):
            if key.startswith('gis:'):self.visible.pop(key)
        self.visible.update({layer.key:layer.visible for layer in layers})
        if unchanged:self.map.set_visibility(self.visible)
        else:self._update_map()
    def fit_gis(self):
        b=route_bounds([l for l in self.gis_layers if self.visible.get(l.key,True)])
        if b:self.map.set_range(b)
    def _show_map_fit(self,route):
        self.results_tabs.setCurrentIndex(0)
        self.fit_route() if route else self.fit_survey()
    def fit_survey(self,*_):
        b=overview_bounds(self.mode,self.preview)
        if b:self.map.set_range(b)
    def fit_route(self,*_):
        b=route_bounds(self._route_layers+self._start_layers())
        if b:self.map.set_range(b)
        else:self.fit_survey()
    def invalidate(self,*_):
        if self._quiet:return
        self.input_generation+=1
        had_plan=self.plan is not None
        self.plan=None;self.config=None;self._route=None;self._route_layers=[];self._playback=None;self._stop()
        if hasattr(self,'export'):self.export.setEnabled(False)
        if hasattr(self,'kpis'):
            for w in self.kpis.values():w.setText('—')
            self.calendar_label.setText('')
            if had_plan:
                self.operation_panel.clear()
                if self.mode=='receiver':
                    self.daily_panel.clear();self.cumulative_panel.clear();self.log_panel.clear();self._clear_operation_focus()
            if self.mode=='receiver':self.log_button.setEnabled(False)
            self.fleet_summary.setRowCount(0)
            self.route.blockSignals(True);self.route.clear();self.route.blockSignals(False)
            if self.mode=='source':self.line_summary.setRowCount(0);self.turn_select.blockSignals(True);self.turn_select.clear();self.turn_select.blockSignals(False);self.turn_info.setText('')
            else:self.play_time.setText('0.00 h');self.activity.setText('')
        if had_plan:self.notice.setText('Settings changed. Recalculate to update the plan.');self._update_map()
    def build_config(self):
        if not self.project or not self.layout.currentData():raise ValueError('Open a project with preplots.')
        selected=sorted(self.selected())
        if not selected:raise ValueError('Select at least one line.')
        if self.now.isChecked():start=core.now_utc()
        else:start=self.start.dateTime().toUTC().toString(Qt.ISODate)
        c=dict(layout=self.layout.currentData(),lines=selected,fleet=self._fleet_data(),direction=self.direction.currentData(),startUTC=start)
        c.update({k:(w.value()*core.KNOT if speed else w.value()) for k,(w,speed) in self.fields.items()})
        if self.mode=='receiver':
            c.update(mode=self.operation.currentData(),progress=self.progress.isChecked(),dual=self.dual.isChecked(),service_both=self.service_both.isChecked())
        else:c.update(sequence=self.sequence.currentData(),track=self.track.currentData(),style=self.style.currentData())
        return c
    def calculate(self,*_):
        if self.in_calculation:return
        try:c=self.build_config()
        except ValueError as exc:self.notice.setText(str(exc));return
        self._cancel_pick();self.invalidate();token=self.input_generation
        self.in_calculation=True;self.calc.setEnabled(False);self.notice.setText('Calculating. You can inspect the map while the engine runs.')
        def done(r):
            if token!=self.input_generation:return
            self.plan=r;self.config=c;self.export.setEnabled(True);self._scenario_changed()
            self.notice.setText('Plan complete. '+(f'{r["excluded"]:,} stations excluded by DSR filter.' if self.mode=='receiver' else 'Review source turn geometry and timing.'))
        def error(msg):
            if token==self.input_generation:self.notice.setText('Calculation: '+msg)
        def finished():
            self.in_calculation=False;self._set_project_enabled(bool(self.project and self.layout.currentData()))
        self._submit(core.calculate,self.project.path,self.mode,c,on_done=done,on_error=error,on_finished=finished)
    def _scenario_changed(self,*_):
        if not self.plan:return
        r=self.plan[self.scenario.currentData()]
        self._stop();self.kpis['work'].setText(f'{self.plan["count" if self.mode=="receiver" else "shots"]:,}')
        self.kpis['duration'].setText(f'{r["calendar_seconds"]/86400:.3f} d')
        self.kpis['eoj'].setText(r['calendar_eoj'].replace(' UTC',''))
        delta=(self.plan['baseline']['calendar_seconds']-r['calendar_seconds'])/3600
        self.calendar_label.setText(f'Working schedule {r["working_seconds"]/3600:,.2f} h  ·  Weather {r["weather_seconds"]/3600:,.2f} h  ·  Technical {r["technical_seconds"]/3600:,.2f} h  ·  Calendar {r["calendar_seconds"]/3600:,.2f} h')
        if self.mode=='receiver':
            self.calendar_label.setText(self.calendar_label.text()+f'  ·  In-water transit {r["short_transit_seconds"]/3600:.2f} h  ·  Onboard transit {r["long_transit_seconds"]/3600:.2f} h')
        self.kpis['savings'].setText(f'{delta:+.2f} h saved')
        self.route.blockSignals(True);self.route.clear()
        rows=[]
        for i,v in enumerate(r['routes']):
            self.route.addItem(v['name'],i)
            if self.mode=='receiver':rows.append([v['name'],len(v['lines']),v['count'],f'{v["calendar_seconds"]/86400:.3f}',f'{v["km"]/1.852:.2f}',f'{v["transit_km"]/1.852:.2f}',v['calendar_eoj']])
            else:rows.append([v['name'],len(v['rows']),v['shots'],f'{v["calendar_seconds"]/86400:.3f}',f'{v["metres"]/1852:.2f}',v['calendar_eoj']])
        for v in r.get('idle',self.plan.get('idle',[])):rows.append([v,0,0,'Idle','—','—','—'] if self.mode=='receiver' else [v,0,0,'Idle','—','—'])
        fill_table(self.fleet_summary,rows);self.route.blockSignals(False);self._route_changed()
    def _route_changed(self,*_):
        if not self.plan or self.route.currentData() is None:return
        self._stop()
        scenario=self.plan[self.scenario.currentData()]
        self._route=scenario['routes'][self.route.currentData()]
        self.operation_panel.set_plan(scenario,self.config,self.route.currentData(),self.scenario.currentText())
        if self.mode=='receiver':
            self._clear_operation_focus(clear_row=not self._selecting_operation)
            self.log_button.setEnabled(True)
            actual=self.plan.get('actual_daily',{})
            self.daily_panel.set_plan(scenario,self.config,self.route.currentData(),self.scenario.currentText(),actual)
            self.cumulative_panel.set_plan(scenario,self.config,self.route.currentData(),self.scenario.currentText(),actual)
            self.log_panel.set_plan(scenario,self.config,self.route.currentData(),self.scenario.currentText(),actual)
            self._route_layers=receiver_route_layers(self._route);self._playback=Playback(self._route)
            self._elapsed=0;self.slider.blockSignals(True);self.slider.setValue(0);self.slider.blockSignals(False)
            self._update_map();self.fit_route()
        else:
            self.turn_select.blockSignals(True);self.turn_select.clear();self.turn_select.addItem('All line changes',-1)
            rows=self._route['rows']
            for i,r in enumerate(rows):
                if i:self.turn_select.addItem(f'SL {rows[i-1]["line"]} → {r["line"]} · {r["pattern"]}',i)
            self.turn_select.blockSignals(False)
            fill_table(self.line_summary,[[r['line'],r['first'],r['last'],r['shots'],r['firstUTC'],r['lastUTC'],r['end'],r['pattern']] for r in rows])
            self._turn_changed()
    def _open_operation_log(self,*_):
        if not self.plan:return
        if not self._log_opened:
            # Initial position near the bottom of the main screen, leaving
            # map context above. Later opens respect the user's geometry.
            handle=self.window().windowHandle()
            screen=handle.screen() if handle is not None else W.QApplication.primaryScreen()
            if screen is not None:
                area=screen.availableGeometry()
                width=max(self.log_window.minimumWidth(),min(1080,area.width()-32))
                height=max(self.log_window.minimumHeight(),min(450,int(area.height()*.42)))
                self.log_window.resize(width,height)
                self.log_window.move(area.left()+16,max(area.top(),area.bottom()-height-40))
            self._log_opened=True
        if self.log_window.isMinimized():self.log_window.showNormal()
        else:self.log_window.show()
        self.log_window.raise_();self.log_window.activateWindow()

    def _clear_operation_focus(self,clear_row=True):
        self._operation_layers=[];self._selected_operation=None
        if hasattr(self,'focus_strip'):
            self.focus_strip.hide();self.focus_info.clear()
        if hasattr(self,'map'):self.map.set_operation_focus([])
        if clear_row and hasattr(self,'log_panel'):self.log_panel.clear_selection(notify=False)

    def _select_operation(self,operation):
        if operation is None:
            self._clear_operation_focus(clear_row=False);return
        if not self.plan or self.mode!='receiver':return
        scenario=self.plan[self.scenario.currentData()]
        if self.log_panel.scenario is not scenario:return
        index=operation['route_index']
        if not 0<=index<len(scenario['routes']):return
        combo_index=self.route.findData(index)
        if combo_index<0:return
        # Fleet log selection may target a different vessel. Preserve the
        # selected log row while changing the main map route.
        self._selecting_operation=True
        try:
            if self.route.currentData()!=index:self.route.setCurrentIndex(combo_index)
        finally:self._selecting_operation=False
        main_tabs=getattr(self.window(),'tabs',None)
        if main_tabs is not None and main_tabs.indexOf(self)>=0:main_tabs.setCurrentWidget(self)
        self.results_tabs.setCurrentWidget(self.map_page)
        self._stop();self._cancel_pick()
        self._selected_operation=operation
        self._operation_layers=receiver_operation_layers(scenario['routes'][index],operation)
        self.map.set_operation_focus(self._operation_layers)
        self.focus_info.setText(operation['vessel']+' · '+operation['description']);self.focus_strip.show()
        # Seek to the start in solver working seconds (not rounded UTC or
        # the uniformly scaled calendar forecast). Do not start animation.
        self._elapsed=math.nextafter(operation['start'],operation['end'])
        self.slider.blockSignals(True);self.slider.setValue(round(10000*self._elapsed/max(self._route['seconds'],1e-9)));self.slider.blockSignals(False)
        self._show_playback()
        if self.log_panel.zoom.isChecked():
            extent=operation_bounds(self._operation_layers)
            if extent:self.map.set_range(extent)

    def _turn_changed(self,*_):
        if not self.plan or self._route is None:return
        i=self.turn_select.currentData()
        self._route_layers=source_route_layers(self.plan,self._route,None if i is None or i<0 else i)
        if i is not None and i>=0:
            r=self._route['rows'][i];self.turn_info.setText(f'{r["code"]} · {(r["arc"]+r["travel"])/1852:.2f} NM · {(r["turn"]+r["transit"])/60:.2f} min'+(' · tangent fallback' if r['fallback'] else ''))
        else:self.turn_info.setText(f'{self._route["arc"]/1852:.2f} NM arcs · {self._route["travel"]/1852:.2f} NM straight transit')
        self._update_map()
        if i is not None and i>=0:
            r=self._route['rows'][i];points=[p for kind,line in r['path'] for p in line]
            from .map_data import bounds
            self.map.set_range(bounds(points))
        else:self.fit_route()
    def _stop(self):
        self.timer.stop()
        if hasattr(self,'play'):self.play.setText('Play')
    def _toggle_play(self,*_):
        if not self._playback:return
        if self.timer.isActive():self._stop();return
        if self._elapsed>=self._route['seconds']:self._elapsed=0
        self._last_time=time.monotonic();self.play.setText('Pause');self.timer.start()
    def _tick(self):
        if not self._playback:self._stop();return
        now=time.monotonic();self._elapsed=min(self._route['seconds'],self._elapsed+(now-self._last_time)*self.play_rate.currentData());self._last_time=now
        self.slider.blockSignals(True);self.slider.setValue(round(10000*self._elapsed/max(self._route['seconds'],1e-9)));self.slider.blockSignals(False)
        self._show_playback()
        if self._elapsed>=self._route['seconds']:self._stop()
    def _seek(self,v):
        if not self._playback:return
        self._elapsed=v/10000*self._route['seconds'];self._show_playback()
    def _show_playback(self):
        if not self._playback:return
        p,event=self._playback.at(self._elapsed);self.map.moving(p,self.visible)
        self.play_time.setText(f'{self._elapsed/3600:.2f} / {self._route["seconds"]/3600:.2f} work h')
        if event:
            active='  '.join(f'{rov} RL {n[0]} STA {n[1]}' for rov,n in zip('AB',event['n']) if n)
            self.activity.setText(('Transit — ROVs onboard' if event.get('transit_mode')=='onboard' else 'Transit — ROVs in water' if event.get('transit_mode')=='in_water' else event['kind'])+'  '+active if event['kind']=='Transit' else event['kind']+'  '+active)
    def export_plan(self,*_):
        if not self.plan:return
        path,_=W.QFileDialog.getSaveFileName(self,'Save planning workbook',f'{self.mode}_plan.xlsx','Excel workbook (*.xlsx)')
        if not path:return
        if not path.lower().endswith('.xlsx'):path+='.xlsx'
        from .exports import save_excel
        r,c,name=self.plan,self.config,self.project.name
        self.export.setEnabled(False)
        def done(_):self.notice.setText('Excel saved: '+path)
        def err(msg):self.notice.setText('Excel export: '+msg)
        self._submit(save_excel,path,self.mode,r,c,name,on_done=done,on_error=err,on_finished=lambda:self.export.setEnabled(self.plan is not None))
