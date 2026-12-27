"""Receiver daily production chart and chronological operation log."""
from .qt import QtWidgets as W,QtGui,Qt,Signal
from .production_schedule import daily_rows,operation_log,log_clock,clock_text,actual_note,duration_text
from .production_chart import cumulative_rows
from .production_graph import ProductionGraph


def _combo(options):
    c=W.QComboBox()
    for title,key in options:c.addItem(title,key)
    return c


def _label(text='',style=None):
    label=W.QLabel(text);label.setWordWrap(True)
    if style:label.setObjectName(style)
    return label


def _table(headers):
    t=W.QTableWidget(0,len(headers));t.setHorizontalHeaderLabels(headers);t.verticalHeader().hide()
    t.setAlternatingRowColors(True);t.setEditTriggers(W.QAbstractItemView.NoEditTriggers)
    t.setSelectionBehavior(W.QAbstractItemView.SelectRows);t.verticalHeader().setDefaultSectionSize(22)
    t.horizontalHeader().setStretchLastSection(True)
    return t


def _fill(table,rows):
    table.setUpdatesEnabled(False)
    try:
        table.setRowCount(len(rows))
        for i,row in enumerate(rows):
            for j,value in enumerate(row):
                item=W.QTableWidgetItem('—' if value is None else str(value))
                if isinstance(value,(int,float)):item.setTextAlignment(Qt.AlignRight|Qt.AlignVCenter)
                table.setItem(i,j,item)
        table.resizeColumnsToContents()
    finally:table.setUpdatesEnabled(True)


class _ReportPanel(W.QWidget):
    def __init__(self,parent=None):
        super().__init__(parent)
        self.scenario=None;self.config=None;self.actual={};self.index=0;self.name='';self.pending=False
        self.l=W.QVBoxLayout(self);self.l.setContentsMargins(10,9,10,6);self.l.setSpacing(7)
        self.controls=W.QHBoxLayout()
        self.controls.addWidget(W.QLabel('Scope'))
        self.scope=_combo([('Fleet / selected lines','fleet'),('Selected vessel / assigned lines','selected')])
        self.scope.currentIndexChanged.connect(self.schedule_update);self.controls.addWidget(self.scope,1)
        self.controls.addWidget(W.QLabel('Time basis'))
        self.basis=_combo([('Calendar forecast','calendar'),('Working schedule (no downtime)','working')])
        self.basis.setToolTip('Calendar forecast spreads configured weather/technical downtime uniformly; no particular standby time is predicted.')
        self.basis.currentIndexChanged.connect(self.schedule_update);self.controls.addWidget(self.basis,1)
        self.l.addLayout(self.controls)
        self.summary=_label('Calculate a receiver plan.','info');self.l.addWidget(self.summary)
    def set_plan(self,scenario,config,index,name,actual):
        self.scenario=scenario;self.config=config;self.index=index;self.name=name;self.actual=actual
        self.schedule_update()
    def clear(self):
        self.scenario=None;self.config=None;self.actual={};self.pending=False
        self.summary.setText('Calculate a receiver plan.')
        self._empty()
    def schedule_update(self,*_):
        self.pending=True
        if self.isVisible():self.update_view()
    def showEvent(self,event):
        super().showEvent(event)
        if self.pending:self.update_view()
    def _scope_name(self):
        return 'Fleet / all selected lines' if self.scope.currentData()=='fleet' else self.scenario['routes'][self.index]['name']+' / assigned lines'
    def _basis_note(self):
        return ('Calendar timestamps: configured downtime is spread uniformly; individual standby periods are not scheduled.' if self.basis.currentData()=='calendar'
                else 'Working timestamps exclude weather and technical downtime.')


class ProductionPanel(_ReportPanel):
    def __init__(self,cumulative=False,parent=None):
        super().__init__(parent)
        self.cumulative=cumulative
        self.history=_combo([('Forecast + DSR history',True),('Forecast dates only',False)])
        self.history.currentIndexChanged.connect(self.schedule_update)
        self.controls.addWidget(self.history)
        self.graph=ProductionGraph(cumulative,self)
        self.l.addWidget(self.graph,3)
        self.table=_table(['Date (UTC)','Theoretical nodes','Actual DSR nodes'])
        self.table.setMinimumHeight(125);self.table.setMaximumHeight(260);self.l.addWidget(self.table,2)
        self.note=_label('','muted');self.l.addWidget(self.note)
        self._empty()
    def _empty(self):
        self.table.setRowCount(0);self.note.clear();self.graph.set_data([],'Deployment')
    def update_view(self):
        self.pending=False
        if self.scenario is None:return
        try:
            mode=self.config['mode'];basis=self.basis.currentData()
            daily=daily_rows(self.scenario,self.config,self.actual,self.scope.currentData(),self.index,basis,self.history.currentData())
            planned=sum(p for _,p,_ in daily if p is not None);measured=sum(a for _,_,a in daily if a is not None)
            self.summary.setText(f'{self.name} · {mode} · {self._scope_name()}  |  {planned:,} theoretical nodes · {measured:,} actual DSR nodes shown')
            rows=cumulative_rows(daily) if self.cumulative else daily
            self.graph.set_data(rows,mode)
            prefix='Cumulative ' if self.cumulative else ''
            self.table.setHorizontalHeaderLabels(['Date (UTC)',f'{prefix}Theoretical {mode.lower()} nodes',f'{prefix}Actual DSR {mode.lower()} nodes'])
            _fill(self.table,rows)
            info=actual_note(self.actual,mode)
            if self.cumulative:
                note=('Running totals accumulate only known daily counts within the selected date range. Actual points are recorded DSR observations; blank dates are not assumed to be zero. '
                      'The two curves have independent starting totals; when planning remaining work only, the theoretical line is the remaining forecast, not historical actual plus forecast. ')
            else:
                note=('Counts are assigned at station-stop completion; simultaneous stops count both nodes. Actual uses historical DSR timestamps on selected layout/lines, including already completed stations. Blank = no recorded observation or outside forecast. ')
            self.note.setText(note+self._basis_note()+' '+info)
        except Exception as exc:
            self._empty();self.summary.setText(('Cumulative' if self.cumulative else 'Daily')+' production: '+str(exc))


class DailyProductionPanel(ProductionPanel):
    def __init__(self,parent=None):
        super().__init__(False,parent)


class CumulativeProductionPanel(ProductionPanel):
    def __init__(self,parent=None):
        super().__init__(True,parent)


class OperationLogPanel(_ReportPanel):
    operation_selected=Signal(object)

    def __init__(self,parent=None):
        super().__init__(parent)
        self.entries=[]
        self.filter=_combo([('All activities','all'),('Production only','work'),('Transits / basket service / allowances','other')])
        self.filter.currentIndexChanged.connect(self.schedule_update);self.controls.addWidget(self.filter)
        row=W.QHBoxLayout()
        self.zoom=W.QCheckBox('Zoom to selection');self.zoom.setChecked(True);row.addWidget(self.zoom)
        row.addWidget(_label('Select a row to highlight its operation on the main map.','muted'),1)
        self.clear_button=W.QPushButton('Clear highlight');self.clear_button.clicked.connect(lambda:self.clear_selection());row.addWidget(self.clear_button)
        self.l.insertLayout(2,row)
        self.table=_table(['Vessel','Start UTC','End UTC','Duration (hh:mm:ss)','Nodes','Description'])
        self.table.setSelectionMode(W.QAbstractItemView.SingleSelection)
        self.table.setWordWrap(False)
        self.table.itemSelectionChanged.connect(self._selected)
        self.l.addWidget(self.table,1)
        self.selected_info=_label('','info');self.selected_info.setStyleSheet('color:#86198f;background:#fae8ff;padding:5px;border-radius:4px;');self.selected_info.hide();self.l.addWidget(self.selected_info)
        self.note=_label('','muted');self.l.addWidget(self.note)

    def _selected(self):
        selected=self.table.selectionModel().selectedRows()
        index=selected[0].row() if selected else -1
        entry=self.entries[index] if 0<=index<len(self.entries) else None
        if entry:
            self.selected_info.setText(entry['vessel']+' · '+entry['description']);self.selected_info.show()
        else:self.selected_info.clear();self.selected_info.hide()
        self.operation_selected.emit(entry)

    def clear_selection(self,notify=True):
        self.table.blockSignals(True)
        try:self.table.clearSelection();self.table.setCurrentCell(-1,-1)
        finally:self.table.blockSignals(False)
        self.selected_info.clear();self.selected_info.hide()
        if notify:self.operation_selected.emit(None)

    def set_plan(self,scenario,config,index,name,actual):
        # Clicking another vessel in the fleet log changes the map's vessel.
        # The fleet log must keep its selection and not rebuild recursively.
        refresh=(self.scenario is not scenario or self.config is not config or self.name!=name or
                 (self.index!=index and self.scope.currentData()=='selected'))
        self.scenario=scenario;self.config=config;self.index=index;self.name=name;self.actual=actual
        if refresh:self.schedule_update()

    def _empty(self):
        self.clear_selection(notify=False);self.entries=[]
        self.table.blockSignals(True)
        try:self.table.setRowCount(0)
        finally:self.table.blockSignals(False)
        self.note.clear()

    def update_view(self):
        self.pending=False
        if self.scenario is None:return
        # Filter, scenario, time basis and selected-vessel changes invalidate
        # the visible row mapping; replace atomically and clear old highlight.
        self.clear_selection()
        try:
            log=operation_log(self.scenario,self.config,self.scope.currentData(),self.index)
            mode=self.config['mode'];basis=self.basis.currentData();selected=self.filter.currentData()
            rows=[];entries=[];total=0;nodes=0
            for row in log:
                if selected=='work' and row['activity']!=mode:continue
                if selected=='other' and row['activity']==mode:continue
                a,b,seconds=log_clock(row,self.config,basis)
                total+=seconds;nodes+=row['nodes'];entries.append(row)
                rows.append((row['vessel'],clock_text(a),clock_text(b),duration_text(seconds),row['nodes'],row['description']))
            self.summary.setText(f'{self.name} · {mode} · {self._scope_name()}  |  {len(rows):,} log entries · {nodes:,} nodes · {total/3600:,.2f} '+('vessel-hours' if self.scope.currentData()=='fleet' else 'h'))
            self.table.blockSignals(True)
            try:
                self.entries=entries
                _fill(self.table,rows)
                self.table.horizontalHeader().setSectionResizeMode(5,W.QHeaderView.Stretch)
                for i,row in enumerate(entries):
                    for j in range(self.table.columnCount()):
                        self.table.item(i,j).setToolTip(row['description'])
            finally:self.table.blockSignals(False)
            self.note.setText('Consecutive station handling and travel on the same RL/ROV assignment are grouped; transits, basket servicing and ROV allowances remain separate. Fleet entries are chronological; parallel activities can overlap. '+self._basis_note())
        except Exception as exc:
            self._empty();self.summary.setText('Operation log: '+str(exc))


class OperationLogWindow(W.QDialog):
    """Reusable, non-modal window: the main map remains usable."""
    def __init__(self,parent=None):
        super().__init__(parent)
        self.setWindowTitle('SeisWebLog · Operation log')
        self.setWindowFlags(Qt.Window|Qt.WindowTitleHint|Qt.WindowMinMaxButtonsHint|Qt.WindowCloseButtonHint)
        self.setModal(False);self.resize(1080,450);self.setMinimumSize(760,300)
        layout=W.QVBoxLayout(self);layout.setContentsMargins(4,4,4,4)
        self.panel=OperationLogPanel(self);layout.addWidget(self.panel)
