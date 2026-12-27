"""Black Box historic ROV speed analyser, shared UTC axes and phase summaries."""
from pathlib import Path
import os
import numpy as np
from .qt import Qt,QtWidgets as W
from .ui import label,button,spin,combo,group,table,fill_table
from . import speed_analysis as sa
from .map_widget import pg
from .hints import attach_fields,show_guide
COLORS=['#167f9a','#df7729','#795cb7','#1b9975','#b74d69','#64748b']

class SpeedCharts(W.QWidget):
    def __init__(self,parent=None):
        super().__init__(parent);v=W.QVBoxLayout(self);v.setContentsMargins(0,0,0,0);v.setSpacing(3)
        self.plots=[];self.backend='PyQtGraph' if pg is not None else 'Matplotlib'
        if pg is not None:
            for title,units in [('Depth','m'),('Horizontal speed','kn'),('Vertical speed (+ down / − up)','m/s')]:
                axis=pg.DateAxisItem(orientation='bottom',utcOffset=0)
                p=pg.PlotWidget(background='#f8fafc',axisItems={'bottom':axis})
                p.setLabel('left',title,units=units);p.showGrid(x=True,y=True,alpha=.25)
                for k in ('left','bottom'):
                    p.getAxis(k).setPen(pg.mkPen('#657785'));p.getAxis(k).setTextPen(pg.mkPen('#31495a'))
                if self.plots:p.setXLink(self.plots[0])
                p.addLegend(offset=(8,5));p.setMinimumHeight(120);v.addWidget(p,1);self.plots.append(p)
            self.plots[0].invertY(True);self.plots[-1].setLabel('bottom','Time (UTC)')
        else:
            from matplotlib.figure import Figure
            from matplotlib.backends.backend_qtagg import FigureCanvasQTAgg, NavigationToolbar2QT
            self.figure=Figure(facecolor='#f8fafc',layout='tight');self.canvas=FigureCanvasQTAgg(self.figure)
            self.plots=list(self.figure.subplots(3,1,sharex=True));v.addWidget(self.canvas,1);v.addWidget(NavigationToolbar2QT(self.canvas,self))
        self.setMinimumHeight(320)
    def draw(self,streams,settings):
        if pg is not None:
            for p in self.plots:p.clear()
            for i,s in enumerate(streams):
                c=COLORS[i%len(COLORS)];name=s['label'];t=s['interval_t'];kw=dict(connect='finite',autoDownsample=True,downsampleMethod='peak')
                self.plots[0].plot(s['ts'],s['depth'],name=name,pen=pg.mkPen(c,width=1.3),**kw)
                primary_sog=settings.get('position')=='SOG'
                self.plots[1].plot(t,s['horizontal'],name=name+(' SOG' if primary_sog else ' derived'),pen=pg.mkPen(c,width=1.3),**kw)
                compare=s['derived'] if primary_sog else s['reported']
                if np.any(np.isfinite(compare)):self.plots[1].plot(t,compare,name=name+(' INS QC' if primary_sog else ' SOG QC'),pen=pg.mkPen(c,width=1,style=Qt.DashLine),**kw)
                self.plots[2].plot(t,s['vertical'],name=name,pen=pg.mkPen(c,width=1.3),**kw)
            if streams:
                for y in (0,settings['threshold'],-settings['threshold']):
                    self.plots[2].addItem(pg.InfiniteLine(pos=y,angle=0,pen=pg.mkPen('#8090a0',width=1,style=Qt.DashLine)))
                lo=min(s['ts'][0] for s in streams);hi=max(s['ts'][-1] for s in streams)
                self.plots[0].setXRange(lo,hi if hi>lo else lo+1,padding=.015)
                for p in self.plots:p.enableAutoRange(axis='y',enable=True)
        else:
            from matplotlib import dates
            from datetime import timezone
            for a,title in zip(self.plots,('Depth (m)','Horizontal (kn)','Vertical (m/s)')):
                a.clear();a.set_facecolor('#f8fafc');a.grid(alpha=.25);a.set_ylabel(title);a.tick_params(labelsize=8)
            # Matplotlib date numbers count UTC days since the configured epoch.
            offset=dates.date2num(np.datetime64('1970-01-01T00:00:00'))
            for i,s in enumerate(streams):
                c=COLORS[i%len(COLORS)];name=s['label'];t=s['interval_t']/86400+offset
                self.plots[0].plot(s['ts']/86400+offset,s['depth'],color=c,label=name,lw=.9)
                primary_sog=settings.get('position')=='SOG'
                self.plots[1].plot(t,s['horizontal'],color=c,label=name+(' SOG' if primary_sog else ' derived'),lw=.9)
                compare=s['derived'] if primary_sog else s['reported']
                if np.any(np.isfinite(compare)):self.plots[1].plot(t,compare,color=c,label=name+(' INS QC' if primary_sog else ' SOG QC'),lw=.85,ls='--')
                self.plots[2].plot(t,s['vertical'],color=c,label=name,lw=.9)
            self.plots[0].invert_yaxis()
            if streams:
                for y in (0,settings['threshold'],-settings['threshold']):self.plots[2].axhline(y,color='#8090a0',lw=.6,ls='--')
                for a in self.plots:a.legend(loc='upper right',fontsize=7,ncol=min(2,len(streams)))
            loc=dates.AutoDateLocator(tz=timezone.utc);self.plots[-1].xaxis.set_major_locator(loc);self.plots[-1].xaxis.set_major_formatter(dates.ConciseDateFormatter(loc,tz=timezone.utc))
            self.plots[-1].set_xlabel('Time (UTC)');self.canvas.draw_idle()

class SpeedPage(W.QWidget):
    def __init__(self,main):
        super().__init__();self.main=main;self.project=None;self.result=None;self.token=0;self.busy=False;self.loading=False;self.quiet=False
        root=W.QHBoxLayout(self);root.setContentsMargins(14,12,14,12)
        left=W.QWidget();left.setMinimumWidth(395);left.setMaximumWidth(445);left_outer=W.QVBoxLayout(left);left_outer.setContentsMargins(0,0,0,0)
        scroll=W.QScrollArea();scroll.setWidgetResizable(True);scroll.setFrameShape(W.QFrame.NoFrame)
        body=W.QWidget();l=W.QVBoxLayout(body);l.setContentsMargins(0,0,4,0);scroll.setWidget(body);left_outer.addWidget(scroll,1)
        l.addWidget(button('Field guide  ?',lambda:show_guide(self,'speed')))
        l.addWidget(label('Black Box file selection','sectionLabel'))
        self.files=W.QListWidget();self.files.setMinimumHeight(130);self.files.setMaximumHeight(210);self.files.itemChanged.connect(self.invalidate);l.addWidget(self.files,2)
        row=W.QHBoxLayout();row.addWidget(button('Select all',lambda:self.select(True)));row.addWidget(button('Clear',lambda:self.select(False)));row.addWidget(button('Refresh',self.refresh));l.addLayout(row)
        box,f=group('Filtering and calculation')
        self.pos=combo([('Recorded SOG (INS QC)','SOG'),('Derived INS speed','INS'),('Derived USBL speed','USBL')]);f.addRow('Horizontal source',self.pos)
        self.depth=combo([('ROV Depth','Depth'),('ROV Depth1','Depth1'),('ROV Depth2','Depth2')]);f.addRow('Depth source',self.depth)
        self.sign=combo([('Auto (mapping / data)',0),('Negative down (elevation)',-1),('Positive down (depth)',1)]);f.addRow('Depth convention',self.sign)
        self.fields={}
        for k,title,val,lo,hi,dec in [('min_depth','Minimum depth (m)',2,0,10000,1),('gap','Maximum sample gap (s)',5,.1,3600,1),
            ('threshold','Dive/ascent threshold (m/s)',.1,.01,5,2),('window','Vertical averaging (s)',30,0,600,0),('phase_min','Min dive/ascent (s)',60,0,3600,0),('moving_min','Level moving min (kn)',.3,0,10,2),('max_h','Max horizontal (kn)',10,.1,300,1),('max_v','Max vertical (m/s)',3,.02,100,2)]:
            s=spin(val,lo,hi,dec);self.fields[k]=s;f.addRow(title,s);s.valueChanged.connect(self.invalidate)
        for c in (self.pos,self.depth,self.sign):c.currentIndexChanged.connect(self.invalidate)
        f.addRow(label('SOG is primary. Depth increases on descent. Auto interprets elevation. Level moving excludes stationary/slow periods.','muted'))
        l.addWidget(box)
        self.calc=button('Analyze selected files',self.run,True);self.calc.setMinimumHeight(37);self.calc.setEnabled(False);left_outer.addWidget(self.calc)
        self.export=button('Export interval CSV',lambda:self.save(False));self.summary=button('Export Excel summary',lambda:self.save(True))
        row=W.QHBoxLayout();row.addWidget(self.export);row.addWidget(self.summary);left_outer.addLayout(row);self.export.setEnabled(False);self.summary.setEnabled(False)
        root.addWidget(left);right=W.QWidget();r=W.QVBoxLayout(right);r.setContentsMargins(5,0,0,0);r.setSpacing(7);root.addWidget(right,1)
        self.notice=label('Open a project with BlackBox data.','info');r.addWidget(self.notice)
        row=W.QHBoxLayout();row.addWidget(label('Display ROV'));self.display=combo([('All ROVs',None)]);self.display.currentIndexChanged.connect(self.show_result);row.addWidget(self.display,1);r.addLayout(row)
        self.charts=SpeedCharts();r.addWidget(self.charts,4)
        self.stats=table(['ROV','Motion phase','Valid min','Selected H mean kn','H P50 kn','H P95 kn','V mean m/s','V P50 m/s','V P95 m/s','SOG mean kn','Derived H mean kn'])
        self.stats.setWordWrap(False);self.stats.setMaximumHeight(225);self.stats.setMinimumHeight(150);r.addWidget(self.stats,1)
        self.diag=label('Vertical statistics use absolute speed; vertical plot uses signed speed. Means are time weighted; percentiles are interval based.','muted');r.addWidget(self.diag)
        attach_fields(self,'speed')
    def selected(self):
        return [self.files.item(i).data(Qt.UserRole) for i in range(self.files.count()) if self.files.item(i).checkState()==Qt.Checked]
    def select(self,on):
        self.quiet=True
        for i in range(self.files.count()):self.files.item(i).setCheckState(Qt.Checked if on else Qt.Unchecked)
        self.quiet=False;self.invalidate()
    def invalidate(self,*_):
        if self.quiet:return
        self.token+=1
        had=self.result is not None
        self.result=None;self.export.setEnabled(False);self.summary.setEnabled(False)
        if had:
            self.stats.setRowCount(0);self.charts.draw([],{});self.notice.setText('Settings changed. Analyze again.')
        self.calc.setEnabled(bool(self.project and self.selected()) and not self.busy and not self.loading)
    def set_project(self,project):
        self.project=project;self.refresh()
    def refresh(self,*_):
        if not self.project:return
        self.quiet=True;self.files.clear();self.quiet=False;self.invalidate()
        self.loading=True;self.calc.setEnabled(False);self.notice.setText('Reading Black Box file list…')
        ident=self.project.path
        def done(files):
            if not self.project or self.project.path!=ident:return
            self.quiet=True;self.files.clear()
            for i,file in enumerate(files):
                it=W.QListWidgetItem(file.name+'\n'+(' / '.join(x for x in (file.vessel,file.rov1,file.rov2) if x)))
                it.setData(Qt.UserRole,file.id);it.setFlags(it.flags()|Qt.ItemIsUserCheckable);it.setCheckState(Qt.Checked if i==0 else Qt.Unchecked);it.setToolTip('Configuration '+file.config);self.files.addItem(it)
            self.quiet=False
            self.notice.setText(f'{len(files)} Black Box files available.' if files else 'No BlackBox data in this project.')
        def err(msg):
            if self.project and self.project.path==ident:self.notice.setText('Black Box: '+msg)
        def end():
            if self.project and self.project.path==ident:self.loading=False;self.calc.setEnabled(bool(self.selected()) and not self.busy)
        self.main._submit(sa.box_files,ident,done=done,failed=err,finished=end)
    def run(self,*_):
        if not self.project or self.busy or self.loading:return
        ids=self.selected()
        if not ids:return
        settings={k:s.value() for k,s in self.fields.items()}
        settings.update(position=self.pos.currentData(),depth=self.depth.currentData(),sign=self.sign.currentData())
        self.invalidate();token=self.token;self.busy=True;self.calc.setEnabled(False);self.notice.setText('Analyzing actual timestamp intervals…')
        def done(result):
            if token!=self.token:return
            self.result=result;self.display.blockSignals(True);self.display.clear();self.display.addItem('All ROVs',None)
            for i,s in enumerate(result['streams']):self.display.addItem(s['label'],i)
            self.display.blockSignals(False);self.export.setEnabled(True);self.summary.setEnabled(True);self.show_result()
        def error(msg):
            if token==self.token:self.notice.setText('Analysis: '+msg)
        def end():
            self.busy=False;self.calc.setEnabled(bool(self.project and self.selected()) and not self.loading)
        self.main._submit(sa.analyze,self.project.path,ids,settings,done=done,failed=error,finished=end)
    def show_result(self,*_):
        if self.result is None:return
        i=self.display.currentData();streams=self.result['streams'] if i is None else [self.result['streams'][i]]
        self.charts.draw(streams,self.result['settings'])
        def fmt(x):return '—' if x is None else f'{x:.2f}'
        rows=[]
        for s in streams:
            for m in s['stats']:
                if m['phase'] in ('Unknown','Transient') and not m['seconds']:continue
                h,v,l=(m[k] for k in ('horizontal','vertical','reported'))
                rows.append([s['label'],m['phase'],f'{m["seconds"]/60:.1f}',*[fmt(h[k]) for k in ('mean','p50','p95')],*[fmt(v[k]) for k in ('mean','p50','p95')],fmt(l['mean']),fmt(m['derived']['mean'])])
        fill_table(self.stats,rows)
        self.stats.horizontalHeader().setSectionResizeMode(0,W.QHeaderView.Interactive);self.stats.setColumnWidth(0,240);self.stats.resizeRowsToContents()
        d={k:sum(s['diagnostics'][k] for s in streams) for k in streams[0]['diagnostics']}
        signs='; '.join(f'{s["label"].split(" · ")[0]}: {"negative elevation" if s["depth_sign"]<0 else "positive depth"}' for s in streams)
        settings=self.result['settings']
        selected='recorded SOG' if settings['position']=='SOG' else settings['position']+' derived'
        self.notice.setText(f'{self.result["files"]} files · {len(streams)} ROV streams · {d["records"]:,} samples · H: {selected} · V: {settings["window"]:g} s averaging, {settings["phase_min"]:g} s sustained phase. {signs}.' + ('  WARNING: '+ '; '.join(self.result['warnings']) if self.result.get('warnings') else ''))
        self.diag.setText(f'QC: {d["invalid_time"]:,} bad timestamps · {d["duplicates"]:,} duplicates ({d["conflicts"]:,} conflicts) · {d["gaps"]:,} gaps/boundaries · {d["depth_filtered"]:,} shallow/missing depth · {d["invalid_xy"]:,} invalid XY · {d["horizontal_spikes"]:,} derived horizontal / {d["vertical_spikes"]:,} raw vertical spikes · {d["missing_sog"]:,} missing/invalid SOG intervals · {d["vertical_unaveraged"]:,} short valid rate intervals. Vertical stats are magnitudes; means time weighted, P50/P95 interval based. Level moving is a subset of Level.')
    def save(self,summary=False):
        if not self.result:return
        ext='xlsx' if summary else 'csv'
        path,_=W.QFileDialog.getSaveFileName(self,'Save ROV speed analysis','rov_speed.'+ext,'Excel (*.xlsx)' if summary else 'CSV (*.csv)')
        if not path:return
        if not path.lower().endswith('.'+ext):path+='.'+ext
        result=self.result
        self.main._submit(sa.export_summary if summary else sa.export_csv,path,result,done=lambda _:self.notice.setText('Saved '+path),failed=self.main._error)
