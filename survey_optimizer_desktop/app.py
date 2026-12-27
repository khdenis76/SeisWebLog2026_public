"""Standalone desktop entry point. No Django server required."""
from __future__ import annotations
import argparse
from pathlib import Path
import tempfile
import sys
from .qt import QtCore,QtGui,QtWidgets as W
from . import core
from .ui import PlannerPage,Worker,button,label
from .gis_ui import GISDock
from .speed_ui import SpeedPage
from .qt import Qt

STYLE="""
QWidget {font-family:'Segoe UI', 'DejaVu Sans';font-size:12px;color:#263b4e;}
QMainWindow, QTabWidget::pane {background:#f2f5f8;}
QWidget#header {background:#20374c;}
QLabel#brand {font-size:20px;font-weight:700;color:#ffffff;}
QLabel#projectPath {color:#d5e0e9;font-size:11px;}
QLabel#muted {color:#637587;font-size:11px;}
QLabel#sectionLabel {font-weight:700;color:#346278;}
QLabel#info {color:#25596a;background:#e6f0f2;padding:6px;border-radius:4px;}
QFrame#metricCard {background:#ffffff;border:1px solid #d7e0e8;border-radius:6px;}
QLabel#metric {font-size:19px;font-weight:700;color:#183d55;}
QGroupBox {background:white;border:1px solid #d6e0e7;border-radius:6px;margin-top:12px;font-weight:600;padding-top:5px;}
QGroupBox::title {subcontrol-origin:margin;left:10px;padding:0 5px;color:#2d4b5e;}
QPushButton {background:#fff;border:1px solid #becbd6;border-radius:4px;padding:6px 10px;}
QPushButton:hover {background:#e6f1f3;}
QPushButton:checked, QPushButton#primary {background:#137e87;color:white;border-color:#137e87;font-weight:700;}
QPushButton:disabled {background:#e4e9ee;color:#8c99a6;border-color:#d6dce2;}
QComboBox,QSpinBox,QDoubleSpinBox,QDateTimeEdit {background:white;border:1px solid #becbd6;border-radius:4px;padding:4px;}
QListWidget,QTableWidget {background:white;border:1px solid #d6e0e7;border-radius:4px;alternate-background-color:#f2f6f8;selection-background-color:#d9e9ed;selection-color:#20374c;}
QHeaderView::section {background:#e9eff4;color:#27455c;padding:5px;border:0;border-bottom:1px solid #d6e0e7;font-weight:600;}
QTabBar::tab {background:#e2e9ef;padding:11px 24px;min-width:120px;color:#3d5367;border-bottom:3px solid transparent;}
QTabBar::tab:selected {background:white;color:#137e87;border-bottom:3px solid #137e87;font-weight:700;}
QSplitter::handle {background:#dce4eb;width:5px;}
"""

class MainWindow(W.QMainWindow):
    def __init__(self,root_db=None,project=None,demo=False):
        super().__init__();self.setWindowTitle('SeisWebLog | Survey Optimizer Desktop');self.resize(1480,940);self.setMinimumSize(1000,700)
        self.pool=QtCore.QThreadPool(self);self.pool.setMaxThreadCount(3);self.workers=[];self.scratch=tempfile.TemporaryDirectory(prefix='swl-optimizer-')
        self.current=None;self.registry=None;self.project_token=0;self._registry_busy=False;self._project_busy=False
        central=W.QWidget();self.setCentralWidget(central);v=W.QVBoxLayout(central);v.setContentsMargins(0,0,0,0);v.setSpacing(0)
        header=W.QWidget();header.setObjectName('header');h=W.QHBoxLayout(header);h.setContentsMargins(18,13,18,13)
        brand=W.QVBoxLayout();brand.addWidget(label('SeisWebLog  ·  Survey Optimizer','brand'));self.project_path=label('No project open  ·  Project databases are read-only','projectPath');brand.addWidget(self.project_path);h.addLayout(brand,1)
        self.registry_combo=W.QComboBox();self.registry_combo.setMinimumWidth(215);self.registry_combo.addItem('Choose registered project',None);self.registry_combo.activated.connect(self._choose_registered);h.addWidget(self.registry_combo)
        self.open_db=button('Open project…',self.choose_project);h.addWidget(self.open_db)
        self.open_registry=button('Registry…',self.choose_registry);h.addWidget(self.open_registry)
        self.import_btn=W.QPushButton('Import CSV');menu=W.QMenu(self.import_btn)
        menu.addAction('Receiver preplot…',lambda:self.choose_csv('receiver'));menu.addAction('Source preplot…',lambda:self.choose_csv('source'));self.import_btn.setMenu(menu);h.addWidget(self.import_btn)
        h.addWidget(button('GIS layers',lambda:self.gis_dock.setVisible(not self.gis_dock.isVisible())));h.addWidget(button('Demo',self.open_demo));v.addWidget(header)
        self.tabs=W.QTabWidget();self.receiver=PlannerPage('receiver',self.pool);self.source=PlannerPage('source',self.pool)
        self.tabs.addTab(self.receiver,'Receiver planning');self.tabs.addTab(self.source,'Source planning');self.speed=SpeedPage(self);self.tabs.addTab(self.speed,'ROV speeds');v.addWidget(self.tabs,1)
        self.gis_dock=GISDock(self);self.addDockWidget(Qt.RightDockWidgetArea,self.gis_dock);self.gis_dock.hide()
        self.statusBar().showMessage('Ready · Open project.sqlite3 or a registered project')
        shortcut_class=getattr(QtGui,'QShortcut',None) or W.QShortcut
        self.escape=shortcut_class(QtGui.QKeySequence('Escape'),self);self.escape.activated.connect(lambda:getattr(self.tabs.currentWidget(),'_cancel_pick',lambda:None)())
        default=Path(__file__).resolve().parent.parent/'db.sqlite3'
        registry=Path(root_db) if root_db else default
        if registry.is_file():self.load_registry(registry,auto=not (project or demo))
        elif root_db:self.statusBar().showMessage(f'Registry missing: {registry}')
        if project:self.load_project(core.Project(Path(project).parent.parent.name,Path(project)))
        elif demo:self.open_demo()
    def _submit(self,fn,*args,done,failed,finished=None):
        work=Worker(fn,*args);self.workers.append(work)
        work.signals.done.connect(done);work.signals.failed.connect(failed)
        def end():
            if work in self.workers:self.workers.remove(work)
            if finished:finished()
        work.signals.finished.connect(end);self.pool.start(work)
    def _busy(self,busy):
        self._project_busy=busy
        self.open_db.setEnabled(not busy);self.import_btn.setEnabled(not busy);self.registry_combo.setEnabled(not busy and not self._registry_busy)
    def _error(self,msg):
        self.statusBar().showMessage(msg,12000);W.QMessageBox.warning(self,'Survey Optimizer',msg)
    def choose_registry(self,*_):
        filename,_=W.QFileDialog.getOpenFileName(self,'Open SeisWebLog project registry',str(self.registry or ''),'SQLite databases (*.sqlite3 *.db);;All files (*)')
        if filename:self.load_registry(Path(filename),auto=True)
    def load_registry(self,path,auto=False):
        if self._registry_busy:return
        self._registry_busy=True;self.registry_combo.setEnabled(False);self.open_registry.setEnabled(False)
        def done(result):
            projects,active,missing=result;self.registry=path
            self.registry_combo.clear();self.registry_combo.addItem('Choose registered project',None)
            for p in projects:self.registry_combo.addItem(p.name+(' (active)' if p.identifier==active else ''),p)
            self.registry_combo.setToolTip(str(path)+(' · missing: '+', '.join(n for n,_ in missing) if missing else ''))
            self.statusBar().showMessage(f'{len(projects)} available projects · {len(missing)} missing folders')
            if auto and active is not None and not self._project_busy:
                p=next(p for p in projects if p.identifier==active);self.load_project(p)
        def finished():
            self._registry_busy=False;self.registry_combo.setEnabled(not self._project_busy);self.open_registry.setEnabled(True)
        self._submit(core.registered_projects,path,done=done,failed=self._error,finished=finished)
    def _choose_registered(self,*_):
        project=self.registry_combo.currentData()
        if project:self.load_project(project)
    def choose_project(self,*_):
        filename,_=W.QFileDialog.getOpenFileName(self,'Open project database',str(self.current.path.parent if self.current else ''),'SeisWebLog project (project.sqlite3);;SQLite databases (*.sqlite3 *.db);;All files (*)')
        if filename:self.load_project(core.Project(Path(filename).parent.parent.name,Path(filename)))
    def _accept_project(self,project,layouts):
        self.current=project;self.project_path.setText(project.name+'   ·   '+str(project.path))
        self.registry_combo.blockSignals(True);self.registry_combo.setCurrentIndex(0)
        for i in range(1,self.registry_combo.count()):
            p=self.registry_combo.itemData(i)
            if p and p.path==project.path:self.registry_combo.setCurrentIndex(i);break
        self.registry_combo.blockSignals(False)
        self.receiver.set_project(project,layouts['receiver']);self.source.set_project(project,layouts['source']);self.gis_dock.set_project(project);self.speed.set_project(project)
        if not layouts['receiver'] and layouts['source']:self.tabs.setCurrentIndex(1)
        elif layouts['receiver'] and not layouts['source']:self.tabs.setCurrentIndex(0)
        elif not layouts['receiver'] and not layouts['source']:self.tabs.setCurrentIndex(2)
        self.statusBar().showMessage('Project loaded · Database opened read-only')
    def load_project(self,project):
        if self._project_busy:return
        self._busy(True);self.statusBar().showMessage('Opening '+project.name+'…')
        self._submit(core.inspect_project,project.path,done=lambda val:self._accept_project(project,val),failed=self._error,finished=lambda:self._busy(False))
    def choose_csv(self,mode):
        if self._project_busy:return
        path,_=W.QFileDialog.getOpenFileName(self,'Import '+mode+' preplot CSV','','CSV / TSV (*.csv *.tsv *.txt);;All files (*)')
        if path:self.import_csv(path,mode)
    def import_csv(self,path,mode):
        if self._project_busy:return
        destination=Path(self.scratch.name)/'optimizer_scratch.sqlite3'
        project=core.Project('Independent CSV preplots',destination)
        self._busy(True);self.statusBar().showMessage('Importing independent '+mode+' preplots…')
        def run():
            count=core.import_preplot_csv(path,destination,mode);return count,core.inspect_project(destination)
        def done(result):
            count,layouts=result;self._accept_project(project,layouts);self.tabs.setCurrentIndex(0 if mode=='receiver' else 1);self.statusBar().showMessage(f'Imported {count:,} {mode} points · Temporary workspace, original CSV unchanged')
        self._submit(run,done=done,failed=self._error,finished=lambda:self._busy(False))
    def open_demo(self,*_):
        if self._project_busy:return
        from .demo import create_demo
        path=Path(self.scratch.name)/'demo.sqlite3'
        if not path.exists():create_demo(path)
        self.load_project(core.Project('Synthetic demo — not survey data',path))
    def closeEvent(self,event):
        if self.workers or self.receiver.workers or self.source.workers:
            self.statusBar().showMessage('Wait for active calculation or data loading before closing.');event.ignore();return
        self.receiver.log_window.close();self.receiver._stop();self.source._stop();self.pool.waitForDone();self.scratch.cleanup();event.accept()

def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root-db',help='SeisWebLog root db.sqlite3')
    parser.add_argument('--project',help='Project project.sqlite3')
    parser.add_argument('--demo',action='store_true',help='Open synthetic example')
    args=parser.parse_args(argv)
    app=W.QApplication([sys.argv[0]]);app.setStyle('Fusion');app.setStyleSheet(STYLE);app.setApplicationName('SeisWebLog Survey Optimizer')
    win=MainWindow(args.root_db,args.project,args.demo);win.show()
    return (getattr(app,'exec',None) or app.exec_)()

if __name__=='__main__':raise SystemExit(main())
