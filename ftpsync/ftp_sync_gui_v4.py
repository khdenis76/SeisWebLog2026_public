"""SeisWebLog FTPSync v4.1.2 desktop UI, using existing v3 styling and dialogs."""
from __future__ import annotations
import copy
from collections import deque
import os
import posixpath
import threading
import time
from datetime import datetime
from pathlib import Path
from dataclasses import asdict

from PySide6 import QtCore, QtWidgets, QtGui
from . import ftp_sync_gui_v3 as v3
from . import sync_engine_v4 as e

Qt = QtCore.Qt
W = QtWidgets
APP_STYLE = v3.APP_STYLE + """
QFrame[role="card"] { background: white; border: 1px solid #dbe3ea; border-radius: 10px; }
QLabel[kpi="true"] { font-size: 23px; font-weight: 700; color: #1e3a5f; }
QTableWidget { alternate-background-color: #f8fafc; }
"""
COLORS = {"Idle":"#64748b","Queued":"#64748b","Running":"#2563eb","Monitoring":"#0f766e",
          "Complete":"#16a34a","Conflict":"#d97706","Error":"#dc2626","Paused":"#d97706",
          "Stopped":"#64748b","Stopping":"#d97706","Disabled":"#94a3b8"}


class WorkerSignals(QtCore.QObject):
    status=QtCore.Signal(str,str)
    log=QtCore.Signal(str,str)
    progress=QtCore.Signal(str,object)
    finished=QtCore.Signal(str,str,object)


class Worker(QtCore.QRunnable):
    def __init__(self,job,profile,db,event):
        super().__init__()
        self.job,self.profile,self.db,self.event=copy.deepcopy(job),copy.deepcopy(profile),db,event
        self.signals=WorkerSignals()
    def run(self):
        j=self.job.id
        cycle=None
        try:
            cycle=e.Cycle(self.job,self.profile,self.db,self.event,
                log=lambda s:self.signals.log.emit(j,s),
                status=lambda s:self.signals.status.emit(j,s),
                progress=lambda d:self.signals.progress.emit(j,d))
            stats=cycle.run()
            state="Conflict" if stats["conflicts"] else "Complete"
            self.signals.finished.emit(j,state,stats)
        except e.Cancelled:
            self.signals.finished.emit(j,"Stopped",cycle.stats)
        except Exception as exc:
            self.signals.log.emit(j,f"{type(exc).__name__}: {exc}")
            stats=cycle.stats if cycle else dict(downloaded=0,uploaded=0,skipped=0,conflicts=0,bytes=0)
            if isinstance(exc,e.SecurityError):
                stats["security_blocked"]=True
            self.signals.finished.emit(j,"Error",stats)


class TaskSignals(QtCore.QObject):
    done=QtCore.Signal(object,str)


class Task(QtCore.QRunnable):
    def __init__(self,fn):
        super().__init__()
        self.fn=fn
        self.signals=TaskSignals()
    def run(self):
        try:
            self.signals.done.emit(self.fn(),"")
        except e.UnknownHostKey as exc:
            self.signals.done.emit(exc,str(exc))
        except Exception as exc:
            self.signals.done.emit(None,f"{type(exc).__name__}: {exc}")


def choose_sftp_trust(parent, challenge):
    box=W.QMessageBox(parent)
    box.setWindowTitle("Trust SFTP server?")
    box.setIcon(W.QMessageBox.Icon.Warning)
    box.setTextFormat(Qt.TextFormat.PlainText)
    box.setText(
        f"First connection to {challenge.hostname}\n\n"
        f"Host-key type: {challenge.algorithm}\n"
        f"Fingerprint: {challenge.fingerprint}"
    )
    box.setInformativeText(
        "You can trust and remember this key once. Subsequent connections "
        "will check the saved key and block unexpected changes.\n\n"
        "Without independently verifying the fingerprint, this first "
        "connection could be intercepted. Verify it with your server "
        "administrator if possible. No password has been sent yet."
    )
    trust=box.addButton("Trust and remember",W.QMessageBox.ButtonRole.AcceptRole)
    verify=box.addButton("Verify fingerprint...",W.QMessageBox.ButtonRole.ActionRole)
    cancel=box.addButton(W.QMessageBox.StandardButton.Cancel)
    box.setDefaultButton(cancel)
    box.setEscapeButton(cancel)
    box.exec()
    selected=box.clickedButton()
    if selected is trust:
        return "trust"
    if selected is verify:
        return "verify"
    return "cancel"


def approve_sftp_key(parent, challenge):
    """Called on Qt's main thread only, never by an automatic sync worker."""
    choice=choose_sftp_trust(parent,challenge)
    if choice not in ("trust","verify"):
        return False
    try:
        if choice=="verify":
            text=(
                f"Server: {challenge.hostname}\n\n"
                "Enter the expected SHA256 fingerprint obtained independently "
                "from your server administrator or an already verified SSH client."
            )
            expected,ok=W.QInputDialog.getText(parent,"Verify SFTP server identity",text)
            if not ok:
                return False
            e.save_verified_host_key(challenge,expected)
        else:
            e.trust_first_use_host_key(challenge)
        return True
    except Exception as exc:
        W.QMessageBox.warning(parent,"SFTP host key not saved",str(exc))
        return False


def remote_list(profile,path):
    c=e.make_client(profile)
    try:
        c.connect()
        return sorted(n for n,a in c.list(path).items() if a.is_dir and e.valid_name(n))
    finally:
        c.close()


class RemotePicker(W.QDialog):
    def __init__(self,parent,profile,path="/"):
        super().__init__(parent)
        self.setWindowTitle("Select remote folder")
        self.resize(620,480)
        self.profile=copy.deepcopy(profile)
        self.current=e.remote_root(path or "/")
        self.pool=QtCore.QThreadPool.globalInstance()
        self.task=None
        self.path=W.QLineEdit(self.current)
        go=W.QPushButton("Open")
        up=W.QPushButton("Up")
        self.list=W.QListWidget()
        self.msg=W.QLabel("Connecting...")
        self.buttons=W.QDialogButtonBox(W.QDialogButtonBox.StandardButton.Ok|W.QDialogButtonBox.StandardButton.Cancel)
        self.buttons.accepted.connect(self.accept)
        self.buttons.rejected.connect(self.reject)
        row=W.QHBoxLayout()
        row.addWidget(self.path,1);row.addWidget(go);row.addWidget(up)
        lay=W.QVBoxLayout(self);lay.addLayout(row);lay.addWidget(self.list,1);lay.addWidget(self.msg);lay.addWidget(self.buttons)
        go.clicked.connect(lambda:self.open(self.path.text()))
        up.clicked.connect(lambda:self.open(posixpath.dirname(self.current.rstrip("/")) or "/"))
        self.path.returnPressed.connect(lambda:self.open(self.path.text()))
        self.list.itemDoubleClicked.connect(lambda item:self.open(posixpath.join(self.current,item.text())))
        self.open(self.current)
    def open(self,path):
        if self.task:
            return
        try:
            path=e.remote_root(path)
        except Exception as exc:
            self.msg.setText(str(exc));return
        self.current=path;self.path.setText(path);self.list.clear();self.msg.setText("Loading...")
        self.buttons.button(W.QDialogButtonBox.StandardButton.Ok).setEnabled(False)
        self.task=Task(lambda:remote_list(self.profile,path))
        self.task.signals.done.connect(self.loaded)
        self.pool.start(self.task)
    @QtCore.Slot(object,str)
    def loaded(self,folders,error):
        self.task=None
        if isinstance(folders,e.UnknownHostKey):
            if approve_sftp_key(self,folders):
                self.open(self.current)
            else:
                self.msg.setText("SFTP host key was not trusted; connection cancelled.")
            return
        self.msg.setText(error or f"{len(folders)} folders")
        if not error:
            self.list.addItems(folders)
            self.buttons.button(W.QDialogButtonBox.StandardButton.Ok).setEnabled(True)
    def selected_folder(self):
        return self.current


class ServerDialog(v3.ServerDialog):
    def __init__(self,parent,server=None):
        super().__init__(parent,server)
        self.old=server
        f=self.layout().itemAt(0).layout()
        self.retries=W.QSpinBox();self.retries.setRange(0,10);self.retries.setValue(server.retries if server else 3)
        self.retry_delay=W.QSpinBox();self.retry_delay.setRange(1,300);self.retry_delay.setValue(server.retry_delay if server else 5)
        self.known=W.QLineEdit(server.known_hosts if server else "")
        self.known.setPlaceholderText("Optional: use Test to review and trust a host key")
        self.ca=W.QLineEdit(server.tls_ca if server else "")
        self.ca.setPlaceholderText("Default: system trusted CAs")
        f.addRow("Retries:",self.retries);f.addRow("Retry delay (s):",self.retry_delay)
        f.addRow("SFTP known_hosts:",self.known);f.addRow("FTPS CA certificate:",self.ca)
        hint=W.QLabel("For a new SFTP host, select this server and click Test to trust its key once or verify its fingerprint. FTPS validates certificates. Passwords are stored in the Windows credential vault.")
        hint.setWordWrap(True);f.addRow(hint)
    def get_value(self):
        old=asdict(super().get_value())
        p=e.ServerProfile(**old,retries=self.retries.value(),retry_delay=self.retry_delay.value(),
                          known_hosts=self.known.text().strip(),tls_ca=self.ca.text().strip())
        if self.old and p.password:
            p.credential_id=self.old.credential_id
        return p
    def accept(self):
        p=self.get_value()
        if not p.name or not p.host or not p.user:
            W.QMessageBox.warning(self,"Invalid profile","Name, host and username are required.");return
        super().accept()


class JobDialog(v3.JobDialog):
    def __init__(self,parent,servers,groups,job=None):
        super().__init__(parent,servers,groups,job)
        f=self.layout().itemAt(0).layout()
        self.policy=W.QComboBox()
        for text,value in [("Skip ambiguous changes (safe)","skip"),("Prefer newer timestamp","newer"),
                           ("Prefer local file","local"),("Prefer remote file","remote")]:
            self.policy.addItem(text,value)
        self.policy.setCurrentIndex(max(0,self.policy.findData(job.conflict_policy if job else "skip")))
        self.settle=W.QSpinBox();self.settle.setRange(0,86400);self.settle.setValue(job.settle_sec if job else 5)
        f.addRow("Conflict policy:",self.policy);f.addRow("Source minimum age (s):",self.settle)
        hint=W.QLabel("No deletions are synchronized. With safe policy, ambiguous two-way conflicts are logged and skipped.")
        hint.setWordWrap(True);f.addRow(hint)
        self.mask.setPlaceholderText("*.csv;*.rps;*.pdf")
    def _pick_remote(self):
        p=next((s for s in self.servers if s.name==self.server.currentText()),None)
        if p:
            try:
                d=RemotePicker(self,p,self.remote_dir.text().strip() or "/")
                if d.exec()==W.QDialog.DialogCode.Accepted:
                    self.remote_dir.setText(d.selected_folder())
            except Exception as exc:
                W.QMessageBox.warning(self,"Remote path",str(exc))
    def get_value(self,existing=None):
        return e.SyncJob(**asdict(super().get_value(existing)),
                         conflict_policy=self.policy.currentData(),settle_sec=self.settle.value())
    def accept(self):
        try:
            e.remote_root(self.remote_dir.text().strip() or "/")
            if not Path(self.local_dir.text().strip()).is_absolute():
                raise ValueError("Choose an absolute local directory.")
            if not self.inherit_group_schedule.isChecked() and self.schedule_mode.currentText()=="interval" and self.interval_min.value()==0:
                raise ValueError("Interval must be positive.")
        except Exception as exc:
            W.QMessageBox.warning(self,"Invalid job",str(exc));return
        super().accept()


def overlaps(a,b):
    try:
        x,y=Path(a).resolve(),Path(b).resolve()
        return x.is_relative_to(y) or y.is_relative_to(x)
    except Exception:
        return True


def remote_overlaps(a,b):
    a,b=e.remote_root(a),e.remote_root(b)
    return a==b or a.startswith(b.rstrip("/")+"/") or b.startswith(a.rstrip("/")+"/")


class SpeedChart(W.QWidget):
    """Rolling 60-minute upload/download speed, sampled once per second."""
    def __init__(self):
        super().__init__()
        self.setMinimumHeight(160)
        self.samples=deque(maxlen=3600)
    def sample(self,dl,ul):
        self.samples.append((time.monotonic(),dl,ul))
        self.update()
    def paintEvent(self,event):
        p=QtGui.QPainter(self)
        p.setRenderHint(QtGui.QPainter.RenderHint.Antialiasing)
        p.fillRect(self.rect(),QtGui.QColor("white"))
        box=QtCore.QRectF(83,18,max(20,self.width()-113),max(30,self.height()-60))
        now=time.monotonic()
        max_speed=max(1024.0,max((max(d,u) for _,d,u in self.samples),default=0))
        for tick in range(5):
            y=box.bottom()-box.height()*tick/4
            p.setPen(QtGui.QColor("#dbe3ea"));p.drawLine(QtCore.QPointF(box.left(),y),QtCore.QPointF(box.right(),y))
            p.setPen(QtGui.QColor("#475569"))
            p.drawText(QtCore.QRectF(3,y-9,75,18),Qt.AlignmentFlag.AlignRight|Qt.AlignmentFlag.AlignVCenter,e.byte_label(max_speed*tick/4)+"/s")
        p.setPen(QtGui.QColor("#475569"))
        for mins in (0,15,30,45,60):
            x=box.right()-box.width()*mins/60
            p.drawText(QtCore.QRectF(x-25,box.bottom()+4,50,18),Qt.AlignmentFlag.AlignCenter,"Now" if not mins else f"−{mins}m")
        for idx,color,label in ((1,"#2563eb","Download"),(2,"#16a34a","Upload")):
            path=QtGui.QPainterPath()
            first=True
            for sample in self.samples:
                x=box.right()-box.width()*(now-sample[0])/3600
                if x<box.left():continue
                y=box.bottom()-box.height()*sample[idx]/max_speed
                if first:path.moveTo(x,y);first=False
                else:path.lineTo(x,y)
            p.setPen(QtGui.QPen(QtGui.QColor(color),2));p.drawPath(path)
            lx=box.left()+110*(idx-1)
            p.drawLine(QtCore.QPointF(lx,self.height()-13),QtCore.QPointF(lx+16,self.height()-13))
            p.setPen(QtGui.QColor("#475569"));p.drawText(QtCore.QRectF(lx+20,self.height()-23,90,20),Qt.AlignmentFlag.AlignVCenter,label)
        p.end()


class MainWindow(W.QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle("SeisWebLog — FTPSync v4.1.2")
        self.resize(1440,850)
        self.setStyleSheet(APP_STYLE)
        self.servers,self.jobs,self.groups,self.concurrency,migrating,issues=e.load_config()
        self.db=e.StateDB()
        self.pool=QtCore.QThreadPool(self);self.pool.setMaxThreadCount(self.concurrency)
        self.active={};self.pending=[];self.monitors={};self.paused=set();self.states={};self.metrics={};self.details={}
        self.stats={};self.stop_reasons={};self.labels={};self.tasks=[];self.closing=False;self.dirty=False
        self.sample_time=0
        self._build()
        self.refresh()
        self.timer=QtCore.QTimer(self);self.timer.setInterval(500);self.timer.timeout.connect(self.tick);self.timer.start()
        for issue in issues:self.log(issue)
        if migrating:
            self.log("Legacy v3 configuration loaded. Original JSON is untouched.")
            if self.save():
                self.log("v4 configuration saved with password references to OS credential vault.")
            W.QMessageBox.information(self,"FTPSync v4 migration",
                "Existing profiles, jobs and groups have been loaded. The v3 configuration remains untouched. "
                "Review your profiles and use Test Server, then enable automatic scheduling when ready.")
        elif not e.CONFIG.exists():
            self.log("No profiles configured. Add a server to begin.")
    def save(self):
        try:
            e.save_config(self.servers,self.jobs,self.groups,self.concurrency)
            self.dirty=False
            return True
        except Exception as exc:
            self.dirty=True
            self.auto.setChecked(False)
            self.log("Configuration NOT saved: "+str(exc))
            W.QMessageBox.warning(self,"Configuration not saved",str(exc)+"\nChanges remain in memory; resolve the error before closing.")
            return False
    def btn(self,text,slot,role=None):
        b=W.QPushButton(text);b.clicked.connect(slot)
        if role:v3.set_role(b,role)
        return b
    def _build(self):
        root=W.QWidget();self.setCentralWidget(root);layout=W.QVBoxLayout(root);layout.setContentsMargins(12,12,12,12)
        title=W.QLabel("FTP synchronization");title.setStyleSheet("font-size:22px;font-weight:700;")
        top=W.QHBoxLayout();top.addWidget(title);top.addStretch()
        self.auto=W.QCheckBox("Enable schedules");self.auto.setToolTip("Automatically launch due schedules. Manual runs work independently.")
        top.addWidget(self.auto);top.addWidget(self.btn("Save configuration",self.save));layout.addLayout(top)
        toolbar=W.QHBoxLayout()
        for text,fn,role in [
            ("Add job",self.add_job,"success"),("Edit",self.edit_job,None),("Delete",self.del_job,None),
            ("Run selected",self.run_selected,"primary"),("Run group",self.run_group,None),("Run all",self.run_all,None),
            ("Pause",self.pause_selected,None),("Resume",self.resume_selected,None),("Stop selected",self.stop_selected,None),
            ("Stop all",self.stop_all,"danger")]:
            toolbar.addWidget(self.btn(text,fn,role))
        toolbar.addStretch();layout.addLayout(toolbar)
        split=W.QSplitter();layout.addWidget(split,1)
        left=W.QTabWidget();split.addWidget(left)
        for server in (True,False):
            p=W.QWidget();lay=W.QVBoxLayout(p)
            lst=W.QListWidget();lay.addWidget(lst,1)
            row=W.QHBoxLayout()
            if server:
                self.server_list=lst
                fs=[("Add",self.add_server),("Edit",self.edit_server),("Delete",self.del_server),("Test",self.test_server)]
            else:
                self.group_list=lst
                fs=[("Add",self.add_group),("Edit",self.edit_group),("Delete",self.del_group)]
            for text,fn in fs:row.addWidget(self.btn(text,fn))
            lay.addLayout(row);left.addTab(p,"Servers" if server else "Groups")
        right= W.QSplitter(Qt.Orientation.Vertical);split.addWidget(right);split.setSizes([300,1100]);split.setStretchFactor(1,1)
        jobs_box=W.QWidget();jl=W.QVBoxLayout(jobs_box);jl.setContentsMargins(3,3,3,3)
        kpis=W.QHBoxLayout();self.kpi={}
        for name in ("Active","Queued","Completed","Conflicts / errors","Transfer speed"):
            card=W.QFrame();v3.set_role(card,"card");vl=W.QVBoxLayout(card)
            lbl=W.QLabel(name);num=W.QLabel("0");num.setProperty("kpi",True)
            vl.addWidget(lbl);vl.addWidget(num);kpis.addWidget(card,1);self.kpi[name]=num
        jl.addLayout(kpis)
        filters=W.QHBoxLayout();filters.addWidget(W.QLabel("Group:"))
        self.filter=W.QComboBox();self.filter.currentIndexChanged.connect(self.refresh_jobs);filters.addWidget(self.filter)
        filters.addWidget(W.QLabel("Concurrency:"));self.conc=W.QSpinBox();self.conc.setRange(1,32);self.conc.setValue(self.concurrency)
        self.conc.valueChanged.connect(self.set_concurrency);filters.addWidget(self.conc);filters.addStretch()
        jl.addLayout(filters)
        self.table=W.QTableWidget(0,12)
        self.table.setHorizontalHeaderLabels(["Status","Group","Server","Remote directory","Local directory","Direction","Mask","Schedule","Monitor","Last run","Progress","Speed / ETA"])
        self.table.setSelectionBehavior(W.QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.setSelectionMode(W.QAbstractItemView.SelectionMode.ExtendedSelection)
        self.table.setEditTriggers(W.QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.setAlternatingRowColors(True);self.table.verticalHeader().hide()
        for i,width in enumerate([115,120,130,215,215,85,90,145,80,130,125,160]):self.table.setColumnWidth(i,width)
        self.table.itemDoubleClicked.connect(lambda _:self.edit_job())
        jl.addWidget(self.table,1);right.addWidget(jobs_box)
        bottom=W.QTabWidget()
        self.queue=W.QTableWidget(0,8);self.queue.setHorizontalHeaderLabels(["Job","State","Current file","File","Progress","Transferred","Speed","ETA"])
        self.queue.setEditTriggers(W.QAbstractItemView.EditTrigger.NoEditTriggers);self.queue.verticalHeader().hide()
        self.queue.setAlternatingRowColors(True)
        for i,width in enumerate([155,140,300,75,100,140,110,90]):self.queue.setColumnWidth(i,width)
        self.queue.horizontalHeader().setStretchLastSection(True);bottom.addTab(self.queue,"Transfer activity")
        self.logs=W.QPlainTextEdit();self.logs.setReadOnly(True);self.logs.setMaximumBlockCount(15000)
        bottom.addTab(self.logs,"Execution log")
        self.chart=SpeedChart();bottom.addTab(self.chart,"Transfer speed")
        right.addWidget(bottom);right.setSizes([520,260])
        self.statusBar().showMessage("Manual mode · Enable schedules when ready")
        self.menuBar().addMenu("File").addAction("Exit",self.close)
    def log(self,s):
        self.logs.appendPlainText(datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC  ")+s)
    def jlabel(self,j):
        return f"{j.group} | {j.server_name} | {j.remote_dir}"
    def profile(self,j):
        return next((p for p in self.servers if p.name==j.server_name),None)
    def group(self,j):
        return next((g for g in self.groups if g.name==j.group),None)
    def eligible(self,j):
        g=self.group(j)
        return j.enabled and bool(g and g.enabled)
    def effective(self,j):
        g=self.group(j)
        return (g.schedule_mode,g.run_at,g.interval_min) if j.inherit_group_schedule and g else (j.schedule_mode,j.run_at,j.interval_min)
    def selected(self):
        ids={self.table.item(x.row(),0).data(Qt.ItemDataRole.UserRole) for x in self.table.selectionModel().selectedRows()}
        return [j for j in self.jobs if j.id in ids]
    def refresh(self):
        a=self.server_list.currentRow();b=self.group_list.currentRow()
        self.server_list.clear()
        for p in self.servers:self.server_list.addItem(f"{p.name}  ·  {p.protocol.upper()}  {p.host}:{p.port}")
        if 0<=a<len(self.servers):self.server_list.setCurrentRow(a)
        self.group_list.clear()
        for g in self.groups:
            item=W.QListWidgetItem(f"{'●' if g.enabled else '○'}  {g.name}  ·  {v3.fmt_schedule(g.schedule_mode,g.run_at,g.interval_min)}")
            item.setForeground(QtGui.QColor(g.color));self.group_list.addItem(item)
        if 0<=b<len(self.groups):self.group_list.setCurrentRow(b)
        choice=self.filter.currentData();self.filter.blockSignals(True);self.filter.clear();self.filter.addItem("All groups",None)
        for g in self.groups:self.filter.addItem(g.name,g.name)
        self.filter.setCurrentIndex(max(0,self.filter.findData(choice)));self.filter.blockSignals(False)
        self.refresh_jobs()
    def refresh_jobs(self):
        if not hasattr(self,"table"):return
        chosen={j.id for j in self.selected()} if self.table.rowCount() else set()
        self.table.setRowCount(0)
        for j in self.jobs:
            if self.filter.currentData() is not None and j.group!=self.filter.currentData():continue
            r=self.table.rowCount();self.table.insertRow(r)
            state=self.states.get(j.id,"Idle") if self.eligible(j) else "Disabled"
            prev=self.db.last_execution(j.id);last=datetime.fromtimestamp(prev).strftime("%Y-%m-%d %H:%M") if prev else "—"
            mode,at,interval=self.effective(j)
            schedule=v3.fmt_schedule(mode,at,interval)
            if j.inherit_group_schedule:schedule="(grp) "+schedule
            m=self.metrics.get(j.id,{})
            vals=(state,j.group,j.server_name,j.remote_dir,j.local_dir,j.direction,j.mask,schedule,
                  f"{j.interval_sec}s" if j.monitor else "—",last,self.percent(m),self.speed_eta(m) if j.id in self.active else "—")
            for c,text in enumerate(vals):
                item=W.QTableWidgetItem(str(text));item.setToolTip(str(text));self.table.setItem(r,c,item)
                if c==0:
                    item.setData(Qt.ItemDataRole.UserRole,j.id);item.setForeground(QtGui.QColor(COLORS.get(state,"#475569")))
            if j.id in chosen:
                self.table.selectionModel().select(self.table.model().index(r,0),
                    QtCore.QItemSelectionModel.SelectionFlag.Select|QtCore.QItemSelectionModel.SelectionFlag.Rows)
        self.refresh_activity()
    def percent(self,m):
        if not m:return "—"
        total=m.get("total")
        return f"{100*m.get('done',0)/total:.0f}%" if total else ("100%" if total==0 else "—")
    def eta(self,m):
        seconds=m.get("eta")
        return "—" if seconds is None else f"{max(0,int(seconds))//60}m {max(0,int(seconds))%60:02d}s"
    def speed_eta(self,m):
        return f"{e.byte_label(m.get('speed',0))}/s · {self.eta(m)}" if m else "—"
    def refresh_activity(self):
        ids=list(dict.fromkeys(list(self.active)+[j.id for j,_,_ in self.pending]+list(self.monitors)+list(self.paused)+list(self.states)))
        self.queue.setRowCount(len(ids))
        for r,jid in enumerate(ids):
            self.queue.removeCellWidget(r,4)
            m=self.metrics.get(jid,{});st=self.states.get(jid,"Idle")
            vals=[self.labels.get(jid,jid),self.details.get(jid,st) if jid in self.active else st,m.get("file","—"),
                  f"{m.get('index')}/{m.get('count')}" if m else "—",self.percent(m),
                  f"{e.byte_label(m.get('done',0))} / {e.byte_label(m.get('total',0))}" if m else "—",
                  e.byte_label(m.get("speed",0))+"/s" if jid in self.active and m else "—",self.eta(m) if jid in self.active else "—"]
            for c,text in enumerate(vals):
                self.queue.setItem(r,c,W.QTableWidgetItem(str(text)))
            if m and m.get("total",0)>0:
                bar=W.QProgressBar();bar.setRange(0,100);bar.setValue(min(100,int(100*m["done"]/m["total"])))
                self.queue.setCellWidget(r,4,bar)
            else:self.queue.removeCellWidget(r,4)
        self.kpi["Active"].setText(str(len(self.active)))
        self.kpi["Queued"].setText(str(len(self.pending)))
        self.kpi["Completed"].setText(str(sum(v=="Complete" for v in self.states.values())))
        self.kpi["Conflicts / errors"].setText(str(sum(v in ("Conflict","Error") for v in self.states.values())))
        speeds={"upload":0.0,"download":0.0}
        mt=time.monotonic()
        for jid in self.active:
            m=self.metrics.get(jid,{})
            if mt-m.get("updated",0)<=5 and self.details.get(jid,"").startswith(("Upload","Download")):
                speeds[m.get("action","download")]+=m.get("speed",0)
        self.kpi["Transfer speed"].setText(e.byte_label(sum(speeds.values()))+"/s")
        if mt-self.sample_time>=1:
            self.chart.sample(speeds["download"],speeds["upload"])
            self.sample_time=mt
    def set_concurrency(self,val):
        self.concurrency=val;self.pool.setMaxThreadCount(val);self.save()
    def find_job(self,jid):
        return next((j for j in self.jobs if j.id==jid),None)
    def enqueue(self,j,reason,token=None):
        if not self.eligible(j) or j.id in self.active or j.id in self.paused or any(q.id==j.id for q,_,_ in self.pending):
            return
        p=self.profile(j)
        self.labels[j.id]=self.jlabel(j)
        if not p:
            self.states[j.id]="Error";self.paused.add(j.id);self.log("Missing server: "+j.server_name);return
        self.pending.append((copy.deepcopy(j),reason,token));self.states[j.id]="Queued";self.metrics.pop(j.id,None)
    def tick(self):
        if self.closing:return
        now=datetime.now();stamp=time.time();changed=False
        if self.auto.isChecked():
            for j in self.jobs:
                if not self.eligible(j) or j.id in self.paused or j.id in self.active or j.id in self.monitors or any(q.id==j.id for q,_,_ in self.pending):
                    continue
                token=e.schedule_token(*self.effective(j),now,self.db.last(j.id))
                if token:
                    self.enqueue(j,"Scheduled",token);changed=True
        for jid,due in list(self.monitors.items()):
            if stamp>=due and jid not in self.active and jid not in self.paused:
                j=self.find_job(jid);self.monitors.pop(jid,None)
                if j and self.eligible(j):
                    self.enqueue(j,"Monitoring");changed=True
        for j,reason,token in self.pending[:]:
            if len(self.active)>=self.concurrency:break
            p=self.profile(j)
            if not p or not self.find_job(j.id) or not self.eligible(j):
                self.pending.remove((j,reason,token));self.states[j.id]="Stopped";changed=True;continue
            busy=False
            for _,(aj,ap,_,_) in self.active.items():
                if overlaps(j.local_dir,aj.local_dir) or (
                    p.host.casefold()==ap.host.casefold() and p.port==ap.port and remote_overlaps(j.remote_dir,aj.remote_dir)):
                    busy=True;break
            if busy:continue
            self.pending.remove((j,reason,token))
            event=threading.Event();w=Worker(j,p,self.db,event)
            self.active[j.id]=(j,p,event,w)
            self.states[j.id]="Running";self.details[j.id]="Connecting"
            # Persist dispatch so group once executes separately for every eligible job.
            if token:self.db.record(j.id,token,stamp)
            self.db.started(j.id,stamp)
            self.log(f"{reason}: {self.jlabel(j)}")
            w.signals.status.connect(self.on_status);w.signals.log.connect(self.on_log)
            w.signals.progress.connect(self.on_progress);w.signals.finished.connect(self.on_finished)
            self.pool.start(w);changed=True
        if changed:self.refresh_jobs()
        else:self.refresh_activity()
    @QtCore.Slot(str,str)
    def on_status(self,jid,status):
        self.details[jid]=status
    @QtCore.Slot(str,str)
    def on_log(self,jid,msg):
        self.log(self.labels.get(jid,jid)+" | "+msg)
    @QtCore.Slot(str,object)
    def on_progress(self,jid,metrics):
        metrics=dict(metrics,updated=time.monotonic())
        self.metrics[jid]=metrics
        for r in range(self.table.rowCount()):
            if self.table.item(r,0).data(Qt.ItemDataRole.UserRole)==jid:
                self.table.item(r,10).setText(self.percent(metrics));self.table.item(r,11).setText(self.speed_eta(metrics))
                break
    @QtCore.Slot(str,str,object)
    def on_finished(self,jid,state,stats):
        record=self.active.pop(jid,None);self.stats[jid]=stats
        reason=self.stop_reasons.pop(jid,None)
        if reason:state=reason
        self.states[jid]=state
        self.on_log(jid,f"{state}: {stats['downloaded']} down, {stats['uploaded']} up, {stats['skipped']} skipped, {stats['conflicts']} conflicts")
        j=self.find_job(jid)
        if stats.get("security_blocked"):
            self.monitors.pop(jid,None)
            self.paused.add(jid)
            self.on_log(jid,"Security check failed. Verify the server using Test, then run/resume the job manually.")
        if not self.closing and j and j.monitor and self.eligible(j) and jid not in self.paused and not reason and state in ("Complete","Conflict","Error"):
            self.monitors[jid]=time.time()+max(5,j.interval_sec)
            if state=="Complete":self.states[jid]="Monitoring"
        self.refresh_jobs()
        if self.closing and not self.active:
            self._finish_close()
    def run_selected(self):
        for j in self.selected():
            self.paused.discard(j.id);self.enqueue(j,"Manual")
        self.refresh_jobs();self.tick()
    def run_group(self):
        g=self.filter.currentData()
        if g is None:
            W.QMessageBox.information(self,"Select group","Choose a group from the Group filter.");return
        for j in self.jobs:
            if j.group==g:self.paused.discard(j.id);self.enqueue(j,"Manual group")
        self.refresh_jobs();self.tick()
    def run_all(self):
        for j in self.jobs:self.paused.discard(j.id);self.enqueue(j,"Manual all")
        self.refresh_jobs();self.tick()
    def control(self,ids,pause):
        for jid in ids:
            self.pending=[q for q in self.pending if q[0].id!=jid]
            self.monitors.pop(jid,None)
            # Stopped jobs are held until explicitly run/resumed (even if schedules are enabled).
            self.paused.add(jid);reason="Paused" if pause else "Stopped"
            if jid in self.active:
                self.stop_reasons[jid]=reason;self.active[jid][2].set();self.states[jid]="Stopping"
            else:self.states[jid]=reason
        self.refresh_jobs()
    def pause_selected(self):self.control([j.id for j in self.selected()],True)
    def stop_selected(self):self.control([j.id for j in self.selected()],False)
    def resume_selected(self):
        for j in self.selected():
            if j.id in self.active:
                self.log("Wait until cancellation completes before resuming "+self.jlabel(j));continue
            self.paused.discard(j.id);self.enqueue(j,"Resume")
        self.refresh_jobs();self.tick()
    def stop_all(self):
        self.auto.setChecked(False)
        self.control(set(self.active)|{j.id for j,_,_ in self.pending}|set(self.monitors),False)
    def locked(self,jid):
        return jid in self.active or any(j.id==jid for j,_,_ in self.pending)
    def ensure_unlocked(self,ids):
        if any(self.locked(x) for x in ids):
            W.QMessageBox.warning(self,"Jobs active","Stop the affected jobs and wait for them to finish before editing.");return False
        return True
    def add_server(self):self.server_edit(None)
    def edit_server(self):
        i=self.server_list.currentRow()
        if 0<=i<len(self.servers):self.server_edit(i)
    def server_edit(self,i):
        old=self.servers[i] if i is not None else None
        if old and not self.ensure_unlocked([j.id for j in self.jobs if j.server_name==old.name]):return
        d=ServerDialog(self,old)
        if d.exec()!=W.QDialog.DialogCode.Accepted:return
        s=d.get_value()
        if any(p.name==s.name and p is not old for p in self.servers):
            W.QMessageBox.warning(self,"Duplicate","Server name already exists.");return
        if old:
            self.servers[i]=s
            for j in self.jobs:
                if j.server_name==old.name:j.server_name=s.name
        else:self.servers.append(s)
        self.save();self.refresh()
    def del_server(self):
        i=self.server_list.currentRow()
        if not 0<=i<len(self.servers):return
        p=self.servers[i]
        if any(j.server_name==p.name for j in self.jobs):
            W.QMessageBox.warning(self,"Referenced profile","Move or remove its jobs before deleting this server.");return
        if W.QMessageBox.question(self,"Delete server",f"Delete profile {p.name}?")==W.QMessageBox.StandardButton.Yes:
            self.servers.pop(i);self.save();self.refresh()
    def test_server(self):
        i=self.server_list.currentRow()
        if not 0<=i<len(self.servers):return
        self.test_server_profile(self.servers[i])
    def test_server_profile(self,profile):
        p=copy.deepcopy(profile)
        def run():
            c=e.make_client(p)
            try:c.connect();return f"{p.name}: connected successfully."
            finally:c.close()
        t=Task(run);self.tasks.append(t);t.signals.done.connect(self.test_done)
        QtCore.QThreadPool.globalInstance().start(t);self.log("Testing "+p.name)
    @QtCore.Slot(object,str)
    def test_done(self,result,error):
        self.log(error or result)
        if self.closing:
            return
        if isinstance(result,e.UnknownHostKey):
            profile=next((s for s in self.servers if s.name==result.profile_name and
                s.protocol=="sftp" and e.sftp_host_token(s)==result.hostname),None)
            if profile is None:
                W.QMessageBox.warning(self,"Server profile changed",
                                      "The server profile changed during testing. Select it and test again.")
                return
            if approve_sftp_key(self,result):
                self.log(f"SFTP host key saved for {result.hostname}. Retesting connection.")
                self.test_server_profile(profile)
            else:
                self.log("SFTP host key not saved. Connection cancelled.")
            return
        (W.QMessageBox.warning if error else W.QMessageBox.information)(self,"Server test",error or result)
    def add_group(self):self.group_edit(None)
    def edit_group(self):
        i=self.group_list.currentRow()
        if 0<=i<len(self.groups):self.group_edit(i)
    def group_edit(self,i):
        old=self.groups[i] if i is not None else None
        if old and not self.ensure_unlocked([j.id for j in self.jobs if j.group==old.name]):return
        d=v3.GroupDialog(self,old)
        if d.exec()!=W.QDialog.DialogCode.Accepted:return
        g=e.JobGroup(**asdict(d.get_value()))
        if not g.name or any(x.name==g.name and x is not old for x in self.groups) or (old and old.name=="Default" and g.name!="Default"):
            W.QMessageBox.warning(self,"Invalid group","Use a unique name; Default cannot be renamed.");return
        if g.schedule_mode=="interval" and g.interval_min<=0:
            W.QMessageBox.warning(self,"Invalid interval","Interval must be positive.");return
        if old:
            self.groups[i]=g
            for j in self.jobs:
                if j.group==old.name:j.group=g.name
        else:self.groups.append(g)
        self.save();self.refresh()
    def del_group(self):
        i=self.group_list.currentRow()
        if not 0<=i<len(self.groups):return
        g=self.groups[i]
        if g.name=="Default":return
        if not self.ensure_unlocked([j.id for j in self.jobs if j.group==g.name]):return
        if W.QMessageBox.question(self,"Delete group",f"Move jobs from {g.name} to Default?")==W.QMessageBox.StandardButton.Yes:
            self.groups.pop(i)
            for j in self.jobs:
                if j.group==g.name:j.group="Default"
            self.save();self.refresh()
    def add_job(self):self.job_edit(None)
    def edit_job(self):
        jobs=self.selected()
        if len(jobs)==1:self.job_edit(jobs[0])
    def job_edit(self,old):
        if not self.servers:
            W.QMessageBox.information(self,"No servers","Add a server first.");return
        if old and not self.ensure_unlocked([old.id]):return
        d=JobDialog(self,self.servers,self.groups,old)
        if d.exec()!=W.QDialog.DialogCode.Accepted:return
        j=d.get_value(old)
        if old:
            self.monitors.pop(old.id,None);self.jobs[self.jobs.index(old)]=j
        else:self.jobs.append(j)
        self.save();self.refresh()
    def del_job(self):
        jobs=self.selected()
        if not jobs or not self.ensure_unlocked([j.id for j in jobs]):return
        if W.QMessageBox.question(self,"Delete jobs",f"Remove {len(jobs)} job definitions? Files will not be deleted.")!=W.QMessageBox.StandardButton.Yes:return
        for j in jobs:
            self.jobs.remove(j);self.monitors.pop(j.id,None);self.paused.discard(j.id)
            for d in (self.states,self.metrics,self.details,self.labels,self.stats):d.pop(j.id,None)
        self.save();self.refresh()
    def closeEvent(self,event):
        if self.closing and not self.active:event.accept();return
        if self.dirty and not self.save():
            if W.QMessageBox.question(self,"Unsaved changes","Close without saving these changes?")!=W.QMessageBox.StandardButton.Yes:
                event.ignore();return
        self.closing=True;self.auto.setChecked(False);self.timer.stop()
        if self.active:
            event.ignore();self.stop_all();self.statusBar().showMessage("Waiting for active transfers to stop safely...")
        else:event.accept()
    def _finish_close(self):
        self.close()


def main():
    app=W.QApplication([])
    app.setStyleSheet(APP_STYLE)
    lock=QtCore.QLockFile(str(e.ROOT/"ftp_sync_v4.lock"))
    lock.setStaleLockTime(0)
    if not lock.tryLock(0):
        W.QMessageBox.warning(None,"FTPSync v4 already running","Close the other v4 instance in this installation before starting another.")
        return 1
    try:
        window=MainWindow()
    except Exception as exc:
        W.QMessageBox.critical(None,"FTPSync v4 startup failed",str(exc)+"\nThe original v3 configuration has not been modified.")
        return 1
    window.show()
    try:
        return app.exec()
    finally:
        lock.unlock()


if __name__=="__main__":
    raise SystemExit(main())
