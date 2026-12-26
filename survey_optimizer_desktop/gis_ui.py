"""Shared reference-layer dock for both desktop maps."""
from .qt import QtWidgets as W, Qt
from .ui import button,label
from . import gis
from .hints import attach_fields,show_guide

class GISDock(W.QDockWidget):
    def __init__(self,main):
        super().__init__('GIS reference layers',main);self.main=main;self.layers=[];self.project=None;self.token=0;self.active_crs=''
        self.setMinimumWidth(280)
        body=W.QWidget();v=W.QVBoxLayout(body);v.setSpacing(8);self.setWidget(body)
        v.addWidget(label('Survey map CRS (projected metres)','sectionLabel'))
        self.epsg=W.QLineEdit();self.epsg.setPlaceholderText('e.g. 32733');v.addWidget(self.epsg)
        self.status=label('Open a project or enter the coordinate system for imported preplots.','muted');v.addWidget(self.status)
        row=W.QHBoxLayout();self.reload=button('Reload project',self.reload_project);row.addWidget(self.reload)
        self.add=button('Add GIS file…',self.add_file,True);row.addWidget(self.add);v.addLayout(row)
        self.source=W.QLineEdit();self.source.setPlaceholderText('Optional source EPSG override');v.addWidget(self.source)
        self.list=W.QListWidget();self.list.setSelectionMode(W.QAbstractItemView.ExtendedSelection);self.list.itemChanged.connect(self.changed);v.addWidget(self.list,1)
        row=W.QHBoxLayout();row.addWidget(button('Remove selected',self.remove));row.addWidget(button('Fit visible GIS',self.fit));v.addLayout(row)
        row=W.QHBoxLayout();row.addWidget(button('Show all',lambda:self.all(True)));row.addWidget(button('Hide all',lambda:self.all(False)));v.addLayout(row)
        self.details=W.QPlainTextEdit();self.details.setReadOnly(True);self.details.setMaximumHeight(105);v.addWidget(self.details)
        v.addWidget(label('SHP / GPKG / GeoJSON / KML. For Global Mapper .GMP, export vector layers as GeoPackage first. Reference layers do not constrain route calculations.','muted'))
        self.reload.setEnabled(False)
        v.addWidget(button('Field guide  ?',lambda:show_guide(self,'gis')))
        attach_fields(self,'gis')
    def set_project(self,project):
        changed=self.project is None or self.project.path!=project.path
        self.project=project;self.reload.setEnabled(True)
        if changed:
            self.token+=1;self.layers=[];self.active_crs='';self.epsg.clear();self.source.clear()
            self._show();self.reload_project()
    def _show(self):
        self.list.blockSignals(True);self.list.clear()
        for layer in self.layers:
            it=W.QListWidgetItem(f'{layer.name}  ({layer.count:,})')
            it.setToolTip(f'{layer.path}\nSource: {layer.crs}')
            it.setData(Qt.UserRole,layer.key);it.setFlags(it.flags()|Qt.ItemIsUserCheckable);it.setCheckState(Qt.Checked if layer.visible else Qt.Unchecked)
            self.list.addItem(it)
        self.list.blockSignals(False);self.sync()
    def sync(self):
        self.main.receiver.set_gis_layers(self.layers);self.main.source.set_gis_layers(self.layers)
    def changed(self,it):
        for layer in self.layers:
            if layer.key==it.data(Qt.UserRole):layer.visible=it.checkState()==Qt.Checked
        self.sync()
    def all(self,on):
        for l in self.layers:l.visible=on
        self._show()
    def remove(self,*_):
        ks={it.data(Qt.UserRole) for it in self.list.selectedItems()}
        self.layers=[l for l in self.layers if l.key not in ks];self._show()
    def fit(self,*_):
        self.main.receiver.fit_gis();self.main.source.fit_gis()
    def _run(self,fn,*args,done):
        self.token+=1;token=self.token;self.add.setEnabled(False);self.reload.setEnabled(False);self.status.setText('Reading vector layers…')
        def ok(value):
            if token==self.token:done(value)
        def err(message):
            if token==self.token:self.status.setText('GIS error');self.details.setPlainText(message)
        def end():
            if token==self.token:self.add.setEnabled(True);self.reload.setEnabled(bool(self.project))
        self.main._submit(fn,*args,done=ok,failed=err,finished=end)
    def reload_project(self,*_):
        if not self.project:return
        override=self.epsg.text().strip() or None
        def done(result):
            crs,layers,warnings=result
            self.active_crs=crs;self.epsg.setText(str(crs or ''));self.layers=layers
            self.status.setText(f'{len(layers)} project vector layers · CRS {crs or "not set"}')
            self.details.setPlainText('\n'.join(warnings));self._show()
        self._run(gis.load_project_layers,self.project.path,override,done=done)
    def add_file(self,*_):
        epsg=self.epsg.text().strip()
        if not epsg:self.status.setText('Enter the survey preplot EPSG first.');return
        try:
            target=gis.target_crs(epsg)
            if self.layers and target!=gis.target_crs(self.active_crs):
                self.status.setText('CRS changed. Reload project or remove existing layers before adding.');return
        except Exception as exc:self.status.setText(str(exc));return
        path,_=W.QFileDialog.getOpenFileName(self,'Add GIS vector files','','Vector GIS (*.shp *.gpkg *.geojson *.json *.kml *.kmz *.gmp *.gmw);;All files (*)')
        if not path:return
        override=self.source.text().strip() or None
        def run():return gis.load_vector(path,epsg,source=override)
        def done(layers):
            self.active_crs=epsg
            existing={l.key:l for l in self.layers}
            existing.update({l.key:l for l in layers});self.layers=list(existing.values())
            self.status.setText(f'{len(self.layers)} layers · CRS {epsg}');self.details.setPlainText('');self._show()
        self._run(run,done=done)
