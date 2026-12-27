"""PyQtGraph projected map, with Matplotlib Qt fallback."""
from __future__ import annotations
import os
import numpy as np
from .qt import QtCore,QtGui,QtWidgets,Qt,Signal
from .map_data import COLORS
try:
    if os.environ.get('SWL_OPTIMIZER_MPL')=='1':raise ImportError
    import pyqtgraph as pg
except ImportError:
    pg=None

class SurveyMap(QtWidgets.QWidget):
    clicked=Signal(float,float)
    hovered=Signal(float,float,float)
    def __init__(self,parent=None):
        super().__init__(parent)
        self._shown={};self._artists=[];self._moving={};self._focus_artists=[];self._pick=False
        self._click_origin=None;self._press_view=None;self._bounds=None
        outer=QtWidgets.QVBoxLayout(self);outer.setContentsMargins(0,0,0,0)
        if pg is not None:
            self.backend='PyQtGraph'
            self.plot=pg.PlotWidget(background='#f8fafc')
            self.plot.setLabel('bottom','Easting',units='m');self.plot.setLabel('left','Northing',units='m')
            for axis in ('bottom','left'):
                a=self.plot.getAxis(axis);a.enableAutoSIPrefix(False);a.setPen(pg.mkPen('#63768c'));a.setTextPen(pg.mkPen('#31445b'))
            self.plot.showGrid(x=True,y=True,alpha=.22)
            self.vb=self.plot.getViewBox();self.vb.setAspectLocked(True)
            self.vb.setMouseMode(pg.ViewBox.PanMode)
            self.plot.setMenuEnabled(False)
            self.plot.scene().sigMouseClicked.connect(self._pg_click)
            self.plot.scene().sigMouseMoved.connect(self._pg_hover)
            outer.addWidget(self.plot)
        else:
            from matplotlib.figure import Figure
            from matplotlib.backends.backend_qtagg import FigureCanvasQTAgg
            self.backend='Matplotlib (Qt fallback)'
            self.figure=Figure(figsize=(7,5),facecolor='#f8fafc',layout='tight')
            self.plot=FigureCanvasQTAgg(self.figure);self.ax=self.figure.add_subplot(111)
            self._style_axes();outer.addWidget(self.plot)
            self.plot.mpl_connect('button_press_event',self._mpl_press)
            self.plot.mpl_connect('button_release_event',self._mpl_release)
            self.plot.mpl_connect('motion_notify_event',self._mpl_hover)
            self.plot.mpl_connect('scroll_event',self._mpl_scroll)
        self.setMinimumHeight(260)
        self.set_picking(False)
    def _style_axes(self):
        from matplotlib.ticker import ScalarFormatter
        self.ax.set_facecolor('#f8fafc');self.ax.set_aspect('equal',adjustable='box')
        self.ax.grid(True,color='#dce5ee',linewidth=.6,alpha=.8)
        self.ax.set_xlabel('Easting (m)');self.ax.set_ylabel('Northing (m)')
        for axis in (self.ax.xaxis,self.ax.yaxis):
            f=ScalarFormatter(useOffset=False);f.set_scientific(False);axis.set_major_formatter(f)
        self.ax.tick_params(colors='#526579',labelsize=9)
        from matplotlib.ticker import MaxNLocator
        self.ax.xaxis.set_major_locator(MaxNLocator(nbins=5));self.ax.yaxis.set_major_locator(MaxNLocator(nbins=6))
    def set_picking(self,on):
        self._pick=bool(on)
        self.plot.setCursor(Qt.CrossCursor if on else Qt.OpenHandCursor)
    def _pg_click(self,event):
        if not self._pick or event.button()!=Qt.LeftButton:return
        pos=event.scenePos()
        if self.vb.sceneBoundingRect().contains(pos):
            p=self.vb.mapSceneToView(pos);self.clicked.emit(float(p.x()),float(p.y()));event.accept()
    def _pg_hover(self,pos):
        if not self.vb.sceneBoundingRect().contains(pos):return
        p=self.vb.mapSceneToView(pos);px=self.vb.viewPixelSize()
        self.hovered.emit(float(p.x()),float(p.y()),8*max(abs(px[0]),abs(px[1])))
    def _mpl_press(self,event):
        if event.inaxes!=self.ax or event.button!=1:return
        self._click_origin=(event.x,event.y)
        self._press_view=(tuple(self.ax.get_xlim()),tuple(self.ax.get_ylim()),event.x,event.y)
    def _mpl_release(self,event):
        origin=self._click_origin;self._click_origin=None;self._press_view=None
        if origin is None or not self._pick or event.inaxes!=self.ax or event.button!=1:return
        if np.hypot(event.x-origin[0],event.y-origin[1])<=4 and event.xdata is not None:
            self.clicked.emit(float(event.xdata),float(event.ydata))
    def _mpl_hover(self,e):
        if e.inaxes!=self.ax:return
        if self._press_view and e.button==1:
            xl,yl,u,v=self._press_view
            # Pan independently of data sample density; dragging never picks a start.
            dx=(e.x-u)*(xl[1]-xl[0])/max(1,self.ax.bbox.width)
            dy=(e.y-v)*(yl[1]-yl[0])/max(1,self.ax.bbox.height)
            self.ax.set_xlim(xl[0]-dx,xl[1]-dx);self.ax.set_ylim(yl[0]-dy,yl[1]-dy)
            self.plot.draw_idle();return
        if e.xdata is not None:
            px=max(abs(np.diff(self.ax.get_xlim())[0])/max(1,self.ax.bbox.width),
                   abs(np.diff(self.ax.get_ylim())[0])/max(1,self.ax.bbox.height))
            self.hovered.emit(float(e.xdata),float(e.ydata),float(8*px))
    def _mpl_scroll(self,event):
        if event.inaxes!=self.ax or event.xdata is None:return
        factor=.8 if event.button=='up' else 1.25
        for lim,setlim,c in [(self.ax.get_xlim(),self.ax.set_xlim,event.xdata),(self.ax.get_ylim(),self.ax.set_ylim,event.ydata)]:
            setlim(c+(lim[0]-c)*factor,c+(lim[1]-c)*factor)
        self.plot.draw_idle()
    def set_layers(self,layers,visible):
        # Rebuild static items only on changes, not on the playback timer.
        previous=self.current_range()
        self._artists=[];self._moving={};self._focus_artists=[];self._shown=dict(visible)
        if pg is not None:self.plot.clear()
        else:self.ax.clear();self._style_axes()
        for layer in layers:
            if not len(layer.xy):continue
            color=layer.color or COLORS[layer.key]
            overlay=layer.key.startswith("gis:")
            if pg is not None:
                if layer.kind=='polygon':
                    qpath=QtGui.QPainterPath();qpath.setFillRule(Qt.WindingFill)
                    for polygon in layer.rings:
                        for ring in polygon:
                            qpath.moveTo(float(ring[0,0]),float(ring[0,1]))
                            for e,n in ring[1:]:qpath.lineTo(float(e),float(n))
                            qpath.closeSubpath()
                    item=QtWidgets.QGraphicsPathItem(qpath)
                    pen=pg.mkPen(color,width=layer.width,style=Qt.DashLine if layer.dashed else Qt.SolidLine)
                    pen.setCosmetic(True);item.setPen(pen)
                    brush=QtGui.QColor(layer.fill);brush.setAlphaF(layer.fill_alpha);item.setBrush(QtGui.QBrush(brush))
                    self.plot.addItem(item);self._artists.append((layer.key,item))
                elif layer.kind=='line':
                    pen=pg.mkPen(color,width=layer.width,style=Qt.DashLine if layer.dashed else Qt.SolidLine)
                    item=self.plot.plot(layer.xy[:,0],layer.xy[:,1],pen=pen,connect='finite',skipFiniteCheck=False)
                    item.setOpacity(layer.alpha);self._artists.append((layer.key,item))
                elif layer.kind=='text':
                    # Cap labels to keep dense survey maps responsive. Nodes themselves are not decimated.
                    stride=max(1,int(np.ceil(len(layer.xy)/250)))
                    for p,label in zip(layer.xy[::stride],layer.labels[::stride]):
                        item=pg.TextItem(label,color=color,anchor=(0,1));item.setPos(*p)
                        item.setZValue(8);self.plot.addItem(item);self._artists.append((layer.key,item))
                else:
                    item=pg.ScatterPlotItem(x=layer.xy[:,0],y=layer.xy[:,1],size=layer.size,
                        symbol=layer.symbol,pen=None,brush=pg.mkBrush(color),pxMode=True)
                    item.setOpacity(layer.alpha);self.plot.addItem(item);self._artists.append((layer.key,item))
                if overlay:
                    # For every shape item added on this iteration, set behind routes.
                    for key,item in reversed(self._artists):
                        if key!=layer.key:break
                        item.setZValue(-10)
            else:
                if layer.kind=='polygon':
                    from matplotlib.path import Path
                    from matplotlib.patches import PathPatch
                    from matplotlib.colors import to_rgba
                    paths=[]
                    for polygon in layer.rings:
                        for ring in polygon:
                            codes=np.full(len(ring),Path.LINETO,dtype=np.uint8)
                            codes[0]=Path.MOVETO;codes[-1]=Path.CLOSEPOLY
                            paths.append(Path(ring,codes))
                    item=PathPatch(Path.make_compound_path(*paths),facecolor=to_rgba(layer.fill,layer.fill_alpha),
                                  edgecolor=color,lw=layer.width,linestyle='--' if layer.dashed else '-',zorder=0)
                    self.ax.add_patch(item);self._artists.append((layer.key,item))
                elif layer.kind=='line':
                    item=self.ax.plot(layer.xy[:,0],layer.xy[:,1],color=color,lw=layer.width,
                        ls='--' if layer.dashed else '-',alpha=layer.alpha)[0]
                    self._artists.append((layer.key,item))
                elif layer.kind=='text':
                    stride=max(1,int(np.ceil(len(layer.xy)/250)))
                    for p,label in zip(layer.xy[::stride],layer.labels[::stride]):
                        item=self.ax.text(p[0],p[1],label,fontsize=8,color=color,clip_on=True)
                        self._artists.append((layer.key,item))
                else:
                    item=self.ax.scatter(layer.xy[:,0],layer.xy[:,1],s=layer.size**2,color=color,
                        marker='D' if layer.symbol=='d' else 'o',alpha=layer.alpha,linewidths=0,zorder=3)
                    self._artists.append((layer.key,item))
                if overlay:
                    for key,item in reversed(self._artists):
                        if key!=layer.key:break
                        item.set_zorder(0)
        self.set_visibility(visible)
        if previous:self.set_range(previous,pad=False)
        self._draw()
    def set_operation_focus(self,layers):
        """Replace only the selected-operation overlay, without rebuilding GIS
        and preplot layers or changing the current view."""
        for item in self._focus_artists:
            if pg is not None:self.plot.removeItem(item)
            else:item.remove()
        self._focus_artists=[]
        for layer in layers:
            if not len(layer.xy):continue
            color=layer.color or COLORS[layer.key]
            if pg is not None:
                if layer.kind=='line':
                    pen=pg.mkPen(color,width=layer.width,style=Qt.DashLine if layer.dashed else Qt.SolidLine)
                    item=pg.PlotDataItem(layer.xy[:,0],layer.xy[:,1],pen=pen,connect='finite')
                else:
                    item=pg.ScatterPlotItem(x=layer.xy[:,0],y=layer.xy[:,1],size=layer.size,
                        symbol=layer.symbol,pen=pg.mkPen('white',width=1.2),brush=pg.mkBrush(color),pxMode=True)
                item.setOpacity(layer.alpha);item.setZValue(19 if layer.kind=='line' else 20)
                self.plot.addItem(item,ignoreBounds=True)
            elif layer.kind=='line':
                item=self.ax.plot(layer.xy[:,0],layer.xy[:,1],color=color,lw=layer.width,
                    ls='--' if layer.dashed else '-',alpha=layer.alpha,zorder=19)[0]
            else:
                item=self.ax.scatter(layer.xy[:,0],layer.xy[:,1],s=layer.size**2,color=color,
                    marker='D' if layer.symbol=='d' else 'o',alpha=layer.alpha,
                    edgecolors='white',linewidths=1.2,zorder=20)
            self._focus_artists.append(item)
        self._draw()

    def set_visibility(self,visible):
        self._shown=dict(visible)
        for key,item in self._artists:
            if pg is not None:item.setVisible(visible.get(key,True))
            else:item.set_visible(visible.get(key,True))
        for key,item in self._moving.items():
            # Hidden data stays hidden until next active update.
            if pg is not None:item.setVisible(visible.get(key,True))
            else:item.set_visible(visible.get(key,True))
        self._draw()
    def current_range(self):
        if pg is not None:
            a,b=self.vb.viewRange();return (a[0],a[1],b[0],b[1])
        a,b=self.ax.get_xlim(),self.ax.get_ylim();return (a[0],a[1],b[0],b[1])
    def set_range(self,bounds,pad=True):
        if not bounds:return
        x0,x1,y0,y1=bounds
        if pad:
            dx=max(10,x1-x0)*.07;dy=max(10,y1-y0)*.07
            x0-=dx;x1+=dx;y0-=dy;y1+=dy
        if x1<=x0:x0-=5;x1+=5
        if y1<=y0:y0-=5;y1+=5
        if pg is not None:self.vb.setRange(xRange=(x0,x1),yRange=(y0,y1),padding=0,disableAutoRange=True)
        else:
            # Match limits to the available canvas area, preserving equal metres
            # in both axes while making the surrounding survey context visible.
            ratio=max(0.15,(self.plot.width()-118)/max(1,self.plot.height()-90))
            dx=x1-x0;dy=y1-y0
            if dx<dy*ratio:
                margin=(dy*ratio-dx)/2;x0-=margin;x1+=margin
            elif dy<dx/ratio:
                margin=(dx/ratio-dy)/2;y0-=margin;y1+=margin
            self.ax.set_xlim(x0,x1);self.ax.set_ylim(y0,y1);self._draw()
    def moving(self,positions,visible):
        for key in ('vessel','rov_a','rov_b'):
            p=positions.get(key);show=p is not None and visible.get(key,True)
            if key not in self._moving:
                if pg is not None:
                    item=pg.ScatterPlotItem(size=13 if key=='vessel' else 10,pen=pg.mkPen('white',width=1.5),brush=pg.mkBrush(COLORS[key]),pxMode=True)
                    self.plot.addItem(item);item.setZValue(15)
                else:item=self.ax.scatter([],[],s=95,color=COLORS[key],edgecolors='white',linewidths=1.2,zorder=15)
                self._moving[key]=item
            item=self._moving[key]
            if pg is not None:
                item.setData(x=[p[0]] if show else [],y=[p[1]] if show else []);item.setVisible(show)
            else:
                item.set_offsets(np.asarray([p] if show else [],dtype=float).reshape(-1,2));item.set_visible(show)
        self._draw()
    def _draw(self):
        if pg is None:self.plot.draw_idle()
