"""Interactive native PyQtGraph production plots (no Matplotlib dependency)."""
from bisect import bisect_left
from .qt import QtCore, QtWidgets as W, Qt
from .production_chart import DAY_SECONDS, chart_series, daily_hover_text, utc_day_seconds
import pyqtgraph as pg


class ProductionGraph(W.QWidget):
    """Date-linked hover details, pan, rectangle zoom, series toggles and PNG."""
    def __init__(self, cumulative=False, parent=None):
        super().__init__(parent)
        self.cumulative = cumulative
        self.rows = []
        self.times = []
        self.mode = 'Deployment'
        self.series = [None, None]
        self.extent = None
        layout = W.QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(4)
        tools = W.QHBoxLayout()
        self.show_plan = W.QCheckBox('Theoretical')
        self.show_plan.setChecked(True)
        self.show_actual = W.QCheckBox('Actual DSR')
        self.show_actual.setChecked(True)
        self.show_actual.setStyleSheet('color:#b45b19;font-weight:600;')
        self.show_plan.toggled.connect(self._visibility)
        self.show_actual.toggled.connect(self._visibility)
        tools.addWidget(self.show_plan)
        tools.addWidget(self.show_actual)
        tools.addStretch(1)
        self.box_zoom = W.QToolButton()
        self.box_zoom.setText('Box zoom')
        self.box_zoom.setCheckable(True)
        self.box_zoom.setToolTip('Draw a rectangular zoom area. Uncheck to pan with the mouse.')
        self.box_zoom.toggled.connect(self._set_mouse_mode)
        tools.addWidget(self.box_zoom)
        reset = W.QPushButton('Reset zoom')
        reset.clicked.connect(self.reset_zoom)
        tools.addWidget(reset)
        export = W.QPushButton('Save PNG…')
        export.clicked.connect(self._save_png)
        tools.addWidget(export)
        layout.addLayout(tools)

        axis = pg.DateAxisItem(orientation='bottom', utcOffset=0)
        self.plot = pg.PlotWidget(background='#f8fafc', axisItems={'bottom': axis})
        self.plot.setMinimumHeight(200)
        self.plot.setLabel('bottom', 'UTC date')
        self.plot.setLabel('left', 'Cumulative nodes' if cumulative else 'Nodes per UTC day')
        for key in ('bottom', 'left'):
            a = self.plot.getAxis(key)
            a.enableAutoSIPrefix(False)
            a.setPen(pg.mkPen('#8293a4'))
            a.setTextPen(pg.mkPen('#31465a'))
        self.plot.showGrid(x=True, y=True, alpha=.20)
        self.plot.setMenuEnabled(False)
        self.vb = self.plot.getViewBox()
        self.vb.setMouseMode(pg.ViewBox.PanMode)
        self.vb.setLimits(yMin=0)
        self.plot.scene().sigMouseMoved.connect(self._hover)
        self.plot.setMouseTracking(True)
        self.plot.viewport().setMouseTracking(True)
        self.plot.viewport().installEventFilter(self)
        layout.addWidget(self.plot, 1)
        self.readout = W.QLabel()
        self.readout.setWordWrap(True)
        self.readout.setStyleSheet('background:#eaf0f6;color:#243b53;padding:5px;border-radius:4px;')
        layout.addWidget(self.readout)
        self.set_data([], self.mode)

    def _set_mouse_mode(self, checked):
        self.vb.setMouseMode(pg.ViewBox.RectMode if checked else pg.ViewBox.PanMode)

    def _visibility(self, *_):
        for item, check in zip(self.series, (self.show_plan, self.show_actual)):
            if item is not None:
                item.setVisible(check.isChecked())
        self._clear_hover()

    def _clear_hover(self):
        if hasattr(self, 'cursor'):
            self.cursor.hide()
        self.readout.setText('Hover over a UTC day for exact counts. Wheel to zoom; drag to pan.'
                             if self.rows else 'No production data to display.')

    def eventFilter(self, obj, event):
        if obj is self.plot.viewport() and event.type() == QtCore.QEvent.Leave:
            self._clear_hover()
        return super().eventFilter(obj, event)

    def _hover(self, pos):
        if not self.times or not self.vb.sceneBoundingRect().contains(pos):
            self._clear_hover()
            return
        x = self.vb.mapSceneToView(pos).x()
        j = bisect_left(self.times, x)
        i = min((k for k in (j-1, j) if 0 <= k < len(self.times)),
                key=lambda k: abs(self.times[k] - x))
        if abs(self.times[i] - x) > DAY_SECONDS/2:
            self._clear_hover()
            return
        self.cursor.setPos(self.times[i])
        self.cursor.show()
        self.readout.setText(daily_hover_text(self.rows[i], self.mode, self.cumulative).replace('\n', '   |   '))

    def set_data(self, rows, mode):
        self.rows = sorted(rows, key=lambda r:r[0])
        self.times = [utc_day_seconds(r[0]) for r in self.rows]
        self.mode = mode
        self.plot.clear()
        self.plot.setTitle(f'{self.rows[0][0]}  –  {self.rows[-1][0]}' if self.rows else '',
                           color='#52697c', size='10pt')
        self.series = [None, None]
        color = '#297da4' if mode == 'Deployment' else '#278d78'
        self.show_plan.setStyleSheet(f'color:{color};font-weight:600;')
        plan, actual = chart_series(self.rows)
        if plan:
            x, y = zip(*plan)
            if self.cumulative:
                self.series[0] = self.plot.plot(x, y, pen=pg.mkPen(color, width=2.5),
                    symbol='o', symbolSize=6, symbolBrush=color, symbolPen=pg.mkPen('w'))
            else:
                self.series[0] = pg.BarGraphItem(x=x, height=y, width=DAY_SECONDS*.73,
                    brush=pg.mkBrush(color), pen=pg.mkPen(color))
                self.plot.addItem(self.series[0])
        if actual:
            x, y = zip(*actual)
            self.series[1] = self.plot.plot(x, y,
                pen=pg.mkPen('#e98132', width=2.5) if self.cumulative else None,
                symbol='o', symbolSize=8, symbolBrush='#e98132', symbolPen=pg.mkPen('w', width=1))
            self.series[1].setZValue(5)
        self.cursor = pg.InfiniteLine(angle=90, movable=False,
            pen=pg.mkPen('#62798b', width=1, style=Qt.DashLine))
        self.plot.addItem(self.cursor, ignoreBounds=True)
        self.cursor.setZValue(10)
        self.cursor.hide()
        if self.times:
            ymax = max([v for _, v in plan + actual], default=1)
            self.extent = (self.times[0]-DAY_SECONDS*.6, self.times[-1]+DAY_SECONDS*.6,
                           max(1, ymax)*1.15)
        else:
            self.extent = None
        # Do not change user series visibility when data/filters change.
        self._visibility()
        self.reset_zoom()

    def reset_zoom(self, *_):
        if self.extent is not None:
            x0, x1, y1 = self.extent
            self.vb.setRange(xRange=(x0, x1), yRange=(0, y1), padding=0)
        else:
            # Avoid showing Unix epoch dates in an empty chart.
            now = QtCore.QDateTime.currentSecsSinceEpoch()
            self.vb.setRange(xRange=(now-DAY_SECONDS, now+DAY_SECONDS), yRange=(0, 1), padding=0)

    def _save_png(self, *_):
        if not self.rows:
            return
        title = ('cumulative' if self.cumulative else 'daily') + '_' + self.mode.lower() + '.png'
        filename, _ = W.QFileDialog.getSaveFileName(self, 'Save production chart', title, 'PNG images (*.png)')
        if not filename:
            return
        if not filename.lower().endswith('.png'):
            filename += '.png'
        try:
            self._clear_hover()
            if not self.grab().save(filename, 'PNG'):
                raise OSError('Could not save image.')
        except Exception as exc:
            W.QMessageBox.warning(self, 'Save chart', str(exc))
