"""Run from root: python -m survey_optimizer_desktop.tools.smoke_gui"""
import time
from ..app import MainWindow,STYLE
from ..qt import QtWidgets as W
def main():
    app=W.QApplication([]);app.setStyle('Fusion');app.setStyleSheet(STYLE)
    win=MainWindow(demo=True);win.show()
    r,s,b=win.receiver,win.source,win.speed
    def wait(predicate,timeout=35):
        end=time.monotonic()+timeout
        while time.monotonic()<end:
            app.processEvents()
            if predicate():return
            time.sleep(.02)
        raise AssertionError(f'Timed out: {r.notice.text()} / {s.notice.text()}')
    wait(lambda:r.preview and s.preview and b.files.count()==2 and not r.workers and not s.workers and not win.workers)
    assert r.preview['counts']['recovered']==22
    r._select_all(True);r.progress.setChecked(True)
    r.fields["weather_pct"][0].setValue(10);r.fields["technical_pct"][0].setValue(5)
    r._toggle_pick();r.map.clicked.emit(419850.,6799900.)
    assert r.build_config()['fleet'][0]['start']=='419850.00,6799900.00'
    r.calculate();wait(lambda:r.plan and not r.in_calculation)
    assert r.plan['count']==220
    assert r.fields['vessel'][0].toolTip() and s.fields['window'][0].toolTip()
    r.results_tabs.setCurrentIndex(1);app.processEvents()
    assert r.operation_panel.table.rowCount()==9
    r.operation_panel.chart.setCurrentIndex(1);app.processEvents()
    r.results_tabs.setCurrentIndex(0)
    route=r.plan['recommended'];assert abs(route['calendar_seconds']/route['seconds']-1/.85)<1e-8
    r._seek(7500);assert r._playback
    win.tabs.setCurrentIndex(1);app.processEvents()
    s._toggle_pick();s.map.clicked.emit(419000.,6799500.);s.calculate()
    wait(lambda:s.plan and not s.in_calculation)
    assert s.plan['shots']==1000
    s.results_tabs.setCurrentIndex(1);app.processEvents()
    assert s.operation_panel.table.rowCount()==11
    s.results_tabs.setCurrentIndex(0)
    assert s.turn_select.count()>1;s.turn_select.setCurrentIndex(1)
    win.tabs.setCurrentIndex(2);b.select(True);b.run();wait(lambda:b.result and not b.busy)
    assert len(b.result["streams"])==2
    b.display.setCurrentIndex(1);app.processEvents()
    wait(lambda:not r.workers and not s.workers and not win.workers)
    print('Desktop GUI smoke test passed with',r.map.backend)
    win.close();app.processEvents()
if __name__=='__main__':main()
