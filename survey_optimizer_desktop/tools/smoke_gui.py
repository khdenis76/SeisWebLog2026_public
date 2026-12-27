"""Run from root: python -m survey_optimizer_desktop.tools.smoke_gui"""
import time
from ..app import MainWindow,STYLE
from ..qt import QtWidgets as W
from ..operation_time import categories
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
    r._select_all(True);r.progress.setChecked(True);r.vessel_count.setValue(2);r.fleet.selectRow(0)
    r.fields["weather_pct"][0].setValue(10);r.fields["technical_pct"][0].setValue(5)
    r._toggle_pick();r.map.clicked.emit(419850.,6799900.)
    assert r.build_config()['fleet'][0]['start']=='419850.00,6799900.00'
    assert r.build_config()['cap0']==56 and r.build_config()['cap1']==56
    assert r.build_config()['service_both'] is True
    r.calculate();wait(lambda:r.plan and not r.in_calculation)
    assert r.plan['count']==220
    assert r.fields['vessel'][0].toolTip() and s.fields['window'][0].toolTip()
    r.results_tabs.setCurrentIndex(1);app.processEvents()
    assert r.operation_panel.table.rowCount()==len(categories("receiver",r.config))+1
    r.operation_panel.chart.setCurrentIndex(1);app.processEvents()
    assert r.results_tabs.tabText(2)=='Daily production'
    assert r.results_tabs.count()==4
    assert r.results_tabs.tabText(3)=='Cumulative production'
    r.results_tabs.setCurrentIndex(2);app.processEvents()
    assert r.daily_panel.table.rowCount()>0
    assert r.daily_panel.graph.series[0] is not None
    r.results_tabs.setCurrentIndex(3);app.processEvents()
    assert r.cumulative_panel.table.rowCount()>0
    from ..production_chart import cumulative_rows
    assert r.cumulative_panel.graph.rows==cumulative_rows(r.daily_panel.graph.rows)
    r.cumulative_panel.scope.setCurrentIndex(1);app.processEvents()
    assert r.cumulative_panel.graph.rows
    r.cumulative_panel.scope.setCurrentIndex(0);app.processEvents()
    assert r.cumulative_panel.graph.rows==cumulative_rows(r.daily_panel.graph.rows)
    r.log_button.click();app.processEvents()
    assert r.log_window.isVisible() and not r.log_window.isModal()
    assert r.log_panel.table.rowCount()>0
    second=next(i for i,e in enumerate(r.log_panel.entries) if e['route_index']==1)
    r.log_panel.table.selectRow(second);app.processEvents()
    assert r.route.currentData()==1 and r.results_tabs.currentWidget() is r.map_page
    assert r._selected_operation==r.log_panel.entries[second]
    assert r._operation_layers and r.map._focus_artists
    # Clicking the row for the first vessel must preserve the fleet-log selection.
    first=next(i for i,e in enumerate(r.log_panel.entries) if e['route_index']==0)
    r.log_panel.table.selectRow(first);app.processEvents()
    assert r.route.currentData()==0 and r._selected_operation==r.log_panel.entries[first]
    assert r.log_panel.table.selectionModel().selectedRows()[0].row()==first
    r.log_panel.clear_button.click();app.processEvents()
    assert not r._operation_layers and not r.map._focus_artists
    r.log_panel.table.selectRow(first);app.processEvents()
    r.log_panel.filter.setCurrentIndex(1);app.processEvents()
    assert not r._operation_layers and all(e['activity']=='Deployment' for e in r.log_panel.entries)
    r.log_panel.table.selectRow(0);app.processEvents()
    assert r._operation_layers
    r.scenario.setCurrentIndex(1);app.processEvents()
    assert not r._operation_layers and r.log_panel.scenario is r.plan['fastest']
    r.scenario.setCurrentIndex(0);app.processEvents()
    r.log_window.close();app.processEvents()
    assert not r.log_window.isVisible()
    r.log_button.click();app.processEvents()
    assert r.log_window.isVisible() and r.log_panel.table.rowCount()>0
    r.log_window.close()
    r.results_tabs.setCurrentIndex(0)
    route=r.plan['recommended'];assert abs(route['calendar_seconds']/route['seconds']-1/.85)<1e-8
    r._seek(7500);assert r._playback
    win.tabs.setCurrentIndex(1);app.processEvents()
    s._toggle_pick();s.map.clicked.emit(419000.,6799500.);s.calculate()
    wait(lambda:s.plan and not s.in_calculation)
    assert s.plan['shots']==1000
    s.results_tabs.setCurrentIndex(1);app.processEvents()
    assert s.operation_panel.table.rowCount()==len(categories("source",s.config))+1
    s.results_tabs.setCurrentIndex(0)
    assert s.turn_select.count()>1;s.turn_select.setCurrentIndex(1)
    win.tabs.setCurrentIndex(2);b.select(True);b.run();wait(lambda:b.result and not b.busy)
    assert len(b.result["streams"])==2
    b.display.setCurrentIndex(1);app.processEvents()
    wait(lambda:not r.workers and not s.workers and not win.workers)
    print('Desktop GUI smoke test passed with',r.map.backend)
    win.close();app.processEvents()
if __name__=='__main__':main()
