import {initRovUploadModal} from "./rovUpload.js?swl=rov-v1-1";
import {initDSRLinesSelectAll} from "./initDSRMainCheckBox.js";
import {initDSRLineFilters} from "./DSRLineFilter.js";
import {initDSRLineRowClick} from "./initDSRLineRowCLick.js";
import {initBBCsvHeaderFetch} from "./initBBCSVHeader.js";
import {initBBoxConfigSave} from "./initSaveBboxConfigBtn.js";
import {initSetDefaultBBoxConfig} from "./initSetDefaultBboxCfg.js";
import {initBboxFileSelectAll} from "./initmainBboxFileCheckbox.js";
import {initProdCardToggle} from "./initProdCardCollapseBtn.js";
import {initDeleteDSRLines} from "./initDeleteDsrLines.js";
import {initDeleteBBoxFiles} from "./initDeleteBboxFile.js";
import {initBboxPlotClick} from "./initBboxRowClick.js";
import {initCardMinMax} from "./initMinMaxCardButton.js";
import {initBBoxConfigDatalist} from "./bboxConfigPick.js";
import {initColumnToggles} from "./initColumnToggles.js";
import {initHoverDivs} from "./initHoverDIv.js";
import {initHoverTabPopups} from "./initHoverTabPopups.js";
import {initQCWindowButtons} from "./initQCWindowButton.js";
import {initQCCardCloseButtons} from "./initQCCardCloseButton.js";
import {initDsrExportSmModal} from "./dsrExportSm.js";
import {initDsrRovListAutoReload} from "./dsrExportRovs.js";
import {initDailyProdDaySelect} from "./dailyProdDaySelect.js";
import {initExportSpsModal} from "./initExportSpsModal.js";
import {initTideModal} from "./initTideModal.js";
// import {initDsrLineClick} from "./initDSRLineClick.js";
import {initBatteryLifeMap,initBatteryLifeRestMap} from "./initBatteryLifeButton.js";
import {initSMBatteryReport} from "./initSMBatteryReport.js";
import {initDSRHistogram} from "./initDSRHistogram.js";
import {initDSRLineSort} from "./initDSRLineSort.js";
import {initLineMinMaxQc} from "./initLineMinMaxQCBtn.js";
import {initDSRLineQCTabs} from "./initDSRLineQCTabs.js";
import {initRecalcAllBBoxStats} from "./initRecalcAllBBoxStats.js";
import {initBBoxFileTable} from "./initBBoxFileTable.js";
import {initBBoxFilter} from "./initBBoxFilter.js";
import {initEOLReport} from "./eol_report.js";
import {initRECDBHistogramCharts} from "./initRECDBHistogram.js";
import {initROVDepRecLoad} from "./initROVDepRecLoad.js";
import {initDSRSpeedHeadingMap} from "./initDSRSpeedHeadingMap.js";
import {initRecDbQcTabs} from "./initRecDbQcTabs.js";
import {initPlotlyResize} from "./initPlotlyResize.js";
import {initExportNodePositionReports} from "./initExportNodePositionReports.js";
import {initPolarHistogramTabs} from "./initPolarHistogramTabs.js";
import {initDailySMDaySelect} from "./initDailySMSelect.js?v=20270101-console-fix-v1";
import {initSMLineSelect} from "./initSMLineSelect.js?v=20270101-console-fix-v1";





// SWL_BBOX_QC_REPORT_V1
import {initBBoxQCReport} from "./initBBoxQCReport.js";
export function initAllJSForRovUpload() {
  initRovUploadModal();
  initDSRLinesSelectAll();
  initDSRLineFilters();
  initDSRLineRowClick();
  initBBoxConfigDatalist();
  initBBCsvHeaderFetch();
  initBBoxConfigSave();
  initSetDefaultBBoxConfig();
  initBboxFileSelectAll();
  initProdCardToggle();
  initDeleteDSRLines();
  initDeleteDSRLines();
  initDeleteBBoxFiles();
  initBboxPlotClick();
  initBBoxFilter();
  initBBoxQCReport();
  initEOLReport();
  initHoverDivs();
  initHoverTabPopups();
  initQCWindowButtons();
  initDsrRovListAutoReload();
  initDailyProdDaySelect();
  initDailySMDaySelect();
  initSMLineSelect();
  initExportSpsModal();
  initTideModal();
  initDsrExportSmModal({ rovNames: window.DSR_ROV_NAMES || [] });
  initBBoxFileTable();
  initRecalcAllBBoxStats();
  initBatteryLifeMap();
  initBatteryLifeRestMap();
  initSMBatteryReport();
  initDSRHistogram();
  initDSRLineSort();
  initLineMinMaxQc();
  initDSRLineQCTabs();
  initRECDBHistogramCharts();
  initROVDepRecLoad();
  initDSRSpeedHeadingMap();
  initRecDbQcTabs();
  initPlotlyResize();
  initExportNodePositionReports();
  initPolarHistogramTabs();


    // GNSS QC
  initCardMinMax({
    buttonId: "gnss-qc-min-max-btn",
    bodyId: "gnss-qc-card-body",
    iconId: "gnss-qc-toggle-icon",
  });

  // HDOP QC
  initCardMinMax({
    buttonId: "hdop-qc-min-max-btn",
    bodyId: "hdop-qc-card-body",
    iconId: "hdop-qc-toggle-icon",
  });
  initCardMinMax({
    buttonId: "depth-qc-min-max-btn",
    bodyId: "rov-depth-qc-card-body",
    iconId: "rov-depth-toggle-icon",
  });
  initCardMinMax({
    buttonId: "vessel-sog-min-max-btn",
    bodyId: "vessel-sog-card-body",
    iconId: "vessel-sog-toggle-icon",
  });
  initCardMinMax({
    buttonId: "hdg-cog-min-max-btn",
    bodyId: "hdg-cog-card-body",
    iconId: "hdg-cog-toggle-icon",
  });
  initCardMinMax({
    buttonId: "drift-min-max-btn",
    bodyId: "drift-card-body",
    iconId: "drift-toggle-icon",
  });


  //initColumnToggles(btn_id, div_id, icon_id, opts = {})
  initColumnToggles(
    "toggle-left-rov-btn",
    "left-rov-col",
    "left-rov-toggle-icon",
    { toggleElId: "right-rov-col", divOn: "col-12", divOff: "col-4" }
  );

  initColumnToggles(
    "toggle-right-rov-btn",
    "right-rov-col",
    "right-rov-toggle-icon",
    { toggleElId: "left-rov-col", divOn: "col-12", divOff: "col-4" }
  );
  initQCCardCloseButtons();
  // initRovTables();
  // initRovCharts();
}
