//import {initSourceUpload} from "./initSourceUpload.js";
import {initSourceWorkspace, initSourceSortControls} from "./initSourceWorkspace.js?v=20261231-source-polish";
import {initSpsTableSelection} from "./initSPSTableSelection.js";
import {initSpsDelete} from "./initSPSDelete.js?v=20261230-3";
import {initSpsTableFilterModal} from "./initSPSFilterModal.js?v=20261230-1";
import {initSourceTableHeaders, initMfaDelete} from "./initSourceTableHeaders.js?v=20261230-3";
import {initSourceQCMap} from "./initSourceQCMap.js";
import {initSourceQCStats} from "./initSourceQCStats.js?v=20261231-source-polish";
import {initDailyProductionTab} from "./initSourceDailyProduction.js?v=20261230-1";
import {initSpsRowLinePlot} from "./initSpsRowLinePlot.js?v=20261231-line-report";
import {initSourceUploadSubmit} from "./initSourceUploadModal.js?v=20270101-source-modal-osm1"
import {initSpsTableAdvancedSort} from "./initSPSTableSortModal.js?v=20261230-4";
import {initShotTableSort} from "./initShotTableSort.js";
//import {initShotSummaryBackendFilters} from "./initShotTableFilterModal.js";
import {initClickOnSTLine} from "./initClickOnSTLine.js";
import {initShotSummaryDelete} from "./initShotSummaryDelete.js?v=20261230-3";
import {initShotSummaryRecalc} from "./initShotSummaryRecalc.js";
import {initShotSummaryFilters} from "./initShotSummaryFilters.js";
import {initSourceBathyMaps} from "./initSourceBathyMaps.js";
import {initMfaReport} from "./initMfaReport.js";
import {initSpsLineReport} from "./initSpsLineReport.js?v=20261231-separate-reports";

//import {initRecalcLines} from "./initRecalcLines.js";

document.addEventListener("DOMContentLoaded", () => {
  initSourceWorkspace();
  initSourceUploadSubmit()
    //initSourceUpload();
    initSpsTableSelection();
    initSpsDelete();
    initSpsLineReport();
    //initSpsTableFilterModal();
    initSourceQCMap();
    initShotSummaryRecalc();
    initShotSummaryFilters();

    //initRecalcLines();
    initSpsTableFilterModal({
    tbodyId: "sps-table-tbody",
    countId: "sps-filter-count",
    quickClearId: "sps-filter-clear-quick",
    endpoint: "/source/sps/table-data/"
  });
    initSourceQCStats();
    initClickOnSTLine();
    initShotTableSort();
    initDailyProductionTab();
    initSpsRowLinePlot();
    initMfaReport();
    //initShotSummaryBackendFilters();
    initShotSummaryDelete();
    initSourceTableHeaders();
    initMfaDelete();
    initSpsTableAdvancedSort({
    tableId: "sps-table",
    theadId: "sps-table-thead",
    tbodyId: "sps-table-tbody",
    labelId: "sps-sort-label",
    storageKey: "seisweblog:sps-sort",
    maxLevels: 4,
  });
    initSourceSortControls();
    // Bathy / Density
initSourceBathyMaps();

const bathyTab = document.getElementById("source-bathy-map-tab");
if (bathyTab) {
  bathyTab.addEventListener("shown.bs.tab", () => {
    initSourceBathyMaps();
  });
}
});
