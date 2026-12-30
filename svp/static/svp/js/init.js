import { initSVPSplit } from "./initSVPSplit.js?v=20261230-svpqc2";
import { initSVPTable } from "./initSVPTable.js?v=20261230-svpqc2";
import { initSVPUpload } from "./initSVPUpload.js?v=20261230-svpqc2";
import {initSVPConfig} from "./initSVPConfig.js";

document.addEventListener("DOMContentLoaded", () => {
  initSVPSplit();
  initSVPTable();
  initSVPUpload();
  initSVPConfig();
});