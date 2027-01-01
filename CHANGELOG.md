# Changelog

## [2027.1.01.01] - 2027-01-01
- Consolidate all applications into the root shared requirements.txt; remove obsolete EasyOCR, PyShp, dotenv and runtime pytest requirements.
- Use Django 5.2 LTS, explicitly declare Pillow and Pyogrio, and keep GDAL 3.11.4 outside pip requirements.
- Remove the inactive EasyOCR UI option while preserving legacy OCR configurations.
- Add opt-in legacy OCR/OpenCV cleanup and expanded installer dependency, Tesseract and PDF checks.
- Generate static PDF report chart images with Matplotlib; interactive Plotly charts remain unchanged. No Kaleido or Chrome dependency.

## [2026.0.9.10] - 2026-03-02
### Added
- Source upload: auto year detection by JDAY
- Fleet: add purpose_id to sequence-vessel assignment
### Fixed
- Fix TooManyFilesSent by limiting uploads
### Changed
- UI: improve dark/light palette for QC badges

## [2026.0.9.9] - 2026-02-28
### Added
- Min/Max line QC plots with global legend
## [2026.1.0.3] - 2026-03-02
### Added
   -Different colors for SPS table highlight issues with Gun Depth 
   -Upload Source SPS files
   -Set colors for SPS table 
### Fixed
   
### Changed
## [2026.1.0.4] - 2026-03-04
### Added
   -Vessel filter for DSR table
   -Vessel sort for DSR table
   -Button  delete black box configuration 
   -Button  load/safe config to the json file for import/export (not tested yet)
   -FTP client updated groups added
   -Max SPI(shot point interval) sort updated 
### Fixed
   -DSR vie shows vessel  
### Changed
## [2026.1.0.5] - 2026-03-04
### Added
SHOT_TABLE QC & comparison with SPS files
Source SPS sorting
SPS project statistics 
### Fixed
Calculation of production/non-production per line
Shot table upload fixed 
### Changed
## [2026.1.0.6] - 2026-03-05
### Added
Source progress map plot added
Source sunbirst diagram added 
Source day by Day production added
### Fixed
Fixed migration removed wrong migration from folder  
Dataviewer fixed error when viewer crushed if bbox_config not exists  or bbox_file was not uploaded for this line 
### Changed
Source summary moved to Statistics tab
## [2026.1.0.7] - 2026-03-06
### Added
In Source QC  Source Line Map plot added 
In dataviewer to DSR table added Vessel and ROVs  
Source day by Day production added
On sps line click line map opened
### Fixed
Compare shot table and SPS 
Fixed sps sort   
Export/Import/Delete BlackBox config  
### Changed
## [2026.1.0.8] - 2026-03-08
### Added
Added toasts for all input from ROV page
Added aditional modals for ROV page 
### Fixed
 Main ROV page fixed.  
In dataviewer fixed wrong ROV name 
### Changed
## [2026.1.0.9] - 2026-03-10
### Added
In dataviewer bbox timegraphs added.
Baseproject module replaced modals and tosats were added 
### Fixed
## [2026.1.1.0] - 2026-03-18
### Added
New nodule OCR studio added
tesseract library added runlocal changed to control instalation of tesseral
Line map, Dep vs Preplot and Timing graphs were added to the browser
Active project location check on start up. if path is wrong and folder/file not exists user will be sent to project page 
Logs functional added to the baseprojecr 
### Fixed
ROV filter fixed 
### Changed
The collumns order on DSR line table was changed in order to better view
## [2026.1.02.00] - 2026-03-24
### Added
 ST Filter added
 ST tail load
 ST SailLine datavie on seq click 
 ST file name show up in window
 Recalc function added 
ST delete function added 
### Fixed
Datum and Static fields were not loaded for Source SPS before this issue was fixed.
Change shot_table loader. loading more fast but database should be isolated

### Changed
## [2026.1.02.01] - 2026-03-30
### Added
  Recover vs Dep plots added 
  BBOX filter button added 
  BBOX recalc button added 
 
### Fixed
Datum and Static fields were not loaded for Source SPS before this issue was fixed.
Change shot_table loader. loading more fast but database should be isolated

### Changed
  BBOX File statistics changed 
  Update loader changed 
## [2026.1.02.02] - 2026-04-25
### Added
   
 
### Fixed
REC_DB optional fixed. 
### Changed
## [2026.1.02.05] - 2026-05-03
### Added
Gund Depth and Wated Depth plots added
BBox plots GNSS1 vs GNSS2  and ROV1 vs ROV2 dx/dy plots
### Fixed
Fixed an error in Daily recover statistics 
Deployed and recovered by ROV now has date filters 
### Changed
## [2026.1.02.06] - 2026-05-07
### Added
Source lines plots above WD,GD and Density map added
On Preplot page SHooting Template added and Also it is available in ROV page
### Fixed
 
### Changed  
## [2026.1.02.07] - 2026-05-07
### Added
Production Monitor view added. 
In SM export added option to export only prime deployment cooordinates and filter by line,point
### Fixed
Export deployment coordinates fixed 
### Changed  
## [2026.1.02.08] - 2026-05-30
### Added
Export Final comparison to PDF added 
Export SPS files in feet or meters added
Add 4 new plots two polar and two bull eye 
add more qc plots for rec_db 
### Fixed
Export FB to SPS fixed  
### Changed
## [2026.1.02.09] - 2026-06-01
### Added
### Fixed
Fixed install librayries.
Fixed project settings save. 
### Changed
## [2026.1.03.00] - 2026-07-17
### Added
### Fixed
Fixed sequence to vessel assignment 
### Changed
## [2026.1.04.00] - 2026-07-26
### Added
### Fixed
### Changed
## [2026.1.05.00] - 2026-07-30
### Added
Dataviewer2 added  with new options
SVP page added and changed 
### Fixed
Points comparison fixed pdf export 
### Changed
OCR studio button icons changed 
## [2026.1.06.00] - 2026-08-10
### Added
Dataviewer2 is Seisweblog desktop now 
### Fixed
Upload DSR data format was fixed  now the export SM is working  
### Changed
dataviewer is not in the project any more  
Dataviewer desktop opens with last edited project and ocr studio do the same 
## [2026.1.09.00] - 2026-12-22
### Added
SPS 2.1 export 
Tide file import and export to sps 
BBox Coordinates vs time  QC 2D plots 
### Fixed
Sail Line mask settings fixed
Export to SPS2.1 and SPS1.0 fixed
Line node map fixed
BlackBox config fixed
### Changed
## [2026.1.09.13] - 2026-12-25
### Added
### Fixed
### Changed


  



   

## [2026.1.09.16] - 2026-12-30

### Changed
- Consolidated Windows setup, diagnostics, web/desktop launchers and unified launcher menu.
- Source-only transactional updates and restore with verified rollback archive, local conflict checks and protected user configuration.
- Shared Python 3.11 x64 environment for all desktop modules; removed the optimizer environment fallback.
- Stop generating migrations at normal startup; verify committed migrations and back up the registry before pending migrations.
- Updated documentation, version and repository ignore rules.
- Removed mandatory QGIS environment initialization from Source bathymetry; use the standalone GDAL wheel installed in myenv.
