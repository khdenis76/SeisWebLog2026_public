# SeisWebLog OCR v3

PySide6 desktop tool for SeisWebLog that:
- reads the Django project list from the main Django SQLite database
- lets the user select a SeisWebLog project
- loads `DSR` from the selected project DB
- scans image folders with file mask support and optional subfolder recursion
- uses manual ROI configs saved as JSON
- OCRs Line / Station / E / N / Date / Time / other fields
- compares OCR coordinates with DSR coordinates
- shows image-level results and station summary tables
- validates the expected number of images per `(Line, Station)`
- exports CSV and TXT reports

## Run

Install dependencies once using the root `run_it_first.bat` and root `requirements.txt`. Start OCR Studio with `tools\ocr_studio.bat`. Tesseract OCR must be installed separately (the installer offers it).

```bash
python ocr/run_ocr_v3.py
```

or set the Django DB path in an environment variable:

```bash
set SEISWEBLOG_DJANGO_DB=D:\path\to\django.sqlite3
python ocr/run_ocr_v3.py
```

## Expected Django table
The tool reads projects from:
- `baseproject_project(id, name, db_path)`

## Expected project DB table
The tool reads coordinates from:
- `DSR(Line, Station, REC_X, REC_Y)`

## Notes
- The ROI editor is included for manual config creation.
- Sample config is in `ocr/configs/sample_rov_overlay.json`.
- OCR uses Tesseract via PyTesseract and OpenCV. EasyOCR / PyTorch is not required. Legacy JSON configs remain compatible.
- Double-click a result row to open the source image.

## Current scope
This v3 package is a working structured implementation and a solid base for deeper SeisWebLog integration. The OCR engine is intentionally generic so it can work across multiple projects. You will likely want to tune ROI positions and filename regex for each project overlay.


## OCR v5 notes

This package preserves the v3 interface and workflow, including menus, toolbar/icons, project DB autoload, ROI editor, config dialog, filters, exports, visit/check workflow, and station map. v5 adds quick filters, better table sorting, summary cards, multi-select station/image rows, database delete/reset tools, and map image-count labels next to DSR points. Run with `python ocr/run_ocr_v5.py` or keep using `python ocr/run_ocr_v3.py`.

### ROI Editor navigation

- Use **Zoom In**, **Zoom Out**, **100%**, or **Fit Image** above the image.
- The mouse wheel zooms around the pointer position; double-clicking the image fits it to the panel.
- Drag the vertical splitter between the image and ROI panels to resize them. The splitter position is remembered for the next session.
- Zooming changes only the display. ROI coordinates always remain in the original image coordinate system.

## Shared Lucide icons

The OCR interface uses SVG icons directly from `dataviewer2/icons`; icon files are not duplicated.
The normal project layout is:

```text
SeisWebLog/
├── dataviewer2/icons/
└── ocr/
```

The icon resolver searches subfolders recursively. For a non-standard layout, set:

```text
SEISWEBLOG_ICON_DIR=C:\path\to\SeisWebLog\dataviewer2\icons
```
