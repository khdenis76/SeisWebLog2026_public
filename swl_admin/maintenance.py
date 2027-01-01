"""Shared Windows installer, diagnostics and application launcher."""
from __future__ import annotations

import argparse
import datetime as dt
from importlib import metadata
import ipaddress
import os
import shutil
import sqlite3
import struct
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PY = sys.executable
LOG = ROOT / "logs" / "installation.log"
GDAL_INDEX = "https://gisidx.github.io/gwi"
GDAL_VERSION = "3.11.4"
OPENCV_REQUIREMENT = "opencv-python>=4.13.0.92,<5"
OPENCV_VARIANTS = (
    "opencv-python", "opencv-python-headless",
    "opencv-contrib-python", "opencv-contrib-python-headless",
)

def installed_distribution(name):
    try:
        return metadata.version(name)
    except metadata.PackageNotFoundError:
        return None

def legacy_ocr_status():
    """Return installed legacy OCR distributions, not module names."""
    return {name: version for name in ("easyocr", *OPENCV_VARIANTS)
            if (version := installed_distribution(name)) is not None}

def cleanup_legacy_ocr():
    """Explicit opt-in: remove the former OCR engine and known duplicate OpenCV.
    Do not remove PyTorch or other packages that might be used independently.
    Reinstall the chosen OpenCV distribution after uninstalling the shared cv2
    namespace, even if pip thinks opencv-python is already installed.
    """
    current = legacy_ocr_status()
    unexpected = set(current) & {"opencv-contrib-python", "opencv-contrib-python-headless"}
    if unexpected:
        raise RuntimeError("Additional OpenCV distributions found: " + ", ".join(sorted(unexpected)) +
                           ". Review these manually before using --cleanup-legacy-ocr.")
    remove = [name for name in ("easyocr", "opencv-python-headless") if name in current]
    if not remove:
        say("No legacy EasyOCR packages to remove.")
        return
    say("Removing obsolete OCR packages from this project's myenv: " + ", ".join(remove))
    run([PY, "-m", "pip", "uninstall", "-y", *remove], log=True)
    if "opencv-python-headless" in remove:
        run([PY, "-m", "pip", "install", "--force-reinstall", "--no-deps",
             OPENCV_REQUIREMENT], log=True)

def warn_legacy_ocr():
    current = legacy_ocr_status()
    variants = [name for name in OPENCV_VARIANTS if name in current]
    if "easyocr" in current or len(variants) > 1 or any(n != "opencv-python" for n in variants):
        say("WARNING: obsolete EasyOCR or additional OpenCV distribution(s) in myenv: " +
            ", ".join(current))
        say("For the old EasyOCR/headless installation, run run_it_first.bat --cleanup-legacy-ocr "
            "after closing SWL applications. Other OpenCV variants need manual review.")
        return True
    return False


def say(message):
    print(message, flush=True)


def run(args, *, log=False, check=True, log_path=None):
    args = [str(a) for a in args]
    say("> " + subprocess.list2cmdline(args))
    if log or log_path is not None:
        target_log = LOG if log_path is None else Path(log_path)
        target_log.parent.mkdir(parents=True, exist_ok=True)
        with target_log.open("a", encoding="utf-8") as f:
            f.write("\n> " + subprocess.list2cmdline(args) + "\n")
            f.flush()
            with subprocess.Popen(args, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                  text=True, encoding="utf-8", errors="replace") as proc:
                for line in proc.stdout:
                    print(line, end="", flush=True)
                    f.write(line)
                    f.flush()
                rc = proc.wait()
    else:
        rc = subprocess.run(args, cwd=ROOT).returncode
    if check and rc:
        raise RuntimeError(f"Command failed with exit code {rc}: {args[0]} {args[1:]}")
    return rc


def validate_python():
    if sys.version_info[:2] != (3, 11) or struct.calcsize("P") != 8:
        raise RuntimeError("SeisWebLog requires 64-bit Python 3.11. Run run_it_first.bat.")
    expected = ROOT / "myenv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if Path(PY).absolute() != expected.absolute():
        # Windows path case may differ; samefile is robust to casing, but a venv's
        # python must also have its prefix pointing to this project's myenv.
        if Path(sys.prefix).resolve() != (ROOT / "myenv").resolve():
            raise RuntimeError("Use the project's myenv interpreter, not system Python.")


def configure_tools():
    if os.name != "nt":
        return
    pf = Path(os.environ.get("ProgramFiles", r"C:\Program Files"))
    local = Path(os.environ.get("LOCALAPPDATA", str(Path.home() / "AppData/Local")))
    folders = [pf / "Tesseract-OCR", Path(r"C:\Tesseract-OCR"),
               local / "Programs/Tesseract-OCR",
               local / "Programs/MiKTeX/miktex/bin/x64",
               pf / "MiKTeX/miktex/bin/x64"]
    os.environ["PATH"] = os.pathsep.join([os.environ.get("PATH", ""), *[str(p) for p in folders if p.is_dir()]])


def install_system_tools(skip=False):
    configure_tools()
    missing = []
    for executable, package in [("tesseract", "UB-Mannheim.TesseractOCR"), ("pdflatex", "MiKTeX.MiKTeX")]:
        if shutil.which(executable):
            continue
        if not skip and shutil.which("winget"):
            try:
                answer = input(f"Install optional {package} via WinGet? [y/N]: ").strip().lower()
            except EOFError:
                answer = ""
            if answer in {"y", "yes"}:
                run(["winget", "install", "--id", package, "--exact", "--silent",
                     "--accept-source-agreements", "--accept-package-agreements"], log=True, check=False)
                configure_tools()
        if not shutil.which(executable):
            missing.append(executable)
    return missing


GDAL_SMOKE = """
import numpy as np
from osgeo import gdal, gdal_array
gdal.UseExceptions()
assert gdal.VersionInfo('RELEASE_NAME') == '3.11.4'
a = np.array([[1, 2], [3, 4]], dtype=np.float32)
ds = gdal.GetDriverByName('MEM').Create('', 2, 2, 1, gdal.GDT_Float32)
ds.GetRasterBand(1).WriteArray(a)
assert np.array_equal(ds.ReadAsArray(), a)
"""
SMOKE = GDAL_SMOKE + """
import io
import tempfile
from pathlib import Path
import django, pandas, bokeh, geopandas, fiona, shapely, pyproj, pyogrio
import scipy, rasterio, plotly, matplotlib, openpyxl, reportlab
import PySide6, shiboken6, pyqtgraph, cv2, pytesseract, paramiko, pyvista, pyvistaqt, vtk
import requests, pygments, xyzservices, bs4
from PIL import Image
from reportlab.pdfgen import canvas
from matplotlib.figure import Figure
from matplotlib.backends.backend_agg import FigureCanvasAgg

# Verify actual image processing, rather than only importing cv2 and Pillow.
gray = np.array([[0, 255]], dtype=np.uint8)
assert cv2.threshold(gray, 127, 255, cv2.THRESH_BINARY)[1].tolist() == [[0, 255]]
assert Image.fromarray(gray).size == (2, 1)

# A minimal GeoPackage write/read tests the real vector driver and shared GIS imports.
from shapely.geometry import Point
with tempfile.TemporaryDirectory(prefix='swl-gis-check-') as directory:
    path = Path(directory) / 'test.gpkg'
    frame = geopandas.GeoDataFrame({'id': [1]}, geometry=[Point(10, 20)], crs=4326)
    pyogrio.write_dataframe(frame, path, layer='points', driver='GPKG')
    result = pyogrio.read_dataframe(path, layer='points')
    assert len(result) == 1 and result.crs.to_epsg() == 4326
    assert result.geometry.iloc[0].equals(Point(10, 20))

# Verify static PNG and ReportLab PDF generation without a GUI or browser.
png = io.BytesIO()
fig = Figure(figsize=(2, 1))
FigureCanvasAgg(fig)
fig.add_subplot(111).plot([0, 1], [0, 1])
fig.savefig(png, format='png')
assert png.getvalue().startswith(bytes.fromhex('89504e470d0a1a0a'))
pdf = io.BytesIO()
doc = canvas.Canvas(pdf)
doc.drawString(36, 36, 'SWL test')
doc.save()
assert pdf.getvalue().startswith(b'%PDF')
print('Core imports, GDAL/NumPy, GeoPackage, OCR image, PNG and ReportLab PDF checks OK:',
      gdal.VersionInfo(), np.__version__)
"""


def dependency_setup(*, cleanup_ocr=False):
    validate_python()
    run([PY, "-m", "pip", "install", "--upgrade", "pip", "setuptools", "wheel", "packaging"], log=True)
    # Use the declared NumPy requirement before the GDAL wheel; never upgrade it
    # independently to an incompatible major/minor version.
    req = ROOT / "requirements.txt"
    numpy_req = next((line.strip() for line in req.read_text().splitlines()
                      if line.strip().lower().startswith(("numpy=", "numpy~", "numpy>", "numpy<"))), None)
    if not numpy_req:
        raise RuntimeError("requirements.txt must explicitly constrain NumPy")
    run([PY, "-m", "pip", "install", numpy_req], log=True)
    if cleanup_ocr:
        cleanup_legacy_ocr()
    run([PY, "-m", "pip", "install", "-r", req], log=True)
    # Always use the Windows binary GDAL wheel, not an accidental source build.
    if run([PY, "-c", GDAL_SMOKE],
           log=True, check=False):
        run([PY, "-m", "pip", "install", "--index-url", GDAL_INDEX, "--only-binary=:all:",
             "--no-deps", "--force-reinstall", f"GDAL=={GDAL_VERSION}"], log=True)
    diagnostics(log=True, django=False)


def diagnostics(*, log=False, django=True):
    validate_python()
    configure_tools()
    run([PY, "-m", "pip", "check"], log=log)
    run([PY, "-c", SMOKE], log=log)
    if django:
        run([PY, "manage.py", "check"], log=log)
    warn_legacy_ocr()
    optional_missing = []
    # Test actual executable discovery, Tesseract English language data and basic LaTeX.
    tesseract = shutil.which("tesseract")
    say(f"tesseract: {tesseract or 'NOT FOUND (OCR feature unavailable)'}")
    if not tesseract or run([PY, "-c",
            "import pytesseract; print(pytesseract.get_tesseract_version()); "
            "assert 'eng' in pytesseract.get_languages(config='')"], log=log, check=False):
        optional_missing.append("Tesseract OCR / English language data")
    latex = shutil.which("pdflatex")
    say(f"pdflatex: {latex or 'NOT FOUND (LaTeX PDF feature unavailable)'}")
    if not latex or run([latex, "--version"], log=log, check=False):
        optional_missing.append("MiKTeX / pdflatex")
    # WeasyPrint may require platform DLLs even though pip installed its wheel.
    if run([PY, "-c", "from weasyprint import HTML; assert HTML(string='<p>SWL test</p>').write_pdf().startswith(b'%PDF')"],
           log=log, check=False):
        optional_missing.append("WeasyPrint PDF backend")
    return optional_missing


def backup_registry():
    db = ROOT / "db.sqlite3"
    if not db.exists():
        return None
    folder = ROOT / "backup_updates" / "databases"
    folder.mkdir(parents=True, exist_ok=True)
    out = folder / ("db_before_migrate_" + dt.datetime.now().strftime("%Y%m%d_%H%M%S_%f") + ".sqlite3")
    with sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True, timeout=30) as src:
        with sqlite3.connect(out) as dst:
            src.backup(dst)
            result = dst.execute("PRAGMA quick_check").fetchone()[0]
            if result != "ok":
                raise RuntimeError(f"Database backup verification failed: {result}")
    say(f"Registry backup: {out}")
    return out


def migrate():
    run([PY, "manage.py", "check"])
    if run([PY, "manage.py", "makemigrations", "--check", "--dry-run"], check=False):
        raise RuntimeError("Model changes lack committed migrations. Developer: run manage.py makemigrations, review, and commit them before installation.")
    if run([PY, "manage.py", "migrate", "--check"], check=False):
        backup_registry()
        run([PY, "manage.py", "migrate", "--noinput"])


def setup(args):
    LOG.parent.mkdir(exist_ok=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write("\n=== Setup " + dt.datetime.now().isoformat() + " ===\n")
    dependency_setup(cleanup_ocr=args.cleanup_legacy_ocr)
    if args.dependencies_only:
        say("Dependencies verified. Database and optional system tools were not modified.")
        return
    missing = install_system_tools(args.skip_system)
    migrate()
    missing = sorted(set(missing + diagnostics(log=True)))
    if missing:
        say("Core installation completed; optional features NOT ready: " + ", ".join(missing))
    else:
        say("Installation completed. All checked components are ready.")
    say(f"Installation log: {LOG}")


def web(argv):
    parser = argparse.ArgumentParser(prog="runlocal.bat")
    parser.add_argument("--network", action="store_true")
    parser.add_argument("--host")
    parser.add_argument("--port", type=int)
    args = parser.parse_args(argv)
    if args.network:
        host = args.host or input("Enter this computer's trusted LAN IPv4 address (no public exposure): ").strip()
        try:
            address = ipaddress.IPv4Address(host)
        except ValueError as e:
            raise RuntimeError("Enter a specific IPv4 address assigned to this computer.") from e
        if not address.is_private or address.is_unspecified or address.is_loopback or address.is_multicast:
            raise RuntimeError("Network mode requires a specific private LAN IPv4 address.")
        say("WARNING: Django development server; trusted LAN only, never expose to the Internet.")
        os.environ["SWL_ALLOWED_HOST"] = host
    else:
        if args.host:
            raise RuntimeError("--host requires --network")
        host = "127.0.0.1"
    port = args.port if args.port is not None else (8000 if args.network else 8005)
    if not 1 <= port <= 65535:
        raise ValueError("Invalid port")
    migrate()
    say(f"Open http://{host}:{port}/")
    return run([PY, "manage.py", "runserver", f"{host}:{port}"], check=False)


MODULES = {"viewer": "dataviewer2.app", "ocr": "ocr.run_ocr_v5",
           "ftp": "ftpsync.ftp_sync_gui_v3", "optimizer": "survey_optimizer_desktop.app"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    setup_parser = sub.add_parser("setup")
    setup_parser.add_argument("--skip-system", action="store_true")
    setup_parser.add_argument("--dependencies-only", action="store_true")
    setup_parser.add_argument("--cleanup-legacy-ocr", action="store_true",
                              help="Remove obsolete EasyOCR and headless OpenCV from this SWL myenv; repair cv2.")
    sub.add_parser("diagnose")
    launch_parser = sub.add_parser("launch")
    launch_parser.add_argument("application", choices=["web", *MODULES])
    launch_parser.add_argument("arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    try:
        validate_python()
        configure_tools()
        if args.command == "setup":
            setup(args)
        elif args.command == "diagnose":
            missing = diagnostics(log=True)
            if missing:
                say("Optional features unavailable: " + ", ".join(missing))
        elif args.application == "web":
            return web(args.arguments)
        elif args.application == "viewer":
            return run([PY, "-X", "utf8", "-X", "faulthandler", "-u", "-m",
                        MODULES["viewer"], *args.arguments], check=False,
                       log_path=ROOT / "logs" / "dataviewer2_console.log")
        else:
            return run([PY, "-m", MODULES[args.application], *args.arguments], check=False)
        return 0
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        say(f"ERROR: {exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
