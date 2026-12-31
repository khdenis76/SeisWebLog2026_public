"""Expose the exact BokehJS files distributed with the installed Bokeh wheel.

Django's staticfiles finders serve this versioned directory in development.
collectstatic copies the same assets for deployments using STATIC_ROOT.
No network, asset download, database access or runtime copy is required.
"""
from pathlib import Path
import re

import bokeh

BOKEH_VERSION = str(bokeh.__version__)
if not re.fullmatch(r"[A-Za-z0-9_.+-]+", BOKEH_VERSION):
    raise RuntimeError(f"Unsupported Bokeh version string: {BOKEH_VERSION!r}")

BOKEH_STATIC_PREFIX = f"swl-bokeh/{BOKEH_VERSION}"
BOKEH_JS_DIR = Path(bokeh.__file__).resolve().parent / "server" / "static" / "js"
# Core first; the extension bundles require the core library.
BOKEH_JS_FILES = (
    "bokeh.min.js",
    "bokeh-widgets.min.js",
    "bokeh-tables.min.js",
    "bokeh-gl.min.js",
)

missing = [name for name in BOKEH_JS_FILES if not (BOKEH_JS_DIR / name).is_file()]
if missing:
    raise RuntimeError(
        f"Bokeh {BOKEH_VERSION} installation is missing local JavaScript assets: "
        + ", ".join(missing)
        + ". Repair Bokeh using SeisWebLog's Python environment."
    )


# A dedicated finder exposes only the approved bundles. Unlike prefix tuples
# in FileSystemFinder, this explicitly handles URL "/" and Windows "\\".
from fnmatch import fnmatchcase
from django.contrib.staticfiles.finders import BaseFinder
from django.core.files.storage import FileSystemStorage


class BokehAssetsFinder(BaseFinder):
    """Find the matching BokehJS files for runserver and collectstatic."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.storage = FileSystemStorage(location=BOKEH_JS_DIR)
        self.storage.prefix = BOKEH_STATIC_PREFIX
        self.paths = {
            f"{BOKEH_STATIC_PREFIX}/{name}": str(BOKEH_JS_DIR / name)
            for name in BOKEH_JS_FILES
        }

    def check(self, **kwargs):
        return []

    def find(self, path, find_all=False, **kwargs):
        # Django 5.1 uses all=, while Django 5.2 uses find_all=.
        if "all" in kwargs:
            find_all = kwargs.pop("all")
        if kwargs:
            raise TypeError(f"Unexpected finder arguments: {', '.join(kwargs)}")
        result = self.paths.get(str(path).replace("\\", "/"))
        if result is not None and not Path(result).is_file():
            result = None
        return ([result] if result else []) if find_all else result

    def list(self, ignore_patterns):
        for name in BOKEH_JS_FILES:
            if not any(fnmatchcase(name, pattern) for pattern in ignore_patterns):
                yield name, self.storage
