"""Bounded Bokeh glyphs for linked BlackBox QC time series.

BokehJS 3.8.2's Flatbush index can overflow its recursive sort on long
flat or highly repetitive curves. Partition before building each glyph.
This is rendering-only: all original samples and statistics remain intact.
"""
from __future__ import annotations
import numpy as np
import pandas as pd

MAX_GLYPH_POINTS = 2048


def bounded_chunks(series, *, overlap=False, max_points=MAX_GLYPH_POINTS):
    """Yield at most max_points records; optionally share one boundary vertex."""
    size = int(max_points)
    if size < 2:
        raise ValueError("max_points must be at least two")
    n = len(series)
    if not n:
        return
    if n <= size:
        yield series
        return
    advance = size - int(overlap)
    stop = n - 1 if overlap else n
    for start in range(0, stop, advance):
        yield series.iloc[start:start + size]


def line_samples(data, field, *, circular=False):
    """Keep all observations; break angle lines at the 0/360-degree seam."""
    series = data[["T", field]].rename(columns={field: "Value"}).copy()
    if circular:
        crossed = (series.Value.diff().abs() > 180).to_numpy()
        if crossed.any():
            base = series.assign(order=np.arange(len(series)) * 2 + 1)
            extra = base.loc[crossed, ["T", "order"]].copy()
            extra["order"] -= 1
            extra["Value"] = np.nan
            series = (pd.concat([base, extra], ignore_index=True)
                      .sort_values("order", kind="stable").drop(columns="order"))
    return series


def _source_data(chunk, extras=()):
    # Time stamps are UTC milliseconds. Numeric arrays avoid object serialization
    # and the implicit pandas Index column.
    out = {"T": chunk["T"].to_numpy(dtype="datetime64[ms]").astype("int64").astype("float64"),
           "Value": chunk["Value"].to_numpy(dtype=np.float64, na_value=np.nan)}
    for name in extras:
        out[name] = chunk[name].to_numpy(dtype=np.float64, na_value=np.nan)
    return out


def safe_lines(plot, series, *, color, name, width=1.3,
               dash="solid", alpha=.90):
    from bokeh.models import ColumnDataSource
    renderers = []
    for chunk in bounded_chunks(series, overlap=True):
        arrays = _source_data(chunk)
        valid = np.isfinite(arrays["Value"])
        if not valid.any():
            continue
        source = ColumnDataSource(data=arrays)
        renderers.append(plot.line("T", "Value", source=source, name=str(name),
                                   line_color=color, line_alpha=alpha,
                                   line_width=width, line_dash=dash))
        # A lone non-null reading has no connecting line; retain it visibly.
        if valid.sum() == 1:
            renderers.append(plot.scatter("T", "Value", source=source, name=str(name),
                                          size=3, color=color, alpha=alpha))
    return renderers


def safe_scatter(plot, series, *, color, name, extras=(), size=2.6, alpha=.70):
    from bokeh.models import ColumnDataSource
    renderers = []
    for chunk in bounded_chunks(series):
        arrays = _source_data(chunk, extras)
        if not np.isfinite(arrays["Value"]).any():
            continue
        source = ColumnDataSource(data=arrays)
        renderers.append(plot.scatter("T", "Value", source=source, name=str(name),
                                      size=size, line_color=None, fill_color=color,
                                      fill_alpha=alpha))
    return renderers
