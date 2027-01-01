"""Browser-free static report chart rendering; the interactive charts use Plotly."""
from __future__ import annotations

import os
from pathlib import Path
import tempfile
from threading import RLock

import numpy as np
import pandas as pd
from matplotlib.backends.backend_agg import FigureCanvasAgg
from matplotlib.figure import Figure
from matplotlib.ticker import MaxNLocator

_RENDER_LOCK = RLock()
COLORS = ["#2563eb", "#16a34a", "#f59e0b", "#7c3aed", "#0891b2", "#db2777", "#64748b"]


def _numeric(values):
    data = pd.to_numeric(pd.Series(values), errors="coerce")
    return data.replace([np.inf, -np.inf], np.nan)


def _empty(ax):
    ax.text(.5, .5, "No data", transform=ax.transAxes, ha="center", va="center",
            color="#64748b", fontsize=13)
    ax.set_axis_off()


def _daily(ax, frame):
    # Keep the same input order and values as the grouped Plotly chart.
    x = np.arange(len(frame))
    labels = [str(day) for day in frame["day"]]
    ax.bar(x - .2, _numeric(frame["deployed"]), width=.4, label="Deployed", color=COLORS[0])
    ax.bar(x + .2, _numeric(frame["recovered"]), width=.4, label="Recovered", color=COLORS[1])
    step = max(1, int(np.ceil(len(x) / 12)))
    ticks = sorted(set(range(0, len(x), step)) | {len(x)-1})
    ax.set_xticks(ticks, [labels[i] for i in ticks], rotation=30, ha="right")
    ax.set_ylabel("Nodes")
    ax.set_xlabel("Day")
    ax.yaxis.set_major_locator(MaxNLocator(integer=True))
    ax.legend(loc="best", frameon=False)
    ax.grid(axis="y", color="#e2e8f0", linewidth=.7)
    ax.set_axisbelow(True)


def _pie(ax, frame):
    # Like Plotly pie, repeated categories are combined.
    group = pd.DataFrame({"name": frame["name"].fillna("Unknown").astype(str),
                          "count": _numeric(frame["count"])})
    group = group.groupby("name", sort=False, as_index=False)["count"].sum(min_count=1)
    if (group["count"].dropna() < 0).any():
        raise ValueError("A contribution cannot be negative")
    group = group[group["count"] > 0]
    if group.empty:
        _empty(ax)
        return
    values = group["count"].to_numpy(dtype=float)
    labels = list(group["name"])
    colors = [COLORS[i % len(COLORS)] for i in range(len(labels))]
    wedges, _ = ax.pie(values, colors=colors, startangle=90,
                       wedgeprops={"width": .55, "edgecolor": "white", "linewidth": 1})
    ax.text(0, 0, f"{values.sum():,.0f}", ha="center", va="center", fontweight="bold")
    legend = [f"{label}: {value:,.0f} ({value / values.sum():.1%})"
              for label, value in zip(labels, values)]
    ax.legend(wedges, legend, loc="center left", bbox_to_anchor=(1, .5), frameon=False,
              fontsize=8)
    ax.set_aspect("equal")


def _histogram(ax, frame, title):
    values = _numeric(frame["value"]).dropna().to_numpy(dtype=float)
    if not len(values):
        _empty(ax)
        return
    ax.hist(values, bins=30, color=COLORS[0], edgecolor="white", linewidth=.35)
    ax.set_xlabel("Battery life" if "Battery" in title else "Radial offset from preplot (m)")
    ax.set_ylabel("Count")
    ax.yaxis.set_major_locator(MaxNLocator(integer=True))
    ax.grid(axis="y", color="#e2e8f0", linewidth=.7)
    ax.set_axisbelow(True)


def render_chart_png(path, kind, frame, title):
    """Render one chart with the shared Matplotlib installation, atomically."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Use the object-oriented Agg canvas to avoid changing the Qt/global backend.
    with _RENDER_LOCK:
        figure = Figure(figsize=(9.2, 4.4), facecolor="white", layout="constrained")
        FigureCanvasAgg(figure)
        ax = figure.add_subplot(111)
        ax.set_title(title, loc="left", fontsize=13, color="#0f172a", fontweight="bold")
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        if frame.empty:
            _empty(ax)
        elif kind == "daily":
            _daily(ax, frame)
        elif kind == "pie":
            _pie(ax, frame)
        elif kind == "histogram":
            _histogram(ax, frame, title)
        else:
            raise ValueError(f"Unknown report chart kind: {kind}")
        fd, temp = tempfile.mkstemp(prefix=".swl-chart-", suffix=".png", dir=path.parent)
        os.close(fd)
        try:
            figure.savefig(temp, format="png", dpi=200, bbox_inches="tight")
            os.replace(temp, path)
        finally:
            Path(temp).unlink(missing_ok=True)
            figure.clear()
    return path
