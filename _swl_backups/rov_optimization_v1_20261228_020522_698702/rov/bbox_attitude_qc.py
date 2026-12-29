"""Linked vessel/ROV pitch, roll, heading and MRU1-MRU2 differences."""
from __future__ import annotations

import numpy as np
import pandas as pd
from html import escape

from rov.bbox_linked_qc import (
    COLORS, _name, _time, _numeric, _stat_text, _range, _xrange,
    _plot, _heading, _layout, _empty, _lines, _hover,
)

# SWL_BBOX_ATTITUDE_MRU_v1
METRICS = ("PITCH", "ROLL", "HDG")
SENSOR_COLORS = {
    "mru1": COLORS["vessel"], "mru2": "#7954a8", "mru3": "#1598ae",
    "vessel": "#496173", "rov1": COLORS["rov1"], "rov2": COLORS["rov2"],
    "delta": "#b84160",
}


def _sql_column(table, existing, alias, candidates):
    """Resolve actual schema spellings. Missing optional fields yield SQL NULL."""
    def quote(s):
        return '"' + str(s).replace('"', '""') + '"'
    choices = []
    for candidate in candidates:
        name = existing.get(candidate.casefold())
        if name is not None:
            expr = table + "." + quote(name)
            if expr not in choices:
                choices.append(expr)
    value = ("NULL" if not choices else choices[0] if len(choices) == 1
             else "COALESCE(" + ", ".join(choices) + ")")
    return value + " AS " + quote(alias)


def _mru_candidates(i, metric):
    spellings = ("HDG", "HDT", "HEADING") if metric == "HDG" else (metric,)
    return tuple(name for suffix in spellings for name in (
        f"MRU{i}_{suffix}", f"MRU{i}{suffix}", f"VesselMRU{i}_{suffix}",
        f"Vessel_MRU{i}_{suffix}", f"VesselMRU{i}{suffix}",
    ))


def load_attitude_data(bbgr, *, file_name=None, file_id=None):
    """Dedicated read-only query, independent of the ordinary BBOX cache.

    Sensor headings are independent fields; the main vessel HDG is never
    substituted for an unavailable MRU heading in a difference calculation.
    """
    with bbgr._connect() as conn:
        bb = {str(r[1]).casefold(): str(r[1]) for r in conn.execute("PRAGMA table_info(BlackBox)")}
        cfg = {str(r[1]).casefold(): str(r[1]) for r in conn.execute("PRAGMA table_info(BBox_Configs_List)")}
    columns = ["bb.TimeStamp AS T", "bf.FileName AS FileName"]
    for i in (1, 2, 3):
        for metric in METRICS:
            columns.append(_sql_column("bb", bb, f"MRU{i}_{metric}",
                                       _mru_candidates(i, metric)))
        columns.append(_sql_column("cfg", cfg, f"Mru{i}Name", (f"mru{i}_name",)))
    for metric in METRICS:
        candidates = ((f"Vessel_{metric}", f"Vessel{metric}") if metric != "HDG"
                      else ("VesselHDG", "Vessel_HDG", "VesselHDT", "VesselHeading"))
        columns.append(_sql_column("bb", bb, f"Vessel_{metric}", candidates))
    for i in (1, 2):
        for metric in METRICS:
            field = f"ROV{i}_{metric}"
            candidates = (field,) if metric != "HDG" else (
                field, f"ROV{i}_HDT", f"ROV{i}_HEADING", f"ROV{i}HDG")
            columns.append(_sql_column("bb", bb, field, candidates))
        columns.append(_sql_column("cfg", cfg, f"Rov{i}Name", (f"rov{i}_name",)))
    columns.append(_sql_column("cfg", cfg, "VesselName", ("Vessel_name",)))
    return bbgr.load_bbox_data(file_name=file_name or None,
                              file_ids=[file_id] if not file_name and file_id else None,
                              columns=columns, use_cache=False, force_reload=True)


def prepare_attitude(data):
    """Preserve signed pitch/roll and normalize headings to [0, 360).

    MRU differences use row-aligned valid pairs only. Heading residuals
    are shortest signed angular differences on [-180, 180) degrees.
    """
    df = (data if data is not None else pd.DataFrame()).loc[
        :, lambda d: ~d.columns.duplicated()].reset_index(drop=True)
    d = pd.DataFrame({"T": _time(df)})
    vessel = _name(df, "VesselName", "Vessel")
    names = {}
    for i in (1, 2, 3):
        names[f"mru{i}"] = _name(df, f"Mru{i}Name", f"MRU{i}")
    names["vessel"] = vessel + " — navigation"
    names["rov1"] = _name(df, "Rov1Name", "ROV1")
    names["rov2"] = _name(df, "Rov2Name", "ROV2")
    names["delta"] = f"Δ {names['mru1']} − {names['mru2']}"
    for key, source in [(f"mru{i}", f"MRU{i}_") for i in (1, 2, 3)] + [
            ("vessel", "Vessel_"), ("rov1", "ROV1_"), ("rov2", "ROV2_")]:
        for metric in METRICS:
            field = source + metric
            # Accept the common direct VesselHDG column in plain data frames too.
            if key == "vessel" and metric == "HDG" and field not in df:
                field = "VesselHDG"
            v = _numeric(df, field)
            if metric == "HDG":
                d[f"{key}_{metric}"] = v.where(v.between(-360, 360)) % 360.0
            else:
                d[f"{key}_{metric}"] = v.where(v.abs().le(180))
    for metric in METRICS:
        diff = d[f"mru1_{metric}"] - d[f"mru2_{metric}"]
        if metric == "HDG":
            diff = (diff + 180.0) % 360.0 - 180.0
        d[f"delta_{metric}"] = diff
    d = d.dropna(subset=["T"]).sort_values("T", kind="stable").reset_index(drop=True)
    vessel_keys = [k for k in ("mru1", "mru2", "mru3", "vessel")
                   if d[[f"{k}_{m}" for m in METRICS]].notna().any().any()]
    return d, names, vessel_keys


def _attitude_legend(groups):
    """One common legend box, arranged in rows of up to three sensors."""
    from bokeh.layouts import column, row
    from bokeh.models import CheckboxGroup, Div, CustomJS
    cards = []
    for name, color, value, renderers in groups:
        cb = CheckboxGroup(labels=[str(name)], active=[0] if renderers else [],
                           disabled=not bool(renderers),
                           height=26, sizing_mode="stretch_width")
        cb.styles = {"color": color, "font-weight": "bold", "font-size": "14px"}
        cb.js_on_change("active", CustomJS(args={"rs": renderers},
                         code="for (const r of rs) r.visible = cb_obj.active.includes(0);"))
        content = Div(text=f'<div style="font:12px Arial;color:#27384a;overflow-wrap:anywhere;">'
                           f'<span style="display:inline-block;background:{color};width:20px;height:3px;'
                           f'vertical-align:middle;margin-right:6px;"></span>{value}</div>',
                      sizing_mode="stretch_width", min_height=62)
        cards.append(column(cb, content, sizing_mode="stretch_width", spacing=0))
    caption = Div(text="<b>Shared legend</b> &nbsp; "
                       '<span style="color:#6b7280;">Min / Max / Avg · circular mean for absolute heading · uncheck to hide curves</span>',
                  sizing_mode="stretch_width", min_height=20)
    rows = [row(*cards[i:i+3], sizing_mode="stretch_width", spacing=8)
            for i in range(0, len(cards), 3)]
    return column(caption, *rows, sizing_mode="stretch_width", spacing=5,
                  styles={"border":"1px solid #d8dee5", "border-radius":"6px",
                          "background-color":"#f7fafc", "padding":"8px 10px"})


def build_pitch_roll_layout(data, *, file_name=None):
    """Nine independent y panels with one shared UTC time range and toolbar."""
    from bokeh.models import Span, Range1d, Div
    from bokeh.layouts import column

    d, names, vessel_keys = prepare_attitude(data)
    header = _heading(data, d, "PITCH / ROLL / HDG — Attitude QC", file_name)
    if d.empty:
        return _empty(header)
    xr = _xrange(d)
    shared = Span(location=None, dimension="height", line_color="#64748b",
                  line_width=1, line_dash="dashed")
    rov_keys = ["rov1", "rov2"]
    group_keys = vessel_keys + rov_keys + ["delta"]
    grouped = {k: [] for k in group_keys}
    plots = []
    display = {"PITCH": "Pitch", "ROLL": "Roll", "HDG": "Heading"}
    for metric in METRICS:
        label = display[metric]
        for keys, owner in [(vessel_keys, "Vessel"), (["delta"], "MRU difference"),
                            (rov_keys, "ROV")]:
            is_diff = owner == "MRU difference"
            is_heading = metric == "HDG" and not is_diff
            fields = [f"{k}_{metric}" for k in keys]
            valid = any(d[f].notna().any() for f in fields)
            if valid:
                yr = _range(d, fields, kind="angle" if is_heading else "delta")
            else:
                yr = Range1d(0, 360) if is_heading else Range1d(-1, 1)
            title = (f"Δ{label} — {names['mru1']} minus {names['mru2']}" if is_diff
                     else f"{owner} {label}")
            if not valid:
                title += " — no valid paired readings" if is_diff else " — no valid readings"
            p = _plot(title, f"{'Δ' if is_diff else ''}{label} (deg)", xr, yr, shared,
                      height=190, bottom=(metric == "HDG" and owner == "ROV"),
                      angle=is_heading)
            if not is_heading:
                p.add_layout(Span(location=0, dimension="width", line_color="#9ca3af",
                                  line_dash="dashed"))
            for k, field in zip(keys, fields):
                # Break curves across north (or the +/-180 residual seam).
                grouped[k].extend(_lines(p, d, field, SENSOR_COLORS[k],
                                         names[k], unit="deg", circular=(metric == "HDG")))
            _hover(p, "deg")
            plots.append(p)

    groups = []
    for key in group_keys:
        values = []
        for metric in METRICS:
            label = display[metric]
            text = _stat_text(d[f"{key}_{metric}"],
                              circ=(metric == "HDG" and key != "delta"),
                              signed=(metric != "HDG" or key == "delta"))
            values.append(f"<b>{'Δ' if key == 'delta' else ''}{label}:</b> {text}")
        stats = values[0] + "".join(f'<div style="padding-left:27px;">{t}</div>' for t in values[1:])
        groups.append((names[key], SENSOR_COLORS[key], stats, grouped[key]))

    missing = [display[m] for m in METRICS if not d[f"delta_{m}"].notna().any()]
    if missing:
        notice = Div(text='<span style="color:#9f2727;"><b>MRU1–MRU2 comparison missing: </b>'
                          + escape(", ".join(missing)) +
                          '. Map both sensors for each unavailable channel and import the selected file if the readings were not stored.</span>',
                     sizing_mode="stretch_width", min_height=28)
        header = column(header, notice, sizing_mode="stretch_width", spacing=3)
    return _layout(header, _attitude_legend(groups), plots)
