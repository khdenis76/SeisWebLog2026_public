"""Responsive layout for the three interactive BBOX offset QC pages."""
from bokeh.layouts import column, row
from bokeh.models import Div


def build_compact_offset_dashboard(p, hist_list, stats_html, hist_height=170):
    """Reuse the existing figures; replace only their layout.

    Top: statistics alongside the primary 2-D scatter / confidence ellipse.
    Bottom: three or four equal-width histograms in a horizontal strip.
    Bokeh fills the parent slot, whose height is set by the workspace script.
    """
    stats_html = (stats_html
                  .replace("font-size:13px;", "font-size:12px;")
                  .replace("line-height:1.45;", "line-height:1.28;")
                  .replace("padding:10px 12px;", "padding:8px 10px;")
                  .replace("min-width:280px;", "min-width:0; overflow-wrap:anywhere;")
                  .replace("<br><br>", "<br>"))

    stats = Div(
        text=stats_html,
        width=310,
        sizing_mode="stretch_height",
        min_height=0,
        styles={"overflow-y": "auto", "overflow-x": "hidden"},
    )

    p.sizing_mode = "stretch_both"
    p.min_height = 240
    p.min_width = 290

    # Short labels keep the histograms readable on compact displays.
    labels = [
        ("ΔE Histogram", "ΔE (m)"),
        ("ΔN Histogram", "ΔN (m)"),
        ("2D Range Histogram", "2D Range (m)"),
    ]
    height = max(145, min(190, int(hist_height)))
    for index, hp in enumerate(hist_list):
        if index < len(labels):
            title, axis = labels[index]
        elif "Depth" in hp.title.text:
            title, axis = "ΔDepth Histogram", "ΔDepth (m)"
        else:
            title, axis = "ΔZ Histogram", "ΔZ (m)"
        hp.title.text = title
        hp.xaxis.axis_label = axis
        hp.height = height
        hp.min_width = 145
        hp.sizing_mode = "stretch_width"

    upper = row(stats, p, sizing_mode="stretch_both", spacing=8)
    lower = row(*hist_list, sizing_mode="stretch_width", height=height, spacing=6)
    return column(upper, lower, sizing_mode="stretch_both", spacing=6,
                  min_width=620, min_height=height + 246)
