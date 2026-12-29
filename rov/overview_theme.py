"""Presentation-only models for the ROV Project Overview."""
from bokeh.models import Plot, TileRenderer, WMTSTileSource, Spinner, Button, Div, Toggle, CustomJS, Row, ScrollBox
from bokeh.models import InlineStyleSheet

PREFIX = "swl_overview_"

_WIDGET_CSS = """
:host { color: var(--rw-text, #253347); color-scheme: inherit; }
.bk-input, input, select, .bk-btn-default {
    color: var(--rw-text, #253347);
    background-color: var(--rw-panel, #fff);
    border-color: var(--rw-line, #d6dee8);
}
.bk-btn-default:hover { background-color: var(--rw-hover, #e8f0f8); }
"""


def prepare_overview_bokeh(layout, section):
    """Mark standalone plots for the page controller; do not alter QC data.

    Keep independent light/dark tile sources: changing just the URL of an
    existing Bokeh renderer could reuse cached tiles from the previous style.
    Both use the existing provider/key/attribution and Web Mercator projection.
    """
    if layout is None:
        return layout
    if section not in ("progress", "deployment", "recovery"):
        raise ValueError("Unknown ROV overview section")
    layout.name = PREFIX + section + "_root"
    plots = sorted(layout.select({"type": Plot}), key=lambda model: model.id)
    # Current views each contain one plot. The family of names also supports
    # future multi-plot layouts.
    for index, plot in enumerate(plots):
        plot.name = PREFIX + section + "_plot_" + str(index)
        if section != "progress":
            continue
        for i, tile in enumerate(list(plot.select({"type": TileRenderer}))):
            tile.name = PREFIX + "tile_light_" + str(i)
            source = tile.tile_source
            url = getattr(source, "url", "")
            prefix = "https://api.maptiler.com/maps/streets-v4/"
            if not isinstance(source, WMTSTileSource) or not url.startswith(prefix):
                # Other/custom providers are still toggleable but not replaced.
                continue
            dark_source = WMTSTileSource(
                url=url.replace(prefix, "https://api.maptiler.com/maps/streets-v4-dark/", 1),
                attribution=source.attribution,
                tile_size=source.tile_size,
                min_zoom=source.min_zoom,
                max_zoom=source.max_zoom,
            )
            dark = plot.add_tile(dark_source)
            dark.name = PREFIX + "tile_dark_" + str(i)
            dark.visible = False

    # Keep the basemap toggle in the exact same Bokeh row as the other map settings.
    # The uploaded map refresh rebuilds this row as part of the same model.
    if section == "progress":
        controls = layout.children[0] if getattr(layout, "children", None) else None
        if isinstance(controls, Row):
            tile_toggle = Toggle(
                name=PREFIX + "tile_toggle", label="Basemap tiles: On",
                active=True, button_type="primary", disabled=True, width=142,
            )
            tile_toggle.js_on_change("active", CustomJS(code="""
                document.dispatchEvent(new CustomEvent("swl:overview-tile-toggle", {
                    detail: {active: cb_obj.active, id: cb_obj.id}
                }));
            """))
            items = [tile_toggle, *controls.children]
            for widget in items:
                # Keep the wide-map row compact without truncating spinner titles.
                if isinstance(widget, Spinner):
                    widget.width = min(int(widget.width or 140), 150)
                elif isinstance(widget, Button):
                    widget.width = min(int(widget.width or 125), 140)
            controls.children = items
            controls.spacing = 6
            controls.sizing_mode = "fixed"
            controls.width = sum(int(item.width or 140) + 4 for item in items) + controls.spacing * max(0, len(items)-1)
            controls.height = 58
            # A narrow split panel can scroll the same row rather than clip its settings.
            layout.children[0] = ScrollBox(
                child=controls, sizing_mode="stretch_width", height=77,
                horizontal_scrollbar="auto",
            )

    # Inherit the existing professional UI variables inside Bokeh shadow DOM.
    for cls in (Spinner, Button, Div, Toggle):
        for model in layout.select({"type": cls}):
            model.stylesheets = [*model.stylesheets, InlineStyleSheet(css=_WIDGET_CSS)]
    return layout
