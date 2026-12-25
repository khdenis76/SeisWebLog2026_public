"""EOL HTML V8 graphics selection. Keep all V7 data/statistics as the source."""
from functools import lru_cache
from pathlib import Path

MARKER = "SWL_EOL_GRAPHICS_V8"
HEAVY = {"rov_ins_usbl", "rov_depth_motion", "vessel_sensor_qc",
         "bbox_qc_gnss", "bbox_qc_motion", "bbox_continuity",
         "deployment_single_node_map", "project_map", "deployment_vs_bbox"}

def graphics_options(payload):
    engine = str(payload.get("html_graphics_engine") or "plotly").strip().lower()
    if engine not in ("plotly", "bokeh", "hybrid"):
        raise ValueError("Unknown HTML graphics engine.")
    def flag(key, default):
        v = payload.get(key, default)
        if isinstance(v, bool):
            return v
        if str(v).lower() in ("1", "true", "on"):
            return True
        if str(v).lower() in ("0", "false", "off"):
            return False
        raise ValueError("Invalid HTML graphics option: "+key)
    return {"html_graphics_engine": engine, "html_webgl": flag("html_webgl", True),
            "html_lazy_charts": flag("html_lazy_charts", True)}

def check_bokeh(options):
    if options["html_graphics_engine"] != "plotly":
        try:
            from bokeh.resources import Resources
        except ImportError as exc:
            raise ValueError("Bokeh is not available in the SeisWebLog Python environment. Install the project's existing Bokeh requirement (3.8.2 or later), or select Plotly.") from exc

def pick_backend(fig, section, options):
    """Only migrate well-understood numeric/time scatter plots.
    Complex or colour-mapped traces remain exactly the original Plotly figures.
    """
    engine = options["html_graphics_engine"]
    if engine == "plotly" or engine == "hybrid" and section not in HEAVY:
        return "plotly"
    if not fig.data or any(t.type != "scatter" for t in fig.data):
        return "plotly"
    for t in fig.data:
        line, marker = t.line, t.marker
        if (t.fill not in (None,"none") or t.connectgaps is True or
            t.mode not in (None,"lines","markers","lines+markers") or
            line.shape not in (None,"linear","hv") or
            marker.showscale or marker.colorscale or
            any(v is not None and not isinstance(v,(str,int,float))
                for v in (line.color,line.width,marker.color,marker.size,marker.symbol,marker.opacity,marker.line.color,marker.line.width))):
            return "plotly"
        if marker.symbol and marker.symbol not in {"circle","square","diamond","cross","x","triangle-up","triangle-down","circle-open","square-open","diamond-open","triangle-up-open","circle-cross"}:
            return "plotly"
        if t.error_x.visible or t.error_y.visible:
            return "plotly"
    # Domain/axis correspondence, no log/categorical scales or overlaid axes.
    la=fig.layout
    for key in la:
        if key.startswith(("xaxis","yaxis")):
            a=la[key]
            if a.type not in (None,"linear","date","-") or a.overlaying:
                return "plotly"
    if any(s.type not in ("line","circle") or s.xref is None or s.yref is None for s in la.shapes):
        return "plotly"
    return "bokeh"

@lru_cache(maxsize=2)
def bokeh_scripts(webgl):
    from bokeh.resources import Resources
    components=["bokeh","bokeh-api"]+(["bokeh-gl"] if webgl else [])
    # BokehJS bundled inline, never CDN. Same version as the Python environment.
    return "".join("<script>"+s+"</script>" for s in Resources(mode="inline",components=components).js_raw)

def graphics_script():
    return Path(__file__).with_name("html_bokeh.js").read_text(encoding="utf-8")
