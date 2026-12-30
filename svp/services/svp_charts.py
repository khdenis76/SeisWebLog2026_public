"""Offline, interactive Plotly SVP QC charts for the existing iframe tabs."""
from __future__ import annotations
from bisect import bisect_left
from collections import defaultdict
from html import escape
import math
from statistics import fmean
from .svp_qc import finite, utm_label, dms

PARAMETERS = [
    ("velocity_mps", "Sound Velocity", "m/s", "#2563aa"),
    ("salinity_psu", "Salinity", "PSU", "#087f71"),
    ("density_kgm3", "Density", "kg/m³", "#7839a8"),
    ("temperature_c", "Temperature", "°C", "#c06324"),
    ("conductivity_mscm", "Conductivity", "mS/cm", "#527941"),
]
COLORS = ["#306fba", "#d06f23", "#198b79", "#9b50b8", "#b64f62", "#707b35", "#6577a8"]


def _series(points, field):
    values = defaultdict(list)
    for row in points:
        depth, value = finite(row.get("depth_m")), finite(row.get(field))
        if depth is not None and depth >= 0 and value is not None:
            if field != "velocity_mps" or value > 0:
                values[depth].append(value)
    depths = sorted(values)
    return depths, [fmean(values[d]) for d in depths]


def _at_depth(depths, values, depth):
    if not depths or depth < depths[0] or depth > depths[-1]:
        return None
    i = bisect_left(depths, depth)
    if i < len(depths) and depths[i] == depth:
        return values[i]
    if i == 0 or i >= len(depths):
        return None
    return values[i-1] + (values[i]-values[i-1])*(depth-depths[i-1])/(depths[i]-depths[i-1])


def mean_curve(series, step=1):
    """One metre arithmetic ensemble mean of per-cast parameter values.

    Each cast contributes once per depth; no extrapolated values. Return
    contributor count so the user can judge coverage of deeper sections.
    """
    nonempty = [(ds, vs) for ds, vs in series if ds]
    if not nonempty:
        return [], [], []
    lo = max(0, math.ceil(min(ds[0] for ds, _ in nonempty)/step)*step)
    hi = math.floor(max(ds[-1] for ds, _ in nonempty)/step)*step
    if hi-lo > 20000:
        raise ValueError("Depth range exceeds QC grid limit; check depth units.")
    out_d, out_v, out_n = [], [], []
    for depth in range(lo, hi+1, step):
        values = [value for ds, vs in nonempty if (value := _at_depth(ds, vs, depth)) is not None]
        out_d.append(depth)
        out_v.append(fmean(values) if values else None)
        out_n.append(len(values))
    return out_d, out_v, out_n


def _safe(value):
    return escape(str(value or ""), quote=True)


def _label(profile):
    parts = [profile.get("rov"), ("Dive " + str(profile["dive"])) if profile.get("dive") is not None else None,
             str(profile.get("timestamp") or "")[:16]]
    return _safe(" · ".join(str(p) for p in parts if p) or profile.get("name") or "SVP profile")


def _layout(fig, title, unit="", depth=True):
    fig.update_layout(
        title={"text": title, "font":{"size":14}}, template="plotly_white",
        height=520 if depth else 640, autosize=True, margin=dict(l=55,r=20,t=68,b=50),
        hovermode="closest", legend=dict(orientation="h", yanchor="top", y=-0.13, font=dict(size=10)),
        font=dict(family="Arial, sans-serif",size=11)
    )
    if depth:
        fig.update_xaxes(title_text=unit, side="top", showgrid=True, zeroline=False)
        fig.update_yaxes(title_text="Depth (m)", autorange="reversed", showgrid=True, zeroline=False)


def _html(figures, title, note="", linked=False, dark=False, js_url=None):
    import plotly.io as pio
    if not figures:
        return '<!doctype html><html><body style="font-family:Arial;padding:12px">No plottable data.</body></html>'
    # Bundle Plotly JS locally in the document; no CDN for offshore operation.
    fragments = []
    for i, fig in enumerate(figures):
        if dark:
            fig.update_layout(template="plotly_dark", paper_bgcolor="#192330",plot_bgcolor="#192330",font_color="#e9eef7")
        fragments.append(pio.to_html(fig, include_plotlyjs=(i == 0 and not js_url), full_html=False,
            config={"responsive": True, "displaylogo": False, "scrollZoom": True},
            default_width="100%", default_height="100%"))
    style = """
      body{margin:0;background:var(--paper);color:var(--ink);font:13px Arial,sans-serif;}
      header{padding:12px 14px 0;font-weight:600}p{margin:6px 14px 10px;color:var(--muted)}
      .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,360px),1fr));gap:8px;padding:8px;}
      .plot{min-width:0;border:1px solid var(--border);border-radius:5px;overflow:hidden;}
      .single{grid-template-columns:1fr;}
    """
    colors = "--paper:#192330;--ink:#e9eef7;--muted:#b4c0cf;--border:#435067;" if dark else "--paper:#fff;--ink:#1d293a;--muted:#536171;--border:#dbe2eb;"
    body = "".join(f'<div class="plot">{fragment}</div>' for fragment in fragments)
    script = ""
    if linked and len(figures)>1:
        script = """<script>
          const plots=[...document.querySelectorAll('.js-plotly-plot')];
          let syncing=false;
          function bind(){
            if(plots.some(g=>typeof g.on!=='function')){setTimeout(bind,100);return;}
            for(const g of plots)g.on('plotly_relayout',e=>{
              if(syncing)return;
              let update=null;
              if(e['yaxis.autorange'])update={'yaxis.autorange':'reversed'};
              else if(e['yaxis.range'])update={'yaxis.range':e['yaxis.range']};
              else if(e['yaxis.range[0]']!==undefined&&e['yaxis.range[1]']!==undefined)
                update={'yaxis.range':[e['yaxis.range[0]'],e['yaxis.range[1]']]};
              if(!update)return;
              syncing=true;
              Promise.allSettled(plots.filter(p=>p!==g).map(p=>Plotly.relayout(p,update))).finally(()=>syncing=false);
            });
          }
          bind();
        </script>"""
    script_src = f'<script src="{escape(js_url, quote=True)}"></script>' if js_url else ""
    return (f'<!doctype html><html><head><meta charset="utf-8"><title>{escape(title)}</title>'
        f'<meta name="viewport" content="width=device-width, initial-scale=1"><style>:root{{{colors}}}{style}</style>{script_src}</head>'
        f'<body><header>{escape(title)}</header><p>{escape(note)}</p><div class="grid{" single" if not linked else ""}">'
        f'{body}</div>{script}</body></html>')


def profile_html(profile, dark=False, js_url=None):
    import plotly.graph_objects as go
    figures = []
    points = profile.get("points") or []
    for field, label, unit, color in PARAMETERS:
        depth, value = _series(points, field)
        if not depth:
            continue
        fig = go.Figure(go.Scatter(x=value,y=depth,mode="lines",name=label,line=dict(color=color,width=2),
                                  hovertemplate=f"{label}: %{{x:.3f}} {unit}<br>Depth: %{{y:.2f}} m<extra></extra>"))
        _layout(fig,label,f"{label} ({unit})")
        figures.append(fig)
    title = str(profile.get("name") or "SVP")
    note = "Processed cast; separate parameters and linked depth zoom." if profile.get("profile_source") == "Processed" else "Raw-only profile; not included in processed ensemble statistics."
    return _html(figures,title,note,linked=True,dark=dark,js_url=js_url)


def statistics_html(profiles, dark=False, js_url=None):
    import plotly.graph_objects as go
    processed = [p for p in profiles if str(p.get("profile_source") or "").lower()=="processed"]
    if not processed:
        return _html([], "No processed profiles", dark=dark).replace("No plottable data.", "No processed SVP profiles. Upload .svp files to calculate average curves.")
    figures = []
    for field, label, unit, color in PARAMETERS:
        fig = go.Figure()
        data = []
        for i, profile in enumerate(processed):
            ds, vs = _series(profile.get("points") or [], field)
            if not ds:
                continue
            data.append((ds,vs))
            fig.add_trace(go.Scatter(x=vs, y=ds, mode="lines", name=_label(profile),
                opacity=0.42, line=dict(color=COLORS[i % len(COLORS)],width=1),
                hovertemplate=f"{label}: %{{x:.3f}} {unit}<br>Depth: %{{y:.2f}} m<extra>{_label(profile)}</extra>",
                legendgroup=f"cast{i}"))
        if not data:
            continue
        depth, values, counts = mean_curve(data)
        fig.add_trace(go.Scatter(x=values,y=depth,customdata=counts,mode="lines",
            name="Average",line=dict(color=color,width=3.4),connectgaps=False,
            hovertemplate=f"Average {label}: %{{x:.3f}} {unit}<br>Depth: %{{y:.0f}} m<br>Contributing casts: %{{customdata}}<extra>Average</extra>"))
        _layout(fig,label,f"{label} ({unit})")
        # Legend is useful and clickable (including each individual cast); cap
        # the space consumed by long cast lists via legend scrolling.
        fig.update_layout(height=565 if len(data)<=5 else 680,legend=dict(font=dict(size=9)))
        figures.append(fig)
    return _html(figures,f"All casts and average ({len(processed)} processed profiles)",
        "Mean at each 1 m depth using only casts covering that depth. Click legend entries to show or hide casts; the bold line is the ensemble mean. Raw-only casts excluded.",
        linked=True,dark=dark,js_url=js_url)


def map_html(map_data, dark=False, js_url=None):
    import plotly.graph_objects as go
    groups = defaultdict(list)
    for row in map_data.get("svp") or []:
        x,y = finite(row.get("coord_e")),finite(row.get("coord_n"))
        if x is not None and y is not None:
            groups[row.get("coord_epsg")].append(row)
    preplot = [r for r in (map_data.get("preplot") or []) if finite(r.get("x")) is not None and finite(r.get("y")) is not None]
    # Preserve RP Preplot for the project's confirmed UTM33S coordinate system.
    # With one known zone, that zone is presumed to be the project CRS; never
    # mix multiple unconfirmed CRS coordinate spaces in one plot.
    known = [k for k in groups if k is not None]
    primary = 32733 if 32733 in known else known[0] if len(known)==1 else None
    if not groups and preplot:
        groups[None] = []
    figures=[]
    for epsg, rows in groups.items():
        fig=go.Figure()
        if preplot and (epsg==primary or not known):
            fig.add_trace(go.Scattergl(x=[r["x"] for r in preplot],y=[r["y"] for r in preplot],
                text=[_safe(f"RL {r.get('line') or ''} / {r.get('point') or ''}") for r in preplot],
                name="RP Preplot",mode="markers",marker=dict(size=3,color="#9ca3af",opacity=.55),
                hovertemplate="%{text}<br>E: %{x:.2f}<br>N: %{y:.2f}<extra>RP Preplot</extra>"))
        by_rov=defaultdict(list)
        for r in rows: by_rov[str(r.get("rov") or "Unknown ROV")].append(r)
        for i,(rov, items) in enumerate(sorted(by_rov.items())):
            custom=[]
            for r in items:
                custom.append([_safe(r.get("name")), _safe(r.get("timestamp")), _safe(r.get("dive")),
                    _safe(r.get("bottom_depth")), _safe(dms(r.get("latitude"),True) if epsg else None),
                    _safe(dms(r.get("longitude"),False) if epsg else None)])
            fig.add_trace(go.Scatter(x=[r["coord_e"] for r in items],y=[r["coord_n"] for r in items],customdata=custom,
                mode="markers",name=_safe(rov),marker=dict(size=11,symbol="diamond",color=COLORS[i%len(COLORS)],line=dict(width=1,color="white")),
                hovertemplate="%{customdata[0]}<br>UTC: %{customdata[1]}<br>Dive: %{customdata[2]}<br>Depth: %{customdata[3]} m<br>E: %{x:.2f}<br>N: %{y:.2f}<br>%{customdata[4]} %{customdata[5]}<extra>%{fullData.name}</extra>"))
        _layout(fig,utm_label(epsg),depth=False)
        fig.update_xaxes(title="Easting (m)",tickformat=".0f")
        fig.update_yaxes(title="Northing (m)",tickformat=".0f",scaleanchor="x",scaleratio=1)
        if len(rows)==1 and not (preplot and (epsg==primary or not known)):
            point=rows[0];fig.update_xaxes(range=[point["coord_e"]-500,point["coord_e"]+500]);fig.update_yaxes(range=[point["coord_n"]-500,point["coord_n"]+500])
        figures.append(fig)
    return _html(figures,"SVP location map", "Coordinates are plotted by CRS. Receiver preplot is displayed in the project's presumed matching coordinate system. Legacy casts without CRS appear separately.",dark=dark,js_url=js_url)
