"""Restore the original Deployment bullseye and its four histograms."""
import numpy as np
import pandas as pd


def prepare_deployment_bullseye(df):
    """Use actual minus planned, with independent validity for INS and USBL."""
    d=df.copy().reset_index(drop=True) if df is not None else pd.DataFrame()
    def num(c):
        return pd.to_numeric(d[c],errors="coerce").replace([np.inf,-np.inf],np.nan) if c in d else pd.Series(np.nan,index=d.index,dtype=float)
    def text(c):
        return d[c].fillna("").astype(str).str.strip().replace({"nan":"","None":"","NaT":""}) if c in d else pd.Series("",index=d.index,dtype=str)
    def pair(e,n):
        a,b=num(e),num(n)
        valid=a.notna() & b.notna() & a.ne(0) & b.ne(0)
        return a.where(valid),b.where(valid)
    pre_e,pre_n=pair("PreplotEasting","PreplotNorthing")
    active=text("ROV").ne("") | text("TimeStamp").ne("")
    for prefix,kind in (("primary","Primary"),("secondary","Secondary")):
        e,n=pair(kind+"Easting",kind+"Northing")
        valid=active & pre_e.notna() & pre_n.notna() & e.notna() & n.notna()
        d["dX_"+prefix]=(e-pre_e).where(valid)
        d["dY_"+prefix]=(n-pre_n).where(valid)
    d["RangeToPreplot"]=np.hypot(d.dX_primary,d.dY_primary)
    for dest,src in (("Primary_e95","Sigma"),("Primary_n95","Sigma1"),
                     ("Secondary_e95","Sigma2"),("Secondary_n95","Sigma3")):
        s=num(src)
        d[dest]=s.where(s.ge(0))*np.sqrt(5.991)
    any_fix=d.dX_primary.notna() | d.dX_secondary.notna()
    return d.loc[any_fix].reset_index(drop=True)


def build_deployment_bullseye(g,df,line,color_scheme="light"):
    from bokeh.models import Div, Plot
    from bokeh.layouts import column
    d=prepare_deployment_bullseye(df)
    if d.empty:
        return Div(text="No valid Deployment vs Preplot coordinate pairs for this line.",sizing_mode="stretch_width")
    dark=color_scheme=="dark"
    bg,fg,grid,border=("#202937","#e3e9f2","#394658","#465467") if dark else (
        "#ffffff","#25354b","#e3e8ef","#c4cfdb")
    layout=g.make_dxdy_primary_secondary_with_hists(
        df=d,dx_p_col="dX_primary",dy_p_col="dY_primary",
        dx_s_col="dX_secondary",dy_s_col="dY_secondary",
        line_col="Line",station_col="Station",rov_col="ROV",deploy_time_col="TimeStamp",
        range_to_preplot_col="RangeToPreplot",sma_col="SMA95",
        p_sma_e95_col="Primary_e95",p_sma_n95_col="Primary_n95",
        s_sma_e95_col="Secondary_e95",s_sma_n95_col="Secondary_n95",
        title=f"Line {line} — Deployment vs Preplot",
        p_name="Primary (INS)",s_name="Secondary (USBL)",
        red_radius_mode="max",red_is_show=True,display_radius_mode="max",
        show_station_labels=True,max_station_labels=150,connect_pairs=True,
        show_pair_heatmap=True,show_worst_station=True,show_percentile_circles=True,
        show_colorbar=True,hist_show_std=True,hist_show_kde=True,
        top_bottom_hist_height=155,side_hist_width=140,
        primary_color="#60a5fa" if dark else "#2166bb",secondary_color="#ffad5a" if dark else "#d46a13",
        p50_circle_color="#4ade80" if dark else "#16804b",
        p95_circle_color="#c8a3fa" if dark else "#805ad5",
        red_circle_color="#ff8395" if dark else "#c53030",
        json_return=False,is_show=False,
    )
    # Preserve the original arrangement, but give stretch_both plots an explicit
    # height inside the lazy-loaded right pane, avoiding zero-height layouts.
    layout.sizing_mode="stretch_width"
    layout.height=910
    for p in layout.select({"type":Plot}):
        p.background_fill_color=p.border_fill_color=bg
        p.outline_line_color=border
        p.title.text_color=fg
        p.axis.axis_label_text_color=fg
        p.axis.major_label_text_color=fg
        p.axis.axis_line_color=border
        p.axis.major_tick_line_color=border
        p.axis.minor_tick_line_color=border
        p.grid.grid_line_color=grid
        if p.legend:
            p.legend.label_text_color=fg
            p.legend.background_fill_color=bg
            p.legend.border_line_color=border
    explanation=Div(text="Offsets = actual deployment − preplot (m). Circles use the larger valid radial offset per station record. Full range shown; no outliers are clipped.",
                    sizing_mode="stretch_width",styles={"color":fg,"font-size":"12px"})
    return column(explanation,layout,sizing_mode="stretch_width")
