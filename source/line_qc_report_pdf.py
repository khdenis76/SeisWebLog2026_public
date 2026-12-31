"""ReportLab PDF renderer; static copies of the same Source QC Bokeh models.

No browser, Selenium, wkhtmltopdf, LaTeX or external plotting dependencies beyond
the application's existing ReportLab, Matplotlib and Bokeh packages.
"""
from contextlib import suppress
from io import BytesIO
from math import ceil, isfinite
from threading import RLock
from xml.sax.saxutils import escape
import logging
import textwrap
import numpy as np

from .line_qc_report import fmt, report_sail_label
from .line_qc_details import code_color

LOG=logging.getLogger(__name__)
LOCK=RLock()


def _walk_layout(obj):
    from bokeh.models import Plot
    if isinstance(obj,Plot):
        if obj.title and obj.title.text:
            yield obj
        return
    for child in getattr(obj,"children",[]):
        if isinstance(child,(list,tuple)):
            child=child[0]
        yield from _walk_layout(child)


def _field(value,data,mask=None):
    if hasattr(value,"field"):
        value=data.get(value.field,[])
    elif hasattr(value,"value"):
        value=value.value
    elif isinstance(value,str) and value in data:
        value=data[value]
    if isinstance(value,(tuple,list,np.ndarray)):
        value=np.asarray(value,dtype=object)
        if mask is not None and len(value)==len(mask):
            value=value[mask]
    return value


def _number(value,data,mask=None):
    return np.asarray(_field(value,data,mask),dtype=float)


def _color(value,data,mask=None):
    from matplotlib.colors import is_color_like
    result=_field(value,data,mask)
    if result is None:return "none"
    if isinstance(result,np.ndarray):
        return [v if is_color_like(v) else "#64748b" for v in result.tolist()]
    return result if is_color_like(result) else "#64748b"


def _scalar(value,default=1):
    if hasattr(value,"value"):value=value.value
    try:return float(value)
    except (ValueError,TypeError):return default


def _dash(value):
    if hasattr(value,"value"):value=value.value
    if isinstance(value,(list,tuple)):
        return (0,tuple(value)) if value else "-"
    return {"dashed":"--","dotted":":","dotdash":"-.","dashdot":"-."}.get(str(value),"-")


def _render_figure(ax,p,*,map_aspect=False):
    from bokeh.models import GlyphRenderer, GroupFilter, Span, Title, DatetimeAxis
    import matplotlib.dates as mdates
    from matplotlib.collections import PolyCollection
    from matplotlib.ticker import ScalarFormatter
    date_axis=any(isinstance(x,DatetimeAxis) for x in p.xaxis)
    xfactor=86400000.0 if date_axis else 1.0
    codes=set()
    corrected=False
    for renderer in p.renderers:
        if not isinstance(renderer,GlyphRenderer) or not renderer.visible:continue
        g=renderer.glyph;data=renderer.data_source.data
        filt=getattr(renderer.view,"filter",None)
        mask=None
        if isinstance(filt,GroupFilter):
            mask=np.asarray(data.get(filt.column_name,[]),dtype=str)==str(filt.group)
            if filt.column_name=="QCCode":codes.add(str(filt.group))
        if "QCCode" in data:codes.update(str(c) for c in data["QCCode"])
        name=type(g).__name__
        layer=renderer.name or ""
        # Keep highlighted SOL/EOL above both context layers in the static report.
        zorder={"source_preplot":1,"receiver_preplot":2,"affected_receiver_preplot":3,"selected_sail_line":4,
                "selected_sail_endpoints":5,"selected_sail_labels":6}.get(layer,None)
        if name=="Scatter":
            x=_number(g.x,data,mask)/xfactor;y=_number(g.y,data,mask)
            size=_number(g.size,data,mask)
            marker=_field(g.marker,data,mask)
            if isinstance(marker,np.ndarray):marker="circle"
            mark={"circle":"o","diamond":"D","triangle":"^","square":"s","cross":"+","x":"x"}.get(str(marker),"o")
            face=_color(g.fill_color,data,mask) if _scalar(g.fill_alpha)>0 else "none"
            edge=_color(g.line_color,data,mask) if _scalar(g.line_alpha)>0 else "none"
            if getattr(g.y,"field",g.y)=="WaterDepthMSL":corrected=True
            ax.scatter(x,y,s=np.maximum(3,np.asarray(size,dtype=float)**2*.38),
                       marker=mark,facecolors=face,edgecolors=edge,
                       alpha=max(_scalar(g.fill_alpha),_scalar(g.line_alpha)),
                       linewidths=.45,zorder=zorder or 3)
        elif name=="MultiLine":
            xs=_field(g.xs,data,mask);ys=_field(g.ys,data,mask)
            color=_color(g.line_color,data,mask)
            for x,y in zip(xs,ys):
                ax.plot(np.asarray(x,dtype=float)/xfactor,np.asarray(y,dtype=float),color=color,
                        alpha=_scalar(g.line_alpha),linewidth=max(.6,_scalar(g.line_width)*.65),linestyle=_dash(g.line_dash),zorder=zorder or 2)
        elif name=="Line":
            ax.plot(_number(g.x,data,mask)/xfactor,_number(g.y,data,mask),
                    color=_color(g.line_color,data,mask),alpha=_scalar(g.line_alpha),
                    linewidth=max(.6,_scalar(g.line_width)*.7),linestyle=_dash(g.line_dash),zorder=zorder or 2)
        elif name=="VBar":
            x=_number(g.x,data,mask)/xfactor
            top=_number(g.top,data,mask);bottom=np.broadcast_to(_number(g.bottom,data,mask),top.shape)
            width=np.broadcast_to(_number(g.width,data,mask)/xfactor,top.shape)
            # One efficient collection instead of thousands of individual rectangle objects.
            verts=np.stack([np.column_stack([x-width/2,bottom]),np.column_stack([x-width/2,top]),
                            np.column_stack([x+width/2,top]),np.column_stack([x+width/2,bottom])],axis=1)
            polys=PolyCollection(verts,facecolors=_color(g.fill_color,data,mask),edgecolors="none",
                                 alpha=_scalar(g.fill_alpha))
            ax.add_collection(polys);ax.autoscale_view()
        elif name=="Text" and map_aspect:
            x=_number(g.x,data,mask);y=_number(g.y,data,mask);labels=_field(g.text,data,mask)
            ix=[i for i,label in enumerate(labels) if label]
            # PDF labels are sampled for legibility; interactive map keeps all label controls.
            stride=max(1,ceil(len(ix)/32))
            for i in ix[::stride]:
                ax.annotate(str(labels[i]),(x[i],y[i]),xytext=(3,2),textcoords="offset points",fontsize=6,
                            color=_color(g.text_color,data) if layer=="selected_sail_labels" else "#45576b",
                            fontweight="bold" if layer=="selected_sail_labels" else "normal",
                            zorder=zorder or 3,clip_on=True)
    for span in p.select({"type":Span}):
        if span.visible and span.dimension=="width" and isfinite(span.location):
            ax.axhline(span.location,color=_color(span.line_color,{}),
                       linewidth=max(.5,span.line_width*.7),alpha=span.line_alpha,
                       linestyle=_dash(span.line_dash),zorder=1)
    xt=p.xaxis[0] if len(p.xaxis) else None;yt=p.yaxis[0] if len(p.yaxis) else None
    ax.set_xlabel((xt.axis_label or "") if xt and xt.visible else "",fontsize=9)
    ax.set_ylabel((yt.axis_label or "") if yt and yt.visible else "",fontsize=8)
    if xt and not xt.visible:ax.tick_params(axis="x",labelbottom=False)
    if date_axis:
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S\n%d %b",tz=mdates.UTC))
    else:
        ax.xaxis.set_major_formatter(ScalarFormatter(useOffset=False))
        ax.ticklabel_format(style="plain",axis="x")
    ax.yaxis.set_major_formatter(ScalarFormatter(useOffset=False))
    ax.ticklabel_format(style="plain",axis="y")
    for axis,rng,factor in ((ax.set_xlim,p.x_range,xfactor),(ax.set_ylim,p.y_range,1)):
        lo,hi=getattr(rng,"start",None),getattr(rng,"end",None)
        if lo is not None and isinstance(lo,(float,int)) and isfinite(lo):axis(left=lo/factor) if axis==ax.set_xlim else axis(bottom=lo/factor)
        if hi is not None and isinstance(hi,(float,int)) and isfinite(hi):axis(right=hi/factor) if axis==ax.set_xlim else axis(top=hi/factor)
    if map_aspect:
        ax.set_aspect("equal",adjustable="datalim")
    subtitles=[t.text for t in p.above if isinstance(t,Title) and t is not p.title and t.text]
    title_lines=[p.title.text]
    for subtitle in subtitles:
        title_lines.extend(textwrap.wrap(subtitle,width=85,break_long_words=False))
    ax.set_title("\n".join(title_lines),fontsize=8.3,loc="left",
                 color="#183b59",fontweight="semibold",pad=5)
    ax.grid(True,color="#e1e8ef",linewidth=.6,zorder=0)
    ax.tick_params(labelsize=7.5,colors="#3b4b5b")
    for spine in ax.spines.values():spine.set_color("#adb9c6")
    return codes,corrected


def plot_png(item,map_aspect=False):
    """Rasterize the plot's actual Bokeh sources and QC reference lines via Matplotlib."""
    from bokeh.document import Document
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    from matplotlib.lines import Line2D
    doc=Document.from_json(item["doc"])
    plots=[p for r in doc.roots for p in _walk_layout(r)]
    if not plots:raise ValueError("No plotted figures in Bokeh document.")
    with LOCK:
        fig=Figure(figsize=(11.1,5.55),dpi=160,facecolor="white")
        FigureCanvasAgg(fig)
        axes=fig.subplots(len(plots),1,squeeze=False).ravel()
        codes=set(); corrected=False
        for ax,p in zip(axes,plots):
            c,m=_render_figure(ax,p,map_aspect=map_aspect);codes.update(c);corrected|=m
        handles=[Line2D([],[],linestyle="",marker="o",color=code_color(c,False),markersize=5,label=c or "(blank)") for c in sorted(codes)]
        if corrected:handles.append(Line2D([],[],linestyle="--",marker="D",color="#b45309",label="MSL corrected",markersize=4))
        if map_aspect:
            # Legend reflects actual map layers (source segments, receiver points, selected segment).
            for plot in plots:
                renderers={r.name:r for r in plot.renderers if getattr(r,"name",None)}
                if "source_preplot" in renderers:
                    g=renderers["source_preplot"].glyph
                    handles.append(Line2D([],[],color=_color(g.line_color,{}),linewidth=1.2,label="Source preplot"))
                if "receiver_preplot" in renderers:
                    g=renderers["receiver_preplot"].glyph
                    handles.append(Line2D([],[],linestyle="",marker="o",color=_color(g.fill_color,{}),markersize=4,label="Receiver preplot"))
                if "affected_receiver_preplot" in renderers:
                    g=renderers["affected_receiver_preplot"].glyph
                    handles.append(Line2D([],[],linestyle="",marker="o",color=_color(g.fill_color,{}),markersize=5,label="Affected receiver lines"))
                if "selected_sail_endpoints" in renderers:
                    g=renderers["selected_sail_endpoints"].glyph
                    handles.append(Line2D([],[],linestyle="-" if "selected_sail_line" in renderers else "",
                                     marker="o",color=_color(g.fill_color,{}),linewidth=2.5,markersize=5,label="Selected sail line"))
        if handles:
            cols=max(1,ceil(len(handles)/15))
            fig.legend(handles=handles,loc="center right",bbox_to_anchor=(.995,.5),ncols=cols,fontsize=8,
                       title="Survey geometry" if map_aspect else "PointCode" if codes else None,title_fontsize=8,frameon=False)
            right=.79 if map_aspect else max(.65,.86-.07*(cols-1))
        else:right=.97
        fig.subplots_adjust(left=.11,right=right,top=.89,bottom=.10,hspace=.93 if len(plots)>2 else .65 if len(plots)>1 else .40)
        result=BytesIO();fig.savefig(result,format="png",facecolor="white");result.seek(0);fig.clear()
        return result


def render_pdf(meta,sections):
    from pathlib import Path
    from reportlab.lib.pagesizes import A4,landscape
    from reportlab.pdfgen import canvas
    from reportlab.lib.colors import HexColor, white
    from reportlab.lib.utils import ImageReader
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.platypus import Paragraph, Table, TableStyle
    from reportlab.pdfbase import pdfmetrics
    from reportlab.pdfbase.ttfonts import TTFont
    from matplotlib import get_data_path
    from reportlab.lib.enums import TA_LEFT
    # Fonts shipped with Matplotlib support the Δ, Unicode minus and other QC labels.
    fonts=Path(get_data_path())/"fonts/ttf"
    with LOCK:
        if "SWL-Report" not in pdfmetrics.getRegisteredFontNames():
            pdfmetrics.registerFont(TTFont("SWL-Report",str(fonts/"DejaVuSans.ttf")))
            pdfmetrics.registerFont(TTFont("SWL-ReportBold",str(fonts/"DejaVuSans-Bold.ttf")))
    normal,bold="SWL-Report","SWL-ReportBold"
    W,H=landscape(A4); M=33; usable=W-2*M
    ink=HexColor("#20374e");muted=HexColor("#526579");blue=HexColor("#245c86");border=HexColor("#d7e1e9");stripe=HexColor("#f1f5f8")
    out=BytesIO(); c=canvas.Canvas(out,pagesize=(W,H),pageCompression=1)
    c.setTitle("Source Line QC Report - "+meta["project"]);c.setAuthor("SeisWebLog")
    styles={}
    def style(size=9,font=normal,color=ink):
        key=(size,font,str(color))
        if key not in styles:styles[key]=ParagraphStyle("swl",fontName=font,fontSize=size,leading=size*1.36,textColor=color,
                                                       spaceAfter=0,alignment=TA_LEFT)
        return styles[key]
    def para(value,x,y,width=usable,size=9,font=normal,color=ink):
        p=Paragraph(escape(fmt(value)).replace("\n","<br/>"),style(size,font,color))
        _,h=p.wrap(width,H);p.drawOn(c,x,y-h);return y-h
    def para_h(value,width=usable,size=9):
        p=Paragraph(escape(fmt(value)).replace("\n","<br/>"),style(size))
        return p.wrap(width,H)[1]
    def logo(x,y,w=100,h=30):
        if meta.get("logo"):
            im=ImageReader(str(meta["logo"]));iw,ih=im.getSize();scale=min(w/iw,h/ih)
            c.drawImage(im,x+w-iw*scale,y+(h-ih*scale)/2,width=iw*scale,height=ih*scale,mask="auto")
        else:para("TGS logo unavailable",x,y+h,w,8,color=muted)
    # Determine exact pages first. Line-record appendices are paginated with
    # every record printed; ST comparison prints the per-field summary.
    content=[]; toc=[]
    for i,s in enumerate(sections):
        headers=list(s.headers);rows=list(s.rows);colors=list(s.row_colors);ci=s.code_index
        if s.pdf_summary is not None:headers,rows=s.pdf_summary;colors=[];ci=None
        if s.pdf_columns:
            ci=s.pdf_columns.index(ci) if ci in s.pdf_columns else None
            headers=[headers[k] for k in s.pdf_columns];rows=[[r[k] for k in s.pdf_columns] for r in rows]
        if headers:
            count=24 if s.pdf_columns else max(5,min(22,int((345-para_h(s.note,usable,8))/17)))
            chunks=[(offset,rows[offset:offset+count]) for offset in range(0,len(rows),count)] or [(0,[])]
        else:chunks=[(0,[])]
        start=len(content)
        for k,(offset,chunk) in enumerate(chunks):
            content.append((i,s,headers,chunk,colors[offset:offset+len(chunk)],ci,k+1,len(chunks)))
        toc.append((i,s.sail,s.title,start))
    # 20 contents entries per page, each links to the first page of that section.
    toc_pages=max(1,ceil(len(toc)/20)); total=1+toc_pages+len(content)
    pnum=0
    def page_start(heading,sub="",sail=""):
        nonlocal pnum
        pnum+=1
        c.setFillColor(HexColor("#173a59"));c.rect(0,H-43,W,43,fill=1,stroke=0)
        c.setFillColor(white);c.setFont(bold,12);c.drawString(M,H-27,"SeisWebLog  /  SOURCE LINE QC REPORT")
        c.setFillColor(white);c.rect(W-M-37,H-38,37,33,fill=1,stroke=0);logo(W-M-35,H-36,31,29)
        y=H-66;y=para(heading,M,y,usable,size=16,font=bold,color=blue)
        if sub:y=para(sub,M,y-7,usable,size=10,color=muted)
        c.setStrokeColor(border);c.line(M,39,W-M,39);c.setFont(normal,8);c.setFillColor(muted)
        page_number=f"Page {pnum} of {total}"
        page_width=pdfmetrics.stringWidth(page_number,normal,8)
        # Two unobstructed footer lines. Fit full project/sail strings in the
        # available width rather than truncating long names.
        max_width=usable-page_width-24
        def footer_line(value,baseline,font=normal):
            text=str(value)
            size=min(8.2,8.2*max_width/max(1,pdfmetrics.stringWidth(text,font,8.2)))
            c.setFont(font,size);c.drawString(M,baseline,text)
        footer_line("Project: "+str(meta["project"]),25)
        footer_line(report_sail_label(meta,sail),13,bold)
        c.setFont(normal,8);c.drawRightString(W-M,19,page_number)
        return y-13
    # Branded cover with all selected line IDs in contents.
    y=page_start("Seismic acquisition quality control")
    c.setFillColor(blue);c.rect(M,H-179,6,92,fill=1,stroke=0)
    logo(W-M-70,H-171,65,76)
    y=para("SOURCE LINE QC REPORT",M+17,H-101,usable-100,27,bold,ink)
    y=para(meta["project"],M+17,y-13,usable-100,20,bold,blue)-30
    details=[("Client",meta["client"]),("Contractor",meta["contractor"]),("Location",meta["location"]),("Coordinate system",meta["epsg"]),
             ("Prepared by",meta["prepared_by"]),("Generated",meta["created"]),
             ("Selected sail lines",len(meta["lines"])),("Source lines",len({r["Line"] for r in meta["lines"]})),
             ("Vessels",", ".join(sorted({str(r["Vessel"]) for r in meta["lines"]}))),
             ("MSL depth correction","Requested" if meta["tide"] else "Disabled")]
    for i,(key,value) in enumerate(details):
        x=M+(i%2)*(usable/2+5)
        if i%2==0:rowy=y
        yy=para(key,x,rowy,usable/2-15,8,bold,muted)
        yy=para(value or "Not available",x,yy-2,usable/2-15,10,normal,ink)
        if i%2==0:bottom=yy
        else:y=min(bottom,yy)-12
    selected=", ".join(str(r["SailLine"]) for r in meta["lines"][:12])
    if len(meta["lines"])>12:selected+=f" (+ {len(meta['lines'])-12} more; see Contents)"
    para("Selected sail lines: "+selected,M,y-7,usable,9,color=muted)
    c.showPage()
    for t in range(toc_pages):
        y=page_start("Contents",f"Selected sail lines: {len(meta['lines'])}")
        for i,sail,title,start in toc[t*20:(t+1)*20]:
            text=f"{sail}  |  {title}";num=str(2+toc_pages+start)
            y1=para(text,M,y,usable-55,9)
            c.setFillColor(blue);c.setFont(bold,9);c.drawRightString(W-M,y-10,num)
            c.linkRect("",f"section-{i}",(M,y1-3,W-M,y+2),relative=0,thickness=0)
            c.setStrokeColor(border);c.line(M,y1-3,W-M,y1-3)
            y=y1-7
        c.showPage()
    def table_widths(headers,rows):
        if not headers:return []
        if headers==["Field","Number of differences","Status"]:
            return [usable*.50,usable*.30,usable*.20]
        # Allocate space by actual text width. Prevent a long header or note
        # from monopolizing the table; timestamp/measurement gets more room.
        weights=[]
        for k,h in enumerate(headers):
            longest=max([len(str(h)),*[len(str(r[k])) for r in rows]],default=5)
            weights.append(max(6,min(32,longest)))
        return [usable*w/sum(weights) for w in weights]
    for index,s,headers,rows,colors,ci,part,num_parts in content:
        sub=f"Sail line {s.sail}"+(f" | table {part} of {num_parts}" if num_parts>1 else "")
        y=page_start(s.title,sub,sail=s.sail)
        if part==1:
            c.bookmarkPage(f"section-{index}")
            c.addOutlineEntry(f"{s.sail} | {s.title}",f"section-{index}")
        if part==1 or not headers:y=para(s.note,M,y,usable,8,color=muted)-10
        else:y=para("Continued from the previous page.",M,y,usable,8,color=muted)-10
        if s.item:
            try:
                image=ImageReader(plot_png(s.item,s.map_aspect));iw,ih=image.getSize()
                scale=min(usable/iw,(y-54)/ih)
                c.drawImage(image,M+(usable-iw*scale)/2,y-ih*scale,width=iw*scale,height=ih*scale,mask="auto")
            except Exception:
                LOG.exception("Source PDF plot rendering failed: %s",s.title)
                para("Unable to render this static plot. Use the interactive HTML version for inspection.",M,y,usable,10,color=muted)
        if headers:
            widths=table_widths(headers,rows)
            # Compact line-info headers and word wrapping for table labels.
            font_size=7.8 if s.pdf_columns else 8.5
            texts=[[Paragraph(escape(str(h)),style(font_size,bold,white)) for h in headers]]
            status_index=headers.index("Status") if "Status" in headers else None
            highlights=[]
            for i,row in enumerate(rows):
                status=row[status_index] if status_index is not None else None
                cells=[]
                for k,v in enumerate(row):
                    qc=status in ("PASS","FAIL") and headers[k] in ("Status","Number of differences")
                    if qc:
                        fg=HexColor("#166534" if status=="PASS" else "#991b1b")
                        bg=HexColor("#dcfce7" if status=="PASS" else "#fee2e2")
                        highlights.append(("BACKGROUND",(k,i+1),(k,i+1),bg))
                    else:
                        fg=HexColor(colors[i]) if k==ci and i<len(colors) else ink
                    cells.append(Paragraph(escape(fmt(v)),style(font_size,bold if qc or k==ci else normal,fg)))
                texts.append(cells)
            table=Table(texts,colWidths=widths,repeatRows=1,hAlign="LEFT")
            table.setStyle(TableStyle([("BACKGROUND",(0,0),(-1,0),blue),("VALIGN",(0,0),(-1,-1),"MIDDLE"),
                ("ROWBACKGROUNDS",(0,1),(-1,-1),[white,stripe]),("LINEBELOW",(0,0),(-1,0),.5,border),
                ("BOTTOMPADDING",(0,0),(-1,-1),2),("TOPPADDING",(0,0),(-1,-1),2),
                ("LEFTPADDING",(0,0),(-1,-1),3),("RIGHTPADDING",(0,0),(-1,-1),3)]+highlights))
            tw,th=table.wrap(usable,y-50)
            # Each page has a bounded record count. Scale only if unusually long data wraps.
            scale=min(1,(y-51)/th)
            c.saveState();c.translate(M,y-th*scale);c.scale(scale,scale);table.drawOn(c,0,0);c.restoreState()
        c.showPage()
    c.save();assert pnum==total
    return out.getvalue()
