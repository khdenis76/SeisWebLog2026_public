"""Authenticated selected-SPS reports for the active project."""
import json
import logging
import re
from contextlib import closing
from io import BytesIO
from tempfile import SpooledTemporaryFile
from zipfile import ZipFile, ZIP_DEFLATED
from datetime import datetime, timezone

from django.contrib.auth.decorators import login_required
from django.http import FileResponse, JsonResponse
from django.views.decorators.http import require_POST
from core.models import UserSettings
from utils.decorators import log_action

from .line_qc_report import ReportError, collect_reports

LOG=logging.getLogger(__name__)

@login_required
@require_POST
@log_action("generate source line QC report", object_type="SOU_REPORT")
def generate_report(request):
    def fail(message,status):
        res=JsonResponse({"ok":False,"error":message},status=status)
        res["Cache-Control"]="private, no-store"
        return res
    user_settings,_=UserSettings.objects.get_or_create(user=request.user)
    project=user_settings.active_project
    if not project or not project.can_view(request.user):
        return fail("No active project or permission denied.",403)
    try:
        payload=json.loads(request.body)
        ids=payload["ids"]
        if not isinstance(ids,list) or any(type(i) is not int or not 0<i<=2**63-1 for i in ids):
            raise ValueError()
        ids=list(dict.fromkeys(ids))
        if not ids:
            return fail("Select at least one SPS row.",400)
        if len(ids)>50:
            return fail("Select up to 50 sail lines per batch. Generate further reports in another batch.",400)
        if payload.get("project_id")!=project.pk:
            return fail("The active project changed. Reload the Source QC page before generating the report.",409)
        form=payload.get("format")
        if form not in ("html","pdf"):
            raise ValueError()
        dark=form=="html" and payload.get("theme")=="dark"
        tide=payload.get("apply_tide",True) is True
    except (ValueError,TypeError,KeyError,AttributeError):
        return fail("Invalid report options.",400)
    try:
        if form=="pdf":
            from .line_qc_report_pdf import render_pdf
            def render(meta, sections):
                return render_pdf(meta,sections)
            mime="application/pdf"
        else:
            from .line_qc_report_html import render_html
            def render(meta, sections):
                return render_html(meta,sections,dark=dark)
            mime="text/html; charset=utf-8"
        timestamp=datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        def report_filename(meta):
            stem=re.sub(r"[^A-Za-z0-9_.-]+","_",str(meta["lines"][0]["SailLine"]))[:100]
            return f"Source_QC_{stem}_{timestamp}.{form}"
        with closing(collect_reports(project,ids,request.user.get_full_name() or request.user.get_username(),
                                     dark=dark,tide=tide)) as reports:
            if len(ids)==1:
                meta,sections=next(reports)
                content=render(meta,sections)
                filename=report_filename(meta)
                # Resume iterator to run its final database-consistency check.
                if next(reports,None) is not None:
                    raise ReportError("Unexpected additional sail-line report.")
                result=FileResponse(BytesIO(content),as_attachment=True,filename=filename,content_type=mime)
            else:
                # Spill large archives to a temporary file, not a permanent project folder.
                archive=SpooledTemporaryFile(max_size=16*1024*1024,mode="w+b")
                try:
                    with ZipFile(archive,"w",compression=ZIP_DEFLATED,compresslevel=4) as z:
                        names=set()
                        count=0
                        for meta,sections in reports:
                            filename=report_filename(meta)
                            if filename.casefold() in names:
                                filename=f"{filename[:-len(form)-1]}_ID{meta['lines'][0]['ID']}.{form}"
                            if filename.casefold() in names:
                                raise ReportError("Duplicate report filename.")
                            names.add(filename.casefold())
                            z.writestr(filename,render(meta,sections))
                            count+=1
                            del sections
                        if count!=len(ids):
                            raise ReportError("Not all selected sail-line reports could be generated.")
                    archive.seek(0)
                    filename=f"Source_QC_{count}_SailLines_{form.upper()}_{timestamp}.zip"
                    result=FileResponse(archive,as_attachment=True,filename=filename,content_type="application/zip")
                except BaseException:
                    archive.close()
                    raise
        result["Cache-Control"]="private, no-store"
        result["X-Content-Type-Options"]="nosniff"
        return result
    except ReportError as exc:
        return fail(str(exc),409)
    except ImportError:
        LOG.exception("Source report dependency unavailable")
        return fail("Report dependency missing. Ensure Bokeh, Matplotlib and ReportLab are installed in myenv.",500)
    except Exception:
        LOG.exception("Source line report failed")
        return fail("Unable to generate the report. See the Django console/log for details.",500)
