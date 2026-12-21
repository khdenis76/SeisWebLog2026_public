from pathlib import Path
import shutil
root=Path(__file__).resolve().parent
patches=[
('mysite/settings.py','INSTALLED_APPS = [',"\n    'obn_optimizer',","'obn_optimizer'"),
('mysite/urls.py','urlpatterns = [',"\n    path('project/optimizer/', include('obn_optimizer.urls')),","obn_optimizer.urls"),
('core/templates/_sidebar.html',"{% url 'rov_main_view' %}",'''
      <li class="nav-item"><a class="nav-link" href="{% url 'obn_optimizer:planner' %}"><i class="fa-solid fa-route"></i>OBN Optimizer</a></li>''','obn_optimizer:planner')]
changes=[]
for name,anchor,addition,marker in patches:
    file=root/name
    text=file.read_bytes().decode('utf8')
    if marker in text:continue
    if text.count(anchor)!=1:raise SystemExit('Manual integration needed for '+name+' (see README)')
    end=text.index(anchor)+len(anchor)
    if name.endswith('html'):end=text.index('</li>',end)+5
    changes.append((file,(text[:end]+addition+text[end:]).encode()))
for file,new in changes:
    backup=Path(str(file)+'.before_obn')
    if not backup.exists():shutil.copy2(file,backup)
    file.write_bytes(new)
    print('Updated',file)
print('Done. Restart SeisWebLog.')
