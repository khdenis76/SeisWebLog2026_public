"""Read-only project vector layers and import of standard GIS files."""
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
import json
import re
import numpy as np
from .core import _ro
from .map_data import Layer,arr,segments

@dataclass
class VectorLayer:
    key: str
    name: str
    path: str
    crs: str
    items: list
    visible: bool=True
    count: int=0

def target_crs(value):
    from pyproj import CRS
    crs=CRS.from_user_input(str(value).strip())
    if not crs.is_projected or len(crs.axis_info)<2 or any(abs(a.unit_conversion_factor-1)>1e-9 for a in crs.axis_info[:2]):
        raise ValueError('Use a projected metre-based project CRS (EPSG).')
    return crs

def project_definitions(path):
    """Existing project shapes and attached GeoPackages; no schema changes."""
    defs=[];crs=''
    with closing(_ro(path)) as db:
        import sqlite3
        db.row_factory=sqlite3.Row
        tables={r[0].lower() for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'project_main' in tables:
            row=db.execute('SELECT * FROM project_main LIMIT 1').fetchone()
            if row:crs=str(dict(row).get('epsg') or '').strip()
        if 'project_shapes' in tables:
            for r in db.execute('SELECT * FROM project_shapes'):
                q={k.lower():v for k,v in dict(r).items()}
                if q.get('fullname'):
                    defs.append(dict(path=q['fullname'],name=q.get('filename'),color=q.get('linecolor'),width=q.get('linewidth'),
                            fill=q.get('fillcolor') if q.get('isfilled') else None,style=q.get('linestyle'),visible=True))
        if {'project_geopackages','project_geopackage_layers'}<=tables:
            for r in db.execute('SELECT l.*, g.full_name FROM project_geopackage_layers l JOIN project_geopackages g ON g.id=l.geopackage_id WHERE g.is_active=1 ORDER BY l.layer_order,l.id'):
                q=dict(r)
                defs.append(dict(path=q['full_name'],layer=q['layer_name'],name=q.get('display_name') or q['layer_name'],
                                 source=q.get('source_crs'),color=q.get('line_color'),width=q.get('line_width'),style=q.get('line_style'),
                                 fill=q.get('fill_color') if q.get('is_filled') else None,
                                 opacity=q.get('fill_opacity'),size=q.get('point_size'),visible=bool(q.get('is_visible',True))))
    return crs,defs

def _datasets(path):
    """Yield layer name, CRS text, geometry iterator. Prefer installed GDAL,
    fall back to Fiona already in SeisWebLog requirements."""
    try:
        from osgeo import ogr
    except ImportError:
        try:import fiona
        except ImportError as exc:raise ValueError('GIS layers need GDAL/OGR or Fiona (already in SeisWebLog requirements).') from exc
        for name in fiona.listlayers(str(path)):
            with fiona.open(str(path),layer=name) as layer:
                yield name,layer.crs_wkt or (str(layer.crs) if layer.crs else ''),(feature.geometry.__geo_interface__ for feature in layer if feature.geometry)
    else:
        ds=ogr.Open(str(path),0)
        if ds is None:raise ValueError('GDAL could not open this vector dataset.')
        try:
            for i in range(ds.GetLayerCount()):
                layer=ds.GetLayerByIndex(i);sr=layer.GetSpatialRef()
                def geometries():
                    layer.ResetReading()
                    for f in layer:
                        g=f.GetGeometryRef()
                        if g and not g.IsEmpty():yield json.loads(g.ExportToJson())
                yield layer.GetName(),sr.ExportToWkt() if sr else '',geometries()
        finally:ds=None

def _color(x,default):
    return str(x) if re.fullmatch(r'#[0-9A-Fa-f]{6}',str(x or '')) else default

def _number(x,default,lo,hi):
    try:return max(lo,min(hi,float(x)))
    except (TypeError,ValueError):return default

def load_vector(path,epsg,*,source=None,layer=None,name=None,color=None,width=None,fill=None,style=None,opacity=None,size=None,visible=True):
    from pyproj import CRS,Transformer
    path=Path(path).expanduser()
    if path.suffix.lower() in ('.gmp','.gmw'):
        raise ValueError('Native Global Mapper packages/workspaces (.gmp/.gmw) need Global Mapper. Export vector layers to GeoPackage (.gpkg), then import the GeoPackage.')
    if path.suffix.lower() not in ('.shp','.gpkg','.geojson','.json','.kml','.kmz'):
        raise ValueError('Choose a vector SHP, GPKG, GeoJSON or KML file.')
    if not path.is_file():raise ValueError(f'File not found: {path}')
    target=target_crs(epsg);out=[];found=False
    for lname,metadata,geometries in _datasets(path):
        if layer is not None and lname!=layer:continue
        found=True
        source_crs=source or metadata
        if not source_crs:raise ValueError(f'Unknown source CRS for {lname}; supply a source EPSG or correct the file projection.')
        src=CRS.from_user_input(source_crs)
        transform=Transformer.from_crs(src,target,always_xy=True)
        points=[];lines=[];polygons=[];count=0
        def transform_xy(coords):
            a=np.asarray(coords,dtype=float)
            if a.ndim!=2 or a.shape[1]<2:return np.empty((0,2))
            x,y=transform.transform(a[:,0],a[:,1],errcheck=True)
            val=np.column_stack((x,y))
            if not np.isfinite(val).all():raise ValueError('Invalid reprojected geometry.')
            return val
        def visit(g):
            kind=g['type'];c=g.get('coordinates')
            if kind=='Point':
                a=transform_xy([c])
                if len(a):points.append(a)
            elif kind=='MultiPoint':
                a=transform_xy(c)
                if len(a):points.append(a)
            elif kind=='LineString':
                a=transform_xy(c)
                if len(a)>1:lines.append(a)
            elif kind=='MultiLineString':
                for x in c:visit(dict(type='LineString',coordinates=x))
            elif kind=='Polygon':
                rings=[]
                for i,x in enumerate(c):
                    a=transform_xy(x)
                    if len(a)<3:
                        if i==0:return
                        continue
                    if not np.array_equal(a[0],a[-1]):a=np.vstack([a,a[0]])
                    # Normalize polygon winding, so fill holes render on both backends.
                    z=a-a[0]
                    area=np.sum(z[:-1,0]*z[1:,1]-z[1:,0]*z[:-1,1])
                    if (area>0)!=(i==0):a=a[::-1].copy()
                    rings.append(a)
                if rings:polygons.append(rings)
            elif kind=='MultiPolygon':
                for x in c:visit(dict(type='Polygon',coordinates=x))
            elif kind=='GeometryCollection':
                for x in g.get('geometries',[]):visit(x)
        for g in geometries:
            visit(g);count+=1
        key=f'gis:{path.resolve()}:{lname}'
        pen=_color(color,'#657b89');wide=_number(width,1.3,.2,10);dash='dash' in str(style).lower()
        items=[]
        if points:items.append(Layer(key,np.concatenate(points),size=_number(size,6,2,20),color=pen))
        if lines:items.append(Layer(key,segments(lines),kind='line',width=wide,dashed=dash,color=pen))
        if polygons:
            xy=segments([r for rings in polygons for r in rings])
            if fill:
                items.append(Layer(key,xy,kind='polygon',width=wide,dashed=dash,color=pen,
                                   fill=_color(fill,'#80a6a6'),fill_alpha=min(.75,_number(opacity,35,0,100)/100),rings=polygons))
            else:items.append(Layer(key,xy,kind='line',width=wide,dashed=dash,color=pen))
        if items:out.append(VectorLayer(key,name or (path.stem if path.suffix.lower()=='.shp' else f'{path.stem} / {lname}'),str(path.resolve()),src.to_string(),items,visible,count))
    if not found:raise ValueError(f'No vector layer {layer or ""} exists in {path.name}.')
    if not out:raise ValueError(f'No drawable vector geometry in {path.name}. Raster/tile layers are not loaded.')
    return out

def load_project_layers(path,override=None):
    crs,defs=project_definitions(path);crs=override or crs
    layers=[];warnings=[]
    if defs and not crs:return crs,layers,['Project EPSG missing. Set the projected EPSG in GIS Layers and reload.']
    for d in defs:
        try:
            d=dict(d);p=Path(d.pop('path'))
            if not p.is_absolute():p=Path(path).parent.parent/p
            layers.extend(load_vector(p,crs,**d))
        except Exception as exc:warnings.append(f'{d.get("name") or p.name}: {exc}')
    return crs,layers,warnings
