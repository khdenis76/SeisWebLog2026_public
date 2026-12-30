"""Transactional deletion of selected preplot stations, with scoped geometry refresh."""
import math
import sqlite3
from contextlib import closing
from pathlib import Path

class StationConflict(ValueError):
    pass

def positive(value, name):
    if isinstance(value,bool) or not str(value).isdigit() or int(value)<=0:
        raise ValueError(f"Invalid {name}.")
    return int(value)

def diameter(points):
    """Farthest XY pair by convex hull and rotating calipers."""
    pts=sorted(set(points))
    if not pts: return (None,None,0.0)
    if len(pts)==1: return (pts[0],pts[0],0.0)
    def cross(o,a,b): return (a[0]-o[0])*(b[1]-o[1])-(a[1]-o[1])*(b[0]-o[0])
    def dist2(a,b): return (a[0]-b[0])**2+(a[1]-b[1])**2
    lower=[]; upper=[]
    for p in pts:
        while len(lower)>=2 and cross(lower[-2],lower[-1],p)<=0: lower.pop()
        lower.append(p)
    for p in reversed(pts):
        while len(upper)>=2 and cross(upper[-2],upper[-1],p)<=0: upper.pop()
        upper.append(p)
    h=lower[:-1]+upper[:-1]; n=len(h)
    if n==2: return h[0],h[1],math.sqrt(dist2(*h))
    j=1; best=(-1,None,None)
    for i in range(n):
        ni=(i+1)%n
        while abs(cross(h[i],h[ni],h[(j+1)%n]))>abs(cross(h[i],h[ni],h[j])):
            j=(j+1)%n
        for a,b in ((i,j),(ni,j),(i,(j+1)%n),(ni,(j+1)%n)):
            d=dist2(h[a],h[b])
            if d>best[0]: best=(d,h[a],h[b])
    return best[1],best[2],math.sqrt(best[0])

def valid_xy(row):
    try:
        xy=(float(row["X"]),float(row["Y"]))
        return xy if all(map(math.isfinite,xy)) else None
    except (TypeError,ValueError,OverflowError):
        return None

def delete_stations(db_path, kind, line_id, point_ids):
    """Only delete existing selected IDs from exactly one preplot line.

    A foreign-key cascade or trigger which would change additional records is
    rejected and rolled back. Parent line records (including zero-point lines)
    are retained. Both nominal and real geometry are updated atomically.
    """
    line_id=positive(line_id,"line ID")
    if not isinstance(point_ids,list) or not point_ids:
        raise ValueError("Select at least one station.")
    ids=sorted(set(positive(v,"station ID") for v in point_ids))
    if kind not in ("R","S"): raise ValueError("Invalid station type.")
    point_table,line_table=("RPPreplot","RLPreplot") if kind=="R" else ("SPPreplot","SLPreplot")
    path=Path(db_path)
    if not path.is_file(): raise ValueError("Active project database not found.")
    with closing(sqlite3.connect(str(path),timeout=30)) as conn:
        conn.row_factory=sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("BEGIN IMMEDIATE")
        try:
            # Fail closed instead of guessing an unfamiliar schema.
            required={"ID","Line","Tier","Points","FirstPoint","LastPoint","StartX","StartY","EndX","EndY","LineLength","LineBearing",
                      "MinPoint","MaxPoint","RealStartX","RealStartY","RealEndX","RealEndY","RealLineLength"}
            columns={r[1] for r in conn.execute(f"PRAGMA table_info({line_table})")}
            if not required.issubset(columns): raise ValueError("Unsupported preplot line schema; no stations deleted.")
            line=conn.execute(f"SELECT ID FROM {line_table} WHERE ID=?",(line_id,)).fetchone()
            if not line: raise StationConflict("The selected line no longer exists. Reload the station list.")
            for offset in range(0,len(ids),400):
                batch=ids[offset:offset+400]
                ph=",".join("?" for _ in batch)
                found=conn.execute(f"SELECT COUNT(*) FROM {point_table} WHERE Line_FK=? AND ID IN ({ph})",(line_id,*batch)).fetchone()[0]
                if found!=len(batch): raise StationConflict("The station selection is stale or belongs to another line. Reload the list.")
            for offset in range(0,len(ids),400):
                batch=ids[offset:offset+400]; ph=",".join("?" for _ in batch)
                before=conn.total_changes
                cur=conn.execute(f"DELETE FROM {point_table} WHERE Line_FK=? AND ID IN ({ph})",(line_id,*batch))
                if cur.rowcount!=len(batch) or conn.total_changes-before!=len(batch):
                    raise StationConflict("Deletion would affect linked records or trigger additional changes. No stations were deleted.")
            rows=[dict(r) for r in conn.execute(f"SELECT * FROM {point_table} WHERE Line_FK=? ORDER BY Point,PointIndex,ID",(line_id,))]
            values={"Points":len(rows),"FirstPoint":None,"LastPoint":None,"StartX":None,"StartY":None,
                    "EndX":None,"EndY":None,"LineLength":0.0,"LineBearing":0.0,
                    "MinPoint":None,"MaxPoint":None,"RealStartX":None,"RealStartY":None,
                    "RealEndX":None,"RealEndY":None,"RealLineLength":0.0}
            if "UPoints" in columns: values["UPoints"]=len({r["Point"] for r in rows if r["Point"] is not None})
            if rows:
                first,last=rows[0]["Point"],rows[-1]["Point"]
                values.update(FirstPoint=first,LastPoint=last,MinPoint=first,MaxPoint=last)
                a,b=valid_xy(rows[0]),valid_xy(rows[-1])
                if a and b:
                    dx,dy=b[0]-a[0],b[1]-a[1]
                    values.update(StartX=a[0],StartY=a[1],EndX=b[0],EndY=b[1],
                                  LineLength=math.hypot(dx,dy),LineBearing=(math.degrees(math.atan2(dx,dy))+360)%360)
                xy_order={}
                for i,r in enumerate(rows):
                    xy=valid_xy(r)
                    if xy is not None: xy_order.setdefault(xy,i)
                p,q,length=diameter(xy_order)
                if p is not None and q is not None and xy_order[p]>xy_order[q]: p,q=q,p
                if p and q:
                    values.update(RealStartX=p[0],RealStartY=p[1],RealEndX=q[0],RealEndY=q[1],RealLineLength=length)
            before=conn.total_changes
            assignments=",".join(f"{k}=?" for k in values)
            cur=conn.execute(f"UPDATE {line_table} SET {assignments} WHERE ID=?",(*values.values(),line_id))
            if cur.rowcount!=1 or conn.total_changes-before!=1:
                raise StationConflict("Updating line geometry would affect other records. No stations were deleted.")
            updated=dict(conn.execute(f"SELECT ID,Line,Tier,Points,FirstPoint,LastPoint,LineLength FROM {line_table} WHERE ID=?",(line_id,)).fetchone())
            conn.commit()
            return {"deleted":len(ids),"deleted_ids":ids,"line_id":line_id,"line_row":updated,"points":rows}
        except sqlite3.IntegrityError as exc:
            conn.rollback()
            raise StationConflict("Selected stations are referenced by other records or violate database constraints. No stations were deleted.") from exc
        except Exception:
            conn.rollback()
            raise
