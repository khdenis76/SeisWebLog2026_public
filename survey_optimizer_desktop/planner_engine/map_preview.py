"""Read-only pre-calculation map previews, independent of the route solver."""
from contextlib import closing
from collections import defaultdict
import math
from .engine import connect

def _xy(x, y, *, actual=False):
    try:
        p = [float(x), float(y)]
    except (ValueError, TypeError, OverflowError):
        return None
    if not all(map(math.isfinite, p)) or not any(p):
        return None
    # DSR primary fixes with either coordinate zero are not reliable map fixes.
    if actual and not all(p):
        return None
    return p

def _text(value):
    return str(value or '').strip()

def _layout(layout):
    try:
        tier, index = map(int, layout.split('/'))
    except (ValueError, AttributeError):
        raise ValueError('Choose a valid preplot tier and point index.')
    return tier, index

def receiver_preview(path, layout):
    """Show every unique preplot point in this layout, plus matched DSR status.

    A point's status follows the existing route filter (Line, Station only;
    non-empty deployment/recovery timestamp, with recovery taking precedence).
    Conflicting DSR statuses are deliberately marked ambiguous. DSR coordinates
    are for display only; the planner still calculates using RPPreplot.
    """
    tier, index = _layout(layout)
    warnings = []
    points = {}
    invalid = 0
    with closing(connect(path)) as db:
        for l, s, e, n in db.execute(
            'SELECT Line,Point,X,Y FROM RPPreplot WHERE Tier=? AND PointIndex=? ORDER BY Line,Point',
            (tier, index),
        ):
            p = _xy(e, n)
            if l is None or s is None or p is None:
                invalid += 1
                continue
            key = int(l), int(s)
            if key in points:
                raise ValueError(f'Duplicate preplot station {key}. Check the layout.')
            points[key] = p
        if invalid:
            warnings.append(f'{invalid} preplot records with incomplete coordinates were omitted.')
        if not points:
            return dict(points=[], counts={}, warnings=warnings+['No valid receiver preplots in this layout.'])
        # Match exactly the current planning filter. In older installations some
        # optional DSR fix/metadata fields may not exist; use preplot fallback.
        columns = {r[1].casefold() for r in db.execute('PRAGMA table_info(DSR)')}
        required = ('Line', 'Station', 'TimeStamp', 'TimeStamp1')
        available = all(k.casefold() in columns for k in required)
        records = defaultdict(list)
        if available:
            optional = ('PrimaryEasting','PrimaryNorthing','PrimaryEasting1','PrimaryNorthing1','Node','ROV','ROV1')
            projection = ','.join('"' + k + '"' if k.casefold() in columns else 'NULL' for k in required+optional)
            for l,s,dep,rec,de,dn,re,rn,node,rov,rov1 in db.execute('SELECT '+projection+' FROM DSR'):
                if l is None or s is None:
                    continue
                try:
                    key = int(l), int(s)
                except (ValueError, TypeError, OverflowError):
                    continue
                if key not in points:
                    continue
                dep,rec = _text(dep),_text(rec)
                state = (bool(dep),bool(rec))
                pos = _xy(re,rn,actual=True) if rec else _xy(de,dn,actual=True) if dep else None
                records[key].append((state,pos,_text(node),rec or dep,_text(rov1 if rec else rov)))
        else:
            warnings.append('DSR table or timestamp columns are unavailable; node status is unknown.')
    # Compact positional rows reduce transfer cost for large receiver layouts.
    # [line, station, preplotE, preplotN, state, mapE, mapN, node, timestamp, rov, coordinate_source]
    rows = []
    counts = dict(pending=0,deployed=0,recovered=0,unknown=0,fallback=0)
    for key, p in points.items():
        samples = records.get(key, ())
        status = 'pending' if available else 'unknown'
        pos, node, stamp, rov, origin = p, '', '', '', 'Preplot'
        if samples:
            states = {s[0] for s in samples}
            if len(states) != 1:
                status = 'unknown'
            else:
                dep,rec = next(iter(states))
                status = 'recovered' if rec else 'deployed' if dep else 'pending'
                # Identical duplicates can share an actual fix. Disagreeing fixes
                # cannot be uniquely assigned, so show the preplot instead.
                known = {tuple(r[1]) for r in samples if r[1] is not None}
                if status != 'pending':
                    if len(known)==1 and all(r[1] is not None for r in samples):
                        pos,origin = list(next(iter(known))), 'DSR primary'
                    else:
                        counts['fallback'] += 1
                    for i, default in [(2,''),(3,''),(4,'')]:
                        vals = {r[i] for r in samples}
                        value = next(iter(vals)) if len(vals)==1 else default
                        if i==2: node=value
                        if i==3: stamp=value
                        if i==4: rov=value
        counts[status] += 1
        rows.append([*key,*p,status,*pos,node,stamp,rov,origin])
    if available and counts['unknown']:
        warnings.append(f"{counts['unknown']} stations have conflicting DSR statuses; shown as unknown. The existing DSR filter rejects conflicting statuses.")
    if counts['fallback']:
        warnings.append(f"{counts['fallback']} completed stations have missing/zero or conflicting actual fixes; shown at preplot coordinates.")
    return dict(points=rows,counts=counts,warnings=warnings)

def source_preview(path, layout):
    """Fast overview: one first-to-last SP segment per line, not millions of SPs."""
    tier,index = _layout(layout)
    with closing(connect(path)) as db:
        rows=db.execute('''
            WITH ends AS (
                SELECT Line, MIN(Point) AS first, MAX(Point) AS last
                FROM SPPreplot WHERE Tier=? AND PointIndex=? GROUP BY Line
            )
            SELECT e.Line,a.X,a.Y,b.X,b.Y FROM ends e
            JOIN SPPreplot a ON a.Tier=? AND a.PointIndex=? AND a.Line=e.Line AND a.Point=e.first
            JOIN SPPreplot b ON b.Tier=? AND b.PointIndex=? AND b.Line=e.Line AND b.Point=e.last
            ORDER BY e.Line
        ''',(tier,index,tier,index,tier,index))
        lines = []
        for line, x1,y1,x2,y2 in rows:
            p,q = _xy(x1,y1),_xy(x2,y2)
            if line is not None and p is not None and q is not None:
                lines.append([int(line),*p,*q])
    return dict(lines=lines,warnings=[] if lines else ['No valid source preplot lines in this layout.'])
