"""Forward Dubins connections in a projected east/north plane."""
from math import atan2, asin, acos, cos, sin, pi, tau, hypot, sqrt, ceil


def heading(p,q):
    return atan2(q[1]-p[1],q[0]-p[0])


def sweep(angle):
    a=angle%tau
    return 0.0 if min(a,tau-a)<1e-10 else a


def candidates(p,h,q,g,r):
    # Work relative to the departure point in units of the turning radius.
    x,y=(q[0]-p[0])/r,(q[1]-p[1])/r
    for s in (1,-1):
        ax,ay=-s*sin(h),s*cos(h)
        for t in (s,-s):
            dx,dy=x-t*sin(g)-ax,y+t*cos(g)-ay
            d=hypot(dx,dy)
            phi=atan2(dy,dx)
            if d<1e-10 and s==t:
                yield ((s,sweep(s*(g-h))),)
                continue
            # The common forward tangent joins two turn circles.
            if d+1e-12>=abs(t-s):
                tangent=phi-asin(max(-1,min(1,(t-s)/d)))
                yield ((s,sweep(s*(tangent-h))),
                       (0,sqrt(max(0,d*d-(t-s)**2))),
                       (t,sweep(t*(g-tangent))))
            if s==t and d<=4+1e-12:
                # Middle circle touches both outer circles at centre distance 2R.
                a=phi+s*acos(min(1,d/4))
                b=atan2(dy-2*sin(a),dx-2*cos(a))
                u=a+s*pi/2
                v=b-s*pi/2
                yield ((s,sweep(s*(u-h))),(-s,sweep(-s*(v-u))),(s,sweep(s*(g-v))))


def connect_turn(p,h,q,g,r,turn_speed,transit_speed,style):
    options=[]
    for parts in candidates(p,h,q,g,r):
        curved=sum(a for s,a in parts if s)*r
        straight=sum(a for s,a in parts if not s)*r
        drop=len(parts)==3 and parts[1][0]!=0 and parts[1][1]>=pi-1e-10 and min(parts[0][1],parts[2][1])>1e-9 and max(parts[0][1],parts[2][1])<=pi
        if len(parts)==3 and parts[1][0] and not drop:
            continue
        if style=='tangent' and drop:
            continue
        seconds=curved/turn_speed+straight/transit_speed
        options.append((style=='drop' and not drop,seconds,curved,straight,parts,drop))
    fallback,seconds,arc,straight,parts,drop=min(options)
    code=''.join({1:'L',-1:'R',0:'S'}[s] for s,a in parts if a>1e-10)
    return dict(arc=arc,straight=straight,seconds=seconds,parts=parts,code=code or 'Join',
                pattern='Teardrop' if drop else 'Tangent',fallback=fallback)


def sample(p,h,r,parts):
    x,y=p
    segments=[]
    for sign,amount in parts:
        if amount==0:continue
        points=[[x,y]]
        if sign:
            cx,cy=x-sign*r*sin(h),y+sign*r*cos(h)
            n=max(1,ceil(amount/(pi/36)))
            for i in range(1,n+1):
                angle=h+sign*amount*i/n
                x,y=cx+sign*r*sin(angle),cy-sign*r*cos(angle)
                points.append([x,y])
            h+=sign*amount
        else:
            x+=amount*r*cos(h)
            y+=amount*r*sin(h)
            points.append([x,y])
        segments.append(['turn' if sign else 'transit',points])
    return segments,[x,y],h
