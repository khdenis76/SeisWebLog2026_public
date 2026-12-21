"""Plan vessel positions independently of alternating crossline source offsets."""
import math


def straight(points):
    n=len(points)
    x=math.fsum(p[0] for p in points)/n
    y=math.fsum(p[1] for p in points)/n
    xx=xy=yy=0.
    for a,b in points:
        u,v=a-x,b-y
        xx+=u*u
        xy+=u*v
        yy+=v*v
    angle=.5*math.atan2(2*xy,xx-yy)
    dx,dy=math.cos(angle),math.sin(angle)
    along=[(a-x)*dx+(b-y)*dy for a,b in points]
    if abs(along[-1]-along[0])<1e-6:
        raise ValueError('No clear straight heading. Select spline or check source point order.')
    if along[-1]<along[0]:
        along=[-d for d in along]
        dx,dy=-dx,-dy
    if any(b<a-1e-5 for a,b in zip(along,along[1:])):
        raise ValueError('Shot order reverses along the fitted line. Select spline or check the preplot.')
    return [[x+d*dx,y+d*dy] for d in along],(dx,dy),(dx,dy)


def spline(points,window):
    """Piecewise Hermite centreline with local least-squares endpoint tangents."""
    n=len(points)
    if n<5:
        return straight(points)
    width=min(window,n)
    step=max(2,width//2)
    count=max(1,round((n-1)/step))
    knots=[]
    for k in range(count+1):
        index=round(k*(n-1)/count)
        lo=max(0,min(n-width,index-width//2))
        mid=lo+(width-1)/2
        denom=width*(width*width-1)/12
        centre=[]
        tangent=[]
        for j in (0,1):
            mean=math.fsum(p[j] for p in points[lo:lo+width])/width
            slope=math.fsum((i-mid)*(points[i][j]-mean) for i in range(lo,lo+width))/denom
            centre.append(mean+(index-mid)*slope)
            tangent.append(slope)
        knots.append((index,centre,tangent))
    result=[]
    for (i,a,u),(j,b,v) in zip(knots,knots[1:]):
        for m in range(i,j):
            t=(m-i)/(j-i)
            result.append([a[k]+t*t*(3-2*t)*(b[k]-a[k])+
                           (j-i)*t*(1-t)*((1-t)*u[k]-t*v[k]) for k in (0,1)])
    result.append(knots[-1][1])
    return result,knots[0][2],knots[-1][2]


def geometry(points,mode,window):
    if mode=='straight':
        path,start,end=straight(points)
    elif mode=='spline':
        path,start,end=spline(points,window)
    else:
        raise ValueError('Choose straight or spline geometry.')
    if min(math.hypot(*start),math.hypot(*end))<1e-9:
        raise ValueError('Cannot determine endpoint tangents.')
    return path,math.atan2(start[1],start[0]),math.atan2(end[1],end[0])
