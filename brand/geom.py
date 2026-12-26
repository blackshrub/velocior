"""Shapes for the brand: soft bodies from a skeleton with widths, clean curves for the files, and punched tape along any line."""
import numpy as np
from math import *
from shapely.geometry import Point, Polygon, MultiPoint, box, LineString
from shapely.ops import unary_union
from shapely import affinity
QS = 32
def disc(x, y, r): return Point(x, y).buffer(r, quad_segs=QS)
def poly(*p): return Polygon(p)
def rnd(s, r=0, inner=0):
    if r: s = s.buffer(-r, join_style='mitre').buffer(r, quad_segs=QS)
    if inner: s = s.buffer(inner, join_style='mitre').buffer(-inner, quad_segs=QS)
    return s
def spline(pts, n=24):  # centripetal Catmull-Rom through all points, any number of columns
    P = np.array(pts, float); P = np.vstack([2*P[0]-P[1], P, 2*P[-1]-P[-2]]); out = []
    for i in range(1, len(P)-2):
        p0, p1, p2, p3 = P[i-1:i+3]
        t = [0]
        for a, b in ((p0, p1), (p1, p2), (p2, p3)): t.append(t[-1] + max(1e-6, np.linalg.norm((b-a)[:2]))**.5)
        for u in np.linspace(t[1], t[2], n, endpoint=False):
            A1 = (t[1]-u)/(t[1]-t[0])*p0 + (u-t[0])/(t[1]-t[0])*p1; A2 = (t[2]-u)/(t[2]-t[1])*p1 + (u-t[1])/(t[2]-t[1])*p2; A3 = (t[3]-u)/(t[3]-t[2])*p2 + (u-t[2])/(t[3]-t[2])*p3
            B1 = (t[2]-u)/(t[2]-t[0])*A1 + (u-t[0])/(t[2]-t[0])*A2; B2 = (t[3]-u)/(t[3]-t[1])*A2 + (u-t[1])/(t[3]-t[1])*A3
            out.append((t[2]-u)/(t[2]-t[1])*B1 + (u-t[1])/(t[2]-t[1])*B2)
    out.append(P[-2]); return np.array(out)
def sweep(*pts, n=24):  # (x, y, radius) ...
    S = spline(pts, n); parts = []
    for a, b in zip(S[:-1], S[1:]): parts.append(unary_union([disc(a[0], a[1], max(.3, a[2])), disc(b[0], b[1], max(.3, b[2]))]).convex_hull)
    return unary_union(parts)
def curve(*pts, n=30): return Polygon(spline(list(pts)+[pts[0]], n)[:, :2]).buffer(0)
def soft(s, fillet=8, tip=0): # fill the inner corners, keep the tips
    s = s.buffer(fillet, quad_segs=QS).buffer(-fillet, quad_segs=QS)
    return s.buffer(-tip, quad_segs=QS).buffer(tip, quad_segs=QS) if tip else s

# --- least-squares Bezier fitting (Schneider), corners kept
def _bez(c, t): t = np.asarray(t)[:, None]; return (1-t)**3*c[0] + 3*(1-t)**2*t*c[1] + 3*(1-t)*t*t*c[2] + t**3*c[3]
def _fit(P, t1, t2, err):
    if len(P) == 2:
        d = np.linalg.norm(P[1]-P[0])/3; return [np.array([P[0], P[0]+t1*d, P[1]+t2*d, P[1]])]
    u = np.concatenate([[0], np.cumsum(np.linalg.norm(np.diff(P, axis=0), axis=1))]); u /= u[-1]
    for _ in range(6):
        b0, b1, b2, b3 = (1-u)**3, 3*u*(1-u)**2, 3*u*u*(1-u), u**3
        A1, A2 = b1[:, None]*t1, b2[:, None]*t2
        C = np.array([[np.sum(A1*A1), np.sum(A1*A2)], [np.sum(A1*A2), np.sum(A2*A2)]])
        T = P - ((b0+b1)[:, None]*P[0] + (b2+b3)[:, None]*P[-1]); X = np.array([np.sum(A1*T), np.sum(A2*T)])
        det = np.linalg.det(C); L = np.linalg.norm(P[-1]-P[0])
        a1, a2 = np.linalg.solve(C, X) if abs(det) > 1e-9 else (L/3, L/3)
        if a1 < L*1e-3 or a2 < L*1e-3: a1 = a2 = L/3
        c = np.array([P[0], P[0]+t1*a1, P[-1]+t2*a2, P[-1]]); D = _bez(c, u)-P; e = np.sum(D*D, axis=1); k = int(np.argmax(e))
        if e[k] < err*err: return [c]
        d1 = 3*((1-u)**2)[:, None]*(c[1]-c[0]) + 6*(u*(1-u))[:, None]*(c[2]-c[1]) + 3*(u*u)[:, None]*(c[3]-c[2]); d2 = 6*(1-u)[:, None]*(c[2]-2*c[1]+c[0]) + 6*u[:, None]*(c[3]-2*c[2]+c[1])
        den = np.sum(d1*d1, axis=1) + np.sum(D*d2, axis=1); u = np.clip(u - np.where(np.abs(den) > 1e-9, np.sum(D*d1, axis=1)/den, 0), 0, 1)
        if np.any(np.diff(u) <= 0): break
    k = min(max(k, 1), len(P)-2); m = P[k-1]-P[k+1]; m = m/np.linalg.norm(m)
    return _fit(P[:k+1], t1, m, err) + _fit(P[k:], -m, t2, err)
def path(s, err=.18, corner=24, d=1):
    f = lambda v: ('%.*f' % (d, v)).rstrip('0').rstrip('.').replace('-0', '0', 1) if abs(round(v, d)) < 1e-9 else ('%.*f' % (d, v)).rstrip('0').rstrip('.') if d else '%d' % round(v)
    out = ''
    for p in (s.geoms if hasattr(s, 'geoms') else [s]):
        if p.is_empty or p.area < .5: continue
        for ring in [p.exterior, *p.interiors]:
            P = np.array(ring.coords)[:-1]; keep = np.linalg.norm(P-np.roll(P, 1, axis=0), axis=1) > 1e-3; P = P[keep]; n = len(P)
            a = P-np.roll(P, 1, axis=0); b = np.roll(P, -1, axis=0)-P
            ang = np.degrees(np.abs(np.arctan2(a[:, 0]*b[:, 1]-a[:, 1]*b[:, 0], np.sum(a*b, axis=1))))
            la, lb = np.linalg.norm(a, axis=1), np.linalg.norm(b, axis=1); long_ = 9
            cs = [i for i in range(n) if ang[i] > corner or ((la[i] > long_) != (lb[i] > long_)) or (la[i] > long_ and lb[i] > long_ and ang[i] > 1)]
            if not cs: cs = [0, n//2]
            if len(cs) == 1: cs.append((cs[0]+n//2) % n); cs.sort()
            out += f'M{f(P[cs[0]][0])} {f(P[cs[0]][1])}'
            for x, y in zip(cs, cs[1:]+[cs[0]+n]):
                seg = P[[i % n for i in range(x, y+1)]]
                if len(seg) == 2: out += f'L{f(seg[1][0])} {f(seg[1][1])}'; continue
                t1 = seg[1]-seg[0]; t2 = seg[-2]-seg[-1]
                for c in _fit(seg, t1/np.linalg.norm(t1), t2/np.linalg.norm(t2), err): out += 'C' + ' '.join(f'{f(q[0])} {f(q[1])}' for q in c[1:])
            out += 'Z'
    return out

# --- telegraph tape: the five tracks of ITA2, the small feed hole between the second and the third
LET = dict(zip('ABCDEFGHIJKLMNOPQRSTUVWXYZ', '12 145 234 14 1 134 245 35 23 124 1234 25 345 34 45 235 1235 24 13 5 123 2345 125 1345 135 15'.split()))
FIG = {**dict(zip('1234567890', 'QWERTYUIOP')), '-': 'A', '?': 'B', ':': 'C', '(': 'K', ')': 'L', '.': 'M', ',': 'N', "'": 'S', '=': 'V', '/': 'X', '+': 'Z'}
def ita2(text):
    rows, fig = [], False
    for ch in text.upper():
        if ch == ' ': rows.append('3'); continue
        if ch in FIG and not fig: rows.append('1245'); fig = True
        if ch in LET and fig: rows.append('12345'); fig = False
        rows.append(LET[ch] if ch in LET else LET[FIG[ch]])
    return rows
TRACK = {'1': -2.5, '2': -1.5, 'f': -.5, '3': .5, '4': 1.5, '5': 2.5}

def shape(*pts, n=26):
    """A closed outline: (x, y) lies on a smooth line, (x, y, 1) is a corner. Straight where only two corners meet."""
    k = next((i for i, p in enumerate(pts) if len(p) == 3), None)
    if k is None: return curve(*[p[:2] for p in pts], n=n)
    pts = list(pts[k:]) + list(pts[:k]) + [pts[k]]; out, seg = [], [pts[0][:2]]
    for p in pts[1:]:
        seg.append(p[:2])
        if len(p) == 3:
            out += [tuple(seg[0])] if len(seg) == 2 else [tuple(q) for q in spline(seg, n)[:-1, :2]]
            seg = [p[:2]]
    return Polygon(out).buffer(0)
def place(s, x=0, y=0, k=1, r=0, flip=False):
    if flip: s = affinity.scale(s, -1, 1, origin=(0, 0))
    return affinity.translate(affinity.rotate(affinity.scale(s, k, k, origin=(0, 0)), r, origin=(0, 0)), x, y)
